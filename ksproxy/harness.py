"""Scenario harness: real sockets, real long-lived connections, real migration."""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field

from .ledger import Ledger, Region
from .origin import Origin
from .protocol import Conn, one_shot
from .proxy import Proxy

SHARDS = 8


def _shard(key: str, shards: int = SHARDS) -> int:
    import hashlib
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest()[:4], "big") % shards


@dataclass
class World:
    """Everything on loopback; ports are explicit so tests can run several."""

    base: int = 9100
    ledger: Ledger = None
    origins: dict = field(default_factory=dict)
    proxies: dict = field(default_factory=dict)

    @property
    def ports(self) -> dict:
        return {
            "ledger": self.base,
            "origin_a": self.base + 100,
            "origin_b": self.base + 200,
            "proxy_a": self.base + 300,
            "proxy_b": self.base + 400,
        }

    async def start(self, *, apply_delay=0.0, reply_delay=0.0, seal_mode="fence",
                    redirect_keys=None, initial_owner="A", drain_deadline=1.5,
                    settle_quiesce=0.1, redirect_after_apply_keys=None,
                    forward_timeout=5.0):
        p = self.ports
        regions = {
            "A": Region("A", p["origin_a"], f"127.0.0.1:{p['origin_a']}"),
            "B": Region("B", p["origin_b"], f"127.0.0.1:{p['origin_b']}"),
        }
        self.ledger = Ledger(regions, initial_owner=initial_owner,
                             drain_deadline=drain_deadline,
                             seal_mode=seal_mode, settle_quiesce=settle_quiesce)
        await self.ledger.start(p["ledger"])

        for name, region_port, peer, other_port in (
                ("A", p["origin_a"], "B", p["origin_b"]),
                ("B", p["origin_b"], "A", p["origin_a"])):
            origin = Origin(name, region_port, shards=SHARDS, peer=peer,
                            peer_origin=f"127.0.0.1:{other_port}",
                            apply_delay=apply_delay, reply_delay=reply_delay,
                            seal_mode=seal_mode, redirect_keys=redirect_keys,
                            redirect_after_apply_keys=redirect_after_apply_keys)
            origin.on_register = self._register
            origin.on_settle = self._settle
            await origin.start()
            self.origins[name] = origin

        for name, port in (("A", p["proxy_a"]), ("B", p["proxy_b"])):
            proxy = Proxy(name, port, f"127.0.0.1:{p['ledger']}",
                          strategy="req",
                          regions={"A": p["origin_a"], "B": p["origin_b"]},
                          max_redirect_hops=4, forward_timeout=forward_timeout)
            await proxy.start()
            await proxy.subscribe()
            self.proxies[name] = proxy

        await self._push_config()
        await asyncio.sleep(0.05)
        return self

    async def _register(self, body: dict) -> dict:
        return self.ledger._register(body)

    async def _settle(self, body: dict) -> dict:
        return self.ledger._settle(body)

    async def _push_config(self):
        await self.action(action="push")

    async def stop(self):
        for proxy in self.proxies.values():
            await proxy.stop()
        for origin in self.origins.values():
            await origin.stop()
        if self.ledger:
            await self.ledger.stop()

    # --------------------------------------------------------------- clients --

    async def connect(self, proxy: str = "A", *, client_id: str = "c1") -> Conn:
        p = self.ports[f"proxy_{proxy.lower()}"]
        reader, writer = await asyncio.open_connection("127.0.0.1", p)
        conn = Conn(reader, writer, ("proxy", proxy, client_id))
        return conn

    async def write(self, conn: Conn, key: str, value: str, *,
                    identity: str | None = None, client_id: str = "c1",
                    timeout: float = 10.0, retry: str | None = None,
                    via: str = "A"):
        identity = identity or f"id-{uuid.uuid4().hex}"
        headers = {"x-identity": identity, "x-client": client_id,
                   "content-type": "application/json"}
        if retry:
            headers["x-ks-retry"] = retry
        body = __import__("json").dumps({"value": value}).encode()
        path = f"/set?key={key}"
        c = conn or await self.connect(via, client_id=client_id)
        resp = await c.request("POST", path, headers, body, timeout)
        return resp, identity

    async def read(self, conn: Conn, key: str, *, timeout: float = 10.0):
        c = conn or await self.connect()
        return await c.request("GET", f"/get?key={key}", {}, b"", timeout)

    async def set_via_gateway(self, region: str, key: str, value: str,
                              identity: str | None = None, client_id: str = "gw",
                              timeout: float = 10.0, retry: str | None = None):
        identity = identity or f"gw-{uuid.uuid4().hex}"
        headers = {"x-identity": identity, "x-client": client_id,
                   "content-type": "application/json"}
        if retry:
            headers["x-ks-retry"] = retry
        body = __import__("json").dumps({"value": value}).encode()
        p = self.ports[f"proxy_{region.lower()}"]
        resp = await one_shot("127.0.0.1", p, "POST", f"/set?key={key}", headers,
                              body, timeout)
        return resp, identity

    async def migrate(self, target="B", shards=None, mode=None):
        from .protocol import call_json
        return await call_json("127.0.0.1", self.ports["ledger"], "POST", "/_migrate",
                               {"target": target, "shards": shards, "mode": mode},
                               timeout=20.0)

    async def rollback(self, shards=None, mode=None):
        from .protocol import call_json
        return await call_json("127.0.0.1", self.ports["ledger"], "POST", "/_rollback",
                               {"shards": shards, "mode": mode}, timeout=20.0)

    async def action(self, **kw):
        from .protocol import call_json
        return (await call_json("127.0.0.1", self.ports["ledger"], "POST",
                                "/_action", kw))[1]

    async def set_strategy(self, strategy: str):
        for proxy in self.proxies.values():
            proxy.strategy = strategy
            proxy.reset()
        if strategy == "conn":
            for proxy in self.proxies.values():
                await proxy._refresh()

    async def ledger_state(self) -> dict:
        from .protocol import call_json
        return (await call_json("127.0.0.1", self.ports["ledger"], "GET", "/_state"))[1]

    async def proxy_state(self, name="A") -> dict:
        from .protocol import call_json
        return (await call_json("127.0.0.1", self.ports[f"proxy_{name.lower()}"] + 1,
                                "GET", "/_state"))[1]

    async def origin_state(self, name="A") -> dict:
        from .protocol import call_json
        return (await call_json("127.0.0.1", self.ports[f"origin_{name.lower()}"],
                                "GET", "/_state"))[1]

    def double_applies(self) -> list[dict]:
        """Identities that applied on both origins = a real duplication bug."""
        seen: dict[str, list] = {}
        for name, origin in self.origins.items():
            for entry in origin.journal:
                seen.setdefault(entry.identity, []).append(
                    {"region": name, "value": entry.value, "key": entry.key})
        return [{"identity": k, "apps": v} for k, v in seen.items() if len(v) > 1]

    def applied_count(self) -> int:
        return sum(o.applies for o in self.origins.values())
