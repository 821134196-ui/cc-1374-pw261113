"""Client-facing proxy.

Two strategies, selected per run:

``req`` (request-time lookup)
    Every request asks the ledger for (shard -> owner, epoch).  No connection
    affinity, so a migration is visible on the next request.  Costs one ledger
    round-trip per mutating request (and the ledger also holds the identity
    claim), so the failure window is small and the connection cost is high.

``conn`` (connection-time switch)
    The proxy pins the whole client connection to the origin chosen on the
    first request (a snapshot: generation + owners).  While the pin holds it
    never consults the ledger for routing.  On ``/_notify`` it closes client
    connections whose pinned snapshot is older than the reported generation.
    Cheap (no per-request lookup) but the window is the lifetime of a reused
    connection: a connection opened before migration keeps writing to the old
    region until it is torn down.

Both strategies share the request identity.  A write is forwarded with
``X-Identity``; the ledger decides the entitlement.  A proxy-side per-identity
view short-circuits an identical retry before it reaches an origin, and a
recorded 3xx redirect is rewritten to the current owner instead of being
handed back to the client.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field

from .protocol import (Conn, HttpError, OriginUnavailable, Pool, Request, Response,
                       TimeoutError, call_json, error_response, json_response,
                       start_server)


SHARD_COUNT = 8

def shard_for(key: str) -> int:
    import hashlib
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest()[:4], "big") % SHARD_COUNT


@dataclass
class LocalView:
    """Proxy-side cache: survives connection churn, not process restart."""
    identity: str
    state: str = "in-flight"          # in-flight | applied | refused | redirect
    region: str = ""
    status: int = 0
    body: bytes = b""
    location: str = ""
    epoch: int = 0
    attempts: int = 0
    first_seen: float = field(default_factory=time.monotonic)
    updated: float = field(default_factory=time.monotonic)
    late: bool = False


class Proxy:
    def __init__(self, name: str, port: int, ledger_url: str,
                 strategy: str = "req", regions: dict[str, int] | None = None,
                 gateway_port: int | None = None, max_redirect_hops: int = 4,
                 connect_timeout: float = 5.0, pool_size: int = 4,
                 unknown_shard_owner: str = "A",
                 forward_timeout: float = 5.0,
                 migrate_wait: float = 2.0):
        self.name = name
        self.port = port
        self.ledger_url = ledger_url
        self.strategy = strategy            # conn | req
        self.regions = regions or {}
        self.gateway_port = gateway_port or port
        self.max_redirect_hops = max_redirect_hops
        self.connect_timeout = connect_timeout
        self.pool_size = pool_size
        self.unknown_shard_owner = unknown_shard_owner
        self.forward_timeout = forward_timeout
        self.migrate_wait = migrate_wait

        self.snapshot: dict | None = None
        self.map_epoch = 0
        self.generation = 0
        self.notifications = 0
        self.closed_conns = 0
        self.map_fetches = 0
        self.conns: set = set()
        self.pools: dict[int, Pool] = {}
        self.local_views: dict[str, LocalView] = {}
        self.requests = 0
        self.writes = 0
        self.reads = 0
        self.retries = 0
        self.short_circuits = 0
        self.redirects_absorbed = 0
        self.late_responses = 0
        self.upstream_errors = 0
        self.timeouts = 0
        self.fenced_responses = 0
        self.suppressed = 0
        self.switch_refusals = 0
        self.started_at = time.monotonic()
        self.server = None
        self.ctl_server = None
        self._bg: list[asyncio.Task] = []

    # ----------------------------------------------------------- lifecycle --

    async def start(self) -> "Proxy":
        self.server = await asyncio.start_server(self._client, "127.0.0.1", self.port)
        # Dedicated control listener so a busy data port never starves notify.
        self.ctl_server = await asyncio.start_server(self._control,
                                                     "127.0.0.1", self.port + 1)
        self._bg.append(asyncio.create_task(self._refresh_loop()))
        return self

    async def stop(self):
        for t in self._bg:
            t.cancel()
        for s in (self.server, self.ctl_server):
            if s:
                s.close()
        for p in self.pools.values():
            await p.close()
        for ctx in list(self.conns):
            try:
                ctx.writer.close()
            except Exception:
                pass
        if self.server:
            await self.server.wait_closed()

    # --------------------------------------------------------------- control --

    async def _control(self, reader, writer):
        from .protocol import serve_control
        await serve_control(reader, writer, self._control_handle)

    async def _control_handle(self, req: Request) -> Response:
        if req.path == "/_notify":
            body = req.json()
            return json_response(await self._on_notify(body))
        if req.path == "/_state":
            return json_response(self.state())
        if req.path == "/_config":
            body = req.json()
            for k in ("strategy", "max_redirect_hops", "forward_timeout"):
                if k in body:
                    setattr(self, k, body[k])
            return json_response({"ok": True})
        if req.path == "/_reset":
            self.reset()
            return json_response({"ok": True})
        if req.path == "/_subscribe":
            r = await call_json(*self._ledger_host(), "POST", "/_subscribe",
                                {"host": "127.0.0.1", "port": self.port + 1})
            return json_response({"ok": r[0] == 200, "generation": self.generation})
        raise HttpError(f"unknown proxy path {req.path}", 404)

    def _ledger_host(self) -> tuple[str, int]:
        host, port = self.ledger_url.split(":")
        return host, int(port)

    async def subscribe(self):
        status, body = await call_json(*self._ledger_host(), "POST", "/_subscribe",
                                       {"host": "127.0.0.1", "port": self.port + 1})
        if status != 200:
            raise RuntimeError(f"subscribe failed: {body}")
        self.generation = body.get("generation", self.generation)

    async def _refresh(self):
        self.map_fetches += 1
        status, body = await call_json(*self._ledger_host(), "GET", "/_map",
                                       timeout=2.0)
        if status != 200:
            raise RuntimeError("map fetch failed")
        self.snapshot = body
        self.map_epoch = body.get("epoch", 0)
        self.generation = max(self.generation, body.get("generation", 0))
        return body

    async def _refresh_loop(self):
        """conn mode keeps a current local map; per-connection pins freeze it.
        req mode deliberately does *not* poll -- every request asks the ledger."""
        while True:
            await asyncio.sleep(0.1)
            if self.strategy != "conn":
                continue
            try:
                await self._refresh()
                self._recheck_pins()
            except Exception:
                pass

    def _recheck_pins(self):
        """Fallback for a missed notify: mark pins that no longer match.

        Only the *data shard owners* matter.  A generation bump that merely
        copies views (no owner change) must not cost a client connection.
        """
        if self.snapshot is None:
            return
        for ctx in list(self.conns):
            snap = ctx.snapshot
            if snap is None or ctx.stale:
                continue
            mismatched = any(
                old.get("owner") != self.snapshot.get("shards", {}).get(sh, {}).get("owner")
                for sh, old in snap.get("shards", {}).items())
            if mismatched:
                ctx.stale = True
                ctx.close_after_response = True
                self.closed_conns += 1

    async def _on_notify(self, body: dict) -> dict:
        self.notifications += 1
        gen = int(body.get("generation", 0))
        self.generation = max(self.generation, gen)
        if self.snapshot is not None:
            shard = str(body.get("shard"))
            entry = self.snapshot.get("shards", {}).get(shard)
            if entry is not None:
                entry["owner"] = body.get("owner", entry["owner"])
                entry["epoch"] = body.get("epoch", entry["epoch"])
                entry["phase"] = body.get("phase", entry["phase"])
        if self.strategy == "conn" and self.snapshot is not None:
            # Close every pinned client connection whose owner snapshot is
            # behind the published map. A busy connection is deferred until
            # its current response is written (close_after_response).
            closed = 0
            for ctx in list(self.conns):
                if ctx.snapshot is None:
                    continue
                if ctx.snapshot.get("generation", 0) < gen:
                    ctx.close_after_response = True
                    ctx.stale = True
                    closed += 1
            self.closed_conns += closed
        if self.snapshot is None:
            try:
                await self._refresh()
            except Exception:
                pass
        return {"ok": True}

    # ---------------------------------------------------------------- pool --

    def _pool(self, region: str) -> Pool:
        if region not in self.regions:
            raise HttpError(f"unknown region {region}", 502)
        port = self.regions[region]
        p = self.pools.get(port)
        if p is None:
            p = Pool("127.0.0.1", port, max_idle=self.pool_size,
                     call_timeout=self.forward_timeout)
            self.pools[port] = p
        return p

    # ------------------------------------------------------------- routing --

    async def _route(self, shard: int, ctx, key: str = "") -> tuple[str, int, str]:
        """Shard owner, unless an upstream redirect pinned this key elsewhere.

        Return (region, epoch, phase).

        conn: only the connection's pinned snapshot -- no per-request lookup.
        req:  the map fetched for this request; a stale map is refreshed
              before being used, so the lookup is always current.
        """
        if self.strategy == "conn":
            snap = ctx.snapshot or self.snapshot
            if snap is None:
                raise HttpError("ledger map unavailable", 503)
            override = (snap.get("keys") or {}).get(key)
            if override:
                entry = snap["shards"].get(str(shard), {})
                return override, entry.get("epoch", 0), "pinned"
            entry = snap["shards"].get(str(shard))
            return entry["owner"], entry["epoch"], entry["phase"]
        try:
            body = await self._refresh()
        except Exception:
            if self.snapshot is None:
                raise HttpError("ledger unavailable", 503)
            body = self.snapshot
        self.map_fetches += 1
        override = (body.get("keys") or {}).get(key)
        entry = body["shards"].get(str(shard))
        if override:
            return override, entry["epoch"], "pinned"
        return entry["owner"], entry["epoch"], entry["phase"]

    def _pin(self, ctx):
        """Pin the connection to the map seen at first request (conn mode)."""
        if self.strategy == "conn" and ctx.snapshot is None:
            ctx.snapshot = {
                "generation": self.generation,
                "epoch": self.map_epoch,
                "shards": {k: dict(v) for k, v in
                           (self.snapshot or {}).get("shards", {}).items()},
                "regions": dict(self.regions),
            }

    # --------------------------------------------------------------- filter --

    async def _client(self, reader, writer):
        from .protocol import serve_client
        await serve_client(reader, writer, self._handle,
                           idle_timeout=30.0, conns=self.conns,
                           on_open=self._on_open, on_close=self._on_close)

    def _on_open(self, ctx):
        """Pin at connection time only -- never re-pin an existing connection."""
        if self.strategy == "conn" and self.snapshot is not None:
            ctx.snapshot = {
                "generation": self.snapshot.get("generation", self.generation),
                "epoch": self.map_epoch,
                "shards": {k: dict(v) for k, v in self.snapshot.get("shards", {}).items()},
                "regions": dict(self.regions),
            }

    def _on_close(self, ctx):
        pass

    async def _handle(self, req: Request, ctx) -> tuple[Response, bool]:
        self.requests += 1
        if req.path.startswith("/_ks"):
            return await self._admin(req), False
        if req.path in ("/set", "/get"):
            if req.path == "/set":
                self.writes += 1
            else:
                self.reads += 1
            if self.strategy == "conn" and ctx.stale:
                # Connection-time switching: the pin is invalid once a notify
                # moved a shard. Refuse on the stale connection and close it,
                # forcing the client to reconnect and re-pin. This is the
                # failure window the connection model pays for.
                self.switch_refusals += 1
                ctx.stale = False
                return error_response(409, "connection-switched",
                                      "connection pinned to a superseded map; retry",
                                      retry="1", close_connection="1"), True
            return await self._data(req, ctx), False
        return error_response(404, "not-found", f"no route for {req.path}"), False

    # -- admin on the data port (convenience for the harness) --

    async def _admin(self, req: Request) -> Response:
        if req.path == "/_ks/state":
            return json_response(self.state())
        if req.path == "/_ks/config":
            body = req.json()
            for k in ("strategy", "max_redirect_hops", "forward_timeout"):
                if k in body:
                    setattr(self, k, body[k])
            return json_response({"ok": True})
        if req.path == "/_ks/reset":
            self.reset()
            return json_response({"ok": True})
        raise HttpError("unknown admin path", 404)

    def reset(self):
        self.local_views.clear()
        self.notifications = 0
        self.closed_conns = 0
        self.map_fetches = 0
        self.requests = self.writes = self.reads = 0
        self.retries = self.short_circuits = 0
        self.redirects_absorbed = 0
        self.late_responses = 0
        self.upstream_errors = 0
        self.timeouts = 0
        self.fenced_responses = 0
        self.suppressed = 0
        self.switch_refusals = 0
        for p in self.pools.values():
            p.opened = p.reused = p.failures = 0
        self.snapshot = None
        self.generation = 0

    # ---------------------------------------------------------------- data --

    async def _data(self, req: Request, ctx) -> Response:
        key = req.q("key") or ""
        if not key:
            raise HttpError("key is required", 400)
        shard = shard_for(key)
        is_write = req.method in ("POST", "PUT", "PATCH", "DELETE")
        identity = req.header("x-identity") or ""

        if is_write:
            if not identity:
                identity = f"{req.method}:{key}:{req.header('x-client') or 'anon'}:{uuid.uuid4().hex}"
                req.headers["x-identity"] = identity
            view = self.local_views.get(identity)
            if view is not None and view.state in ("applied", "refused", "redirect"):
                self.short_circuits += 1
                if view.state == "applied":
                    return Response(view.status, {"content-type": "application/json",
                                                  "x-ks-applied": "1",
                                                  "x-ks-served-by": view.region,
                                                  "x-ks-short-circuit": "1"}, view.body)
                if view.state == "redirect" and view.location:
                    # Absorb a recorded redirect: follow to the map's owner.
                    owner, epoch, _ = await self._route(shard, ctx, key)
                    req.headers["x-ks-hop"] = str(int(req.header("x-ks-hop", "0") or 0) + 1)
                    return await self._forward(req, ctx, owner, epoch, shard,
                                               identity, follow_redirect=True,
                                               redirected=True)

        owner, epoch, phase = await self._route(shard, ctx, key)
        if phase == "migrating":
            # During a move the ledger tells new claims where to go. The write
            # is still submitted with its identity; the ledger decides.
            owner = self.snapshot.get("shards", {}).get(str(shard), {}).get("owner", owner)

        if is_write:
            # Retrying the same identity at the *owner the ledger named* is safe.
            resp = await self._forward(req, ctx, owner, epoch, shard, identity,
                                       follow_redirect=True)
            return resp
        return await self._forward(req, ctx, owner, epoch, shard, identity,
                                   follow_redirect=True)

    async def _forward(self, req: Request, ctx, owner: str, epoch: int, shard: int,
                       identity: str, follow_redirect: bool, hop: int = 0,
                       redirected: bool = False) -> Response:
        if hop > self.max_redirect_hops:
            return error_response(508, "redirect-loop", "too many upstream redirects")
        pool = self._pool(owner)
        headers = dict(req.headers)
        headers["x-ks-hop"] = str(hop)
        if redirected:
            headers["x-ks-redirected"] = "1"
        headers["x-epoch"] = str(epoch)
        headers["x-ks-shard"] = str(shard)
        path = req.path + ("?" + "&".join(f"{k}={v[0]}" for k, v in req.query.items())
                           if req.query else "")
        late = False
        try:
            resp = await pool.request(req.method, path, headers, req.body,
                                      timeout=self.forward_timeout)
        except OriginUnavailable as exc:
            self.upstream_errors += 1
            if req.method == "GET":
                raise HttpError(f"origin {owner} unavailable: {exc}", 502)
            if should_retry(req):
                return await self._retry_write(req, ctx, identity, hop, reason=str(exc))
            return error_response(502, "origin-unavailable", str(exc), owner=owner)
        except TimeoutError as exc:
            self.timeouts += 1
            if req.method == "GET":
                return error_response(504, "origin-timeout", str(exc), owner=owner)
            # A timeout on a write is exactly the "late response" case: the
            # write may have applied but the reply is late. Mark uncertain.
            await self._mark_uncertain(identity)
            if should_retry(req):
                return await self._retry_write(req, ctx, identity, hop,
                                               reason="timeout", timed_out=True)
            return error_response(504, "outcome-uncertain", str(exc), owner=owner,
                                  identity=identity)

        if identity and req.method in ("POST", "PUT", "PATCH", "DELETE"):
            view = self.local_views.get(identity)
            if view is not None and view.state == "in-flight" and view.region != owner:
                view.late = True
                self.late_responses += 1
            if resp.status < 300:
                vid = LocalView(identity=identity, state="applied", region=owner,
                                status=resp.status, body=resp.body, epoch=epoch,
                                attempts=(view.attempts if view else 0) + 1)
                self.local_views[identity] = vid
            elif resp.status in (409, 503) and resp.headers.get("x-ks-fenced") == "1":
                # Refused while the shard was moving. The origin settled the
                # identity as not-applied, so re-issuing it at the target is
                # safe and does not count as a lost request.
                self.fenced_responses += 1
                self.local_views[identity] = LocalView(
                    identity=identity, state="refused", region=owner,
                    status=resp.status, epoch=epoch)
                retry_safe = resp.headers.get("x-ks-retry-safe") == "1"
                migrating = (resp.headers.get("x-ks-reason") or "") == "migrating" or (
                    resp.headers.get("x-ks-owner") not in (None, owner)
                    and resp.status == 409)
                if retry_safe and migrating:
                    # A shard is moving: no region will grant a claim until it
                    # settles. Wait for the new map (bounded) and retry the
                    # same identity; this is a latency cost, not a failure.
                    # conn mode has no per-request phase refresh; it must
                    # surface the refusal so the pinned connection is replaced.
                    if self.strategy == "conn":
                        return out_fence(resp, owner)
                    self.retries += 1
                    deadline = time.monotonic() + self.migrate_wait
                    while time.monotonic() < deadline:
                        await asyncio.sleep(0.02)
                        owner2, epoch2, phase2 = await self._route(shard, ctx,
                                                                   req.q("key") or "")
                        if phase2 == "stable":
                            return await self._forward(req, ctx, owner2, epoch2, shard,
                                                       identity, True, hop + 1)
                    return error_response(503, "migration-in-progress",
                                          "shard migration did not settle in time")
                if retry_safe and hop < self.max_redirect_hops:
                    self.retries += 1
                    target = resp.headers.get("x-ks-owner") or owner
                    if target != owner:
                        epoch2 = self.epoch_of(target)
                        return await self._forward(req, ctx, target, epoch2, shard,
                                                   identity, True, hop + 1)

        if resp.status in (301, 302, 307, 308) and follow_redirect:
            applied_by_origin = resp.headers.get("x-ks-applied") == "1"
            if applied_by_origin and req.method in ("POST", "PUT", "PATCH", "DELETE"):
                # Upstream applied the write and then redirected. The redirect
                # is *not* a retry instruction: absorb it, return the settled
                # reply, and never re-issue the body.
                self.redirects_absorbed += 1
                return Response(200, {"content-type": "application/json",
                                      "x-ks-applied": "1",
                                      "x-ks-served-by": owner,
                                      "x-ks-redirect": "absorbed-after-apply"},
                                b'{"ok":true,"applied":true}')
            self.redirects_absorbed += 1
            if req.method in ("POST", "PUT", "PATCH", "DELETE"):
                self.local_views[identity] = LocalView(
                    identity=identity, state="redirect", region=owner,
                    location=resp.headers.get("location", ""), status=resp.status,
                    epoch=epoch)
            target = resp.headers.get("location", "")
            to_region = self._region_for_location(target, owner)
            # Redirect is absorbed: re-issued to the current map owner.
            owner2, epoch2, _ = (await self._route(shard, ctx, req.q("key") or "")
                                 if self.strategy == "req" else (owner, epoch, "stable"))
            if req.method in ("GET", "HEAD", "OPTIONS", "TRACE") and to_region == owner2:
                return Response(resp.status, {k: v for k, v in resp.headers.items()
                                              if k != "location"},
                                resp.body).with_(**{"x-ks-redirect": "absorbed"})
            return await self._forward(req, ctx, to_region, max(epoch, epoch2),
                                       shard, identity, follow_redirect, hop + 1,
                                       redirected=True)

        out = Response(resp.status, dict(resp.headers), resp.body)
        out.headers["x-ks-region"] = owner
        out.headers["x-ks-strategy"] = self.strategy
        if late:
            out.headers["x-ks-late"] = "1"
        return out

    def _region_for_location(self, location: str, fallback: str) -> str:
        import urllib.parse
        try:
            parsed = urllib.parse.urlsplit(location)
        except Exception:
            return fallback
        port = parsed.port
        for name, p in self.regions.items():
            if p == port:
                return name
        return fallback

    def epoch_of(self, region: str) -> int:
        snap = self.snapshot or {}
        for ent in snap.get("shards", {}).values():
            if ent.get("owner") == region:
                return ent.get("epoch", self.map_epoch)
        return self.map_epoch

    async def _mark_uncertain(self, identity: str):
        if not identity:
            return
        try:
            await call_json(*self._ledger_host(), "POST", "/_uncertain",
                            {"identity": identity, "region": self.name}, timeout=0.5)
        except Exception:
            pass

    async def _retry_write(self, req: Request, ctx, identity: str, hop: int,
                           reason: str, timed_out: bool = False) -> Response:
        """Retry an identity at the region the ledger names, if it may be retried."""
        self.retries += 1
        status, body = await self._ledger_register(req, identity)
        if not body.get("allow"):
            if body.get("reason") == "outcome-uncertain":
                self.suppressed += 1
                return error_response(409, "duplicate-suppressed",
                                      "first attempt may have applied; retry suppressed",
                                      identity=identity)
            if body.get("applied") and body.get("replayed"):
                return Response(int(body.get("status", 200)),
                                {"content-type": "application/json",
                                 "x-ks-applied": "1",
                                 "x-ks-replayed": "1",
                                 "x-ks-served-by": body.get("region", "")},
                                str(body.get("body", "")).encode())
            if body.get("reason") == "in-flight-claim":
                return error_response(409, "in-flight", "identity is in flight at "
                                      f"{body.get('owner')}",
                                      owner=body.get("owner"))
            if body.get("reason") == "migrating":
                owner = body.get("owner", "")
                epoch = int(body.get("epoch", self.map_epoch))
                return await self._forward(req, ctx, owner, epoch,
                                           int(shard_for(req.q("key") or "")),
                                           identity, True, hop + 1)
            return error_response(409, "retry-refused", body.get("reason", ""))
        owner = body.get("owner", "")
        epoch = int(body.get("epoch", self.map_epoch))
        shard = int(shard_for(req.q("key") or ""))
        return await self._forward(req, ctx, owner, epoch, shard, identity, True,
                                   hop + 1)

    async def _ledger_register(self, req: Request, identity: str) -> tuple[int, dict]:
        try:
            return await call_json(*self._ledger_host(), "POST", "/_register",
                                   {"identity": identity, "key": req.q("key") or "",
                                    "region": "", "kind": "write", "epoch": 0},
                                   timeout=1.5)
        except Exception:
            return 503, {"allow": False, "reason": "ledger-unreachable"}

    def state(self) -> dict:
        pools = {str(name): p.stats() for name, p in
                 ((r, self.pools.get(port)) for r, port in self.regions.items()) if p}
        return {
            "name": self.name, "strategy": self.strategy, "generation": self.generation,
            "notifications": self.notifications, "closed_conns": self.closed_conns,
            "map_fetches": self.map_fetches,
            "requests": self.requests, "writes": self.writes, "reads": self.reads,
            "retries": self.retries, "short_circuits": self.short_circuits,
            "redirects_absorbed": self.redirects_absorbed,
            "late_responses": self.late_responses,
            "upstream_errors": self.upstream_errors, "timeouts": self.timeouts,
            "fenced_responses": self.fenced_responses, "suppressed": self.suppressed,
            "switch_refusals": self.switch_refusals,
            "open_client_conns": len(self.conns),
            "pools": pools,
            "views": len(self.local_views),
            "snapshot_generation": (self.snapshot or {}).get("generation"),
            "shards": (self.snapshot or {}).get("shards"),
        }


def out_fence(resp: Response, owner: str) -> Response:
    out = Response(resp.status, dict(resp.headers), resp.body)
    out.headers["x-ks-region"] = owner
    out.headers["x-ks-strategy"] = "conn"
    return out


def should_retry(req: Request) -> bool:
    if req.method not in ("POST", "PUT", "PATCH", "DELETE"):
        return False
    mode = req.header("x-ks-retry", "read")
    return req.method == "POST" and mode != "never"
