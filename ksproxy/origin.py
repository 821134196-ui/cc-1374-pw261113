"""Effective node ("origin"): the place where a write actually takes effect.

Brakes that make migration safe and observable:

* idempotency table keyed by request identity -- a duplicate never applies twice;
* a seal for a set of key shards, with two modes:
    drain  -- writes accepted before the seal still apply (in-flight completion),
    fence  -- writes not yet applied when the seal lands are aborted and the
              caller is told ``applied=0``;
* optional apply / reply delays so a migration can land between accept, apply
  and reply, producing genuinely late responses;
* an upstream-redirect mode (307 to the peer) to exercise proxy redirect
  absorption;
* an apply journal (identity, region, epoch, outcome) which is ground truth
  for double-apply detection.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field

from .protocol import (HttpError, Request, Response, error_response, json_response,
                       start_server)


def shard_of(key: str, shards: int) -> int:
    import hashlib
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest()[:4], "big") % shards


@dataclass
class Applied:
    identity: str
    key: str
    region: str
    epoch: int
    value: str
    status: int
    body: bytes
    seq: int
    at: float


class Origin:
    def __init__(self, region: str, port: int, shards: int = 8,
                 peer: str = "B", ledger_url: str | None = None,
                 apply_delay: float = 0.0, reply_delay: float = 0.0,
                 seal_mode: str = "fence", fence_reads: bool = True,
                 redirect_keys: set[str] | None = None,
                 redirect_rate: float = 0.0, seed: int = 0,
                 peer_origin: str | None = None,
                 max_redirect_hops: int = 4,
                 redirect_after_apply_keys: set[str] | None = None,
                 on_register=None, on_settle=None):
        self.region = region
        self.port = port
        self.shards = shards
        self.peer = peer
        self.peer_origin = peer_origin or f"127.0.0.1:{port + (100 if region == 'A' else -100)}"
        self.max_redirect_hops = max_redirect_hops
        self.on_register = on_register
        self.on_settle = on_settle
        self.ledger_url = ledger_url
        self.apply_delay = apply_delay
        self.reply_delay = reply_delay
        self.seal_mode = seal_mode
        self.fence_reads = fence_reads
        self.redirect_keys = redirect_keys or set()
        self.redirect_rate = redirect_rate
        self.redirect_after_apply_keys = redirect_after_apply_keys or set()
        self._rng = __import__("random").Random(seed)

        self.values: dict[str, str] = {}
        self.revs: dict[str, int] = {}
        self.idem: dict[str, Applied] = {}       # identity -> applied record
        self.journal: list[Applied] = []
        self.applies = 0
        self.duplicates = 0
        self.fenced = 0
        self.stale_reads = 0
        self.redirects = 0
        self.errors = 0
        self.rev_seq = 0
        self._key_locks: dict[str, asyncio.Lock] = {}
        self._idem_locks: dict[str, asyncio.Lock] = {}

        # epoch / shard config pushed by the ledger
        self.epoch = 0
        self.shard_map: dict[int, str] = {}
        self.fence_epoch = 0                  # writes below this epoch are stale
        self.sealed_shards: set[int] = set()
        self.reads_fenced = False
        self.sealed_at: float | None = None
        self.seal_violations = 0
        self.register_calls = 0
        self.register_denied = 0
        self.claim_seen: dict[str, tuple[int, float]] = {}   # identity -> (epoch, at)
        self._claim_regions: dict[str, str] = {}
        self.seal_epochs: dict[int, tuple[int, float]] = {}
        self.servers: list = []

    # -- lifecycle --------------------------------------------------------

    async def start(self):
        self.servers = await start_server("127.0.0.1", self.port,
                                          client_handler=self._handle)
        return self

    async def stop(self):
        for s in self.servers:
            s.close()
        for s in self.servers:
            await s.wait_closed()

    def _lock(self, key: str) -> asyncio.Lock:
        return self._key_locks.setdefault(key, asyncio.Lock())

    def _claim_predates_seal(self, identity: str, shard: int) -> bool:
        seen = self.claim_seen.get(identity)
        sealed = self.seal_epochs.get(shard)
        return bool(seen and sealed and seen[0] <= sealed[0] and seen[1] < sealed[1])

    # -- ledger helpers ---------------------------------------------------

    async def _register(self, identity: str, key: str, kind: str,
                        redirected: bool = False) -> dict:
        """Ask the ledger (the migration view authority) whether to apply."""
        if self.on_register is not None:
            try:
                res = self.on_register({"identity": identity, "key": key,
                                               "region": self.region,
                                               "kind": kind, "epoch": self.epoch,
                                               "redirected": redirected})
                return await res if asyncio.iscoroutine(res) or hasattr(res,"__await__") else res
            except Exception as exc:
                return {"allow": False, "reason": "ledger-unreachable",
                        "error": repr(exc)}
        return {"allow": True}

    async def _settle(self, identity: str, key: str, applied: bool,
                      status: int, body: bytes):
        if self.on_settle is None:
            return
        try:
            await self.on_settle({"identity": identity, "key": key,
                                  "region": self.region, "applied": applied,
                                  "status": status,
                                  "body": body.decode("utf-8", "replace"),
                                  "epoch": self.epoch,
                                  "claim_region": self.claim_region_of(identity)})
        except Exception:
            pass

    def claim_region_of(self, identity: str) -> str:
        return getattr(self, "_claim_regions", {}).get(identity, "")

    # -- request handling --------------------------------------------------

    async def _handle(self, req: Request, ctx=None):
        return (await self._dispatch(req)), False

    async def _dispatch(self, req: Request) -> Response:
        if req.path == "/_state":
            return json_response(self.state())
        if req.path == "/_seal":
            return self._seal(req)
        if req.path == "/_unseal":
            self.sealed_shards.clear()
            self.seal_epochs.clear()
            self.fence_epoch = 0
            self.reads_fenced = False
            self.sealed_at = None
            return json_response({"ok": True, "region": self.region})
        if req.path == "/_fence_reads":
            self.reads_fenced = True
            return json_response({"ok": True})
        if req.path == "/_config":
            body = req.json()
            self.epoch = int(body.get("epoch", self.epoch))
            if "shard_map" in body:
                self.shard_map = {int(k): v for k, v in body["shard_map"].items()}
            if "fence_epoch" in body:
                self.fence_epoch = int(body["fence_epoch"])
            if "sealed_shards" in body:      # only an explicit key changes seals
                sealed = set(int(s) for s in body["sealed_shards"])
                if sealed:
                    self.sealed_shards |= sealed
                else:
                    self.sealed_shards.clear()
                    self.sealed_at = None
            return json_response({"ok": True})
        if req.path == "/_export":
            return json_response({"values": dict(self.values), "revs": dict(self.revs)})
        if req.path == "/_drop":
            body = req.json()
            for k in body.get("keys", []):
                self.values.pop(k, None)
                self.revs.pop(k, None)
            return json_response({"ok": True})
        if req.path == "/_import":
            body = req.json()
            n = 0
            for k, v in body.get("values", {}).items():
                rev = int(body.get("revs", {}).get(k, 0))
                cur = self.revs.get(k, 0)
                if rev >= cur:          # revision-ordered: older copies lose
                    self.values[k] = str(v)
                    self.revs[k] = rev
                    self.rev_seq = max(self.rev_seq, rev)
                    n += 1
            return json_response({"imported": n})
        if req.path == "/_reset":
            self.values.clear()
            self.revs.clear()
            self.idem.clear()
            self.journal.clear()
            self.applies = self.duplicates = self.fenced = 0
            self.stale_reads = self.redirects = self.errors = 0
            self.sealed_shards.clear()
            self.reads_fenced = False
            self.fence_epoch = 0
            self.epoch = 0
            self.shard_map.clear()
            self.rev_seq = 0
            return json_response({"ok": True})
        if req.path == "/_probe":
            identity = req.q("identity", "") or ""
            rec = self.idem.get(identity)
            return json_response({"applied": bool(rec), "region": self.region,
                                  "epoch": rec.epoch if rec else None})
        if req.path == "/set":
            return await self._set(req)
        if req.path == "/get":
            return await self._get(req)
        raise HttpError(f"unknown origin path {req.path}", 404)

    def _seal(self, req: Request) -> Response:
        body = req.json()
        sealed = set(int(s) for s in body.get("shards", []))
        self.sealed_shards |= sealed        # union: parallel seals must not clobber
        self.fence_epoch = int(body.get("fence_epoch", self.epoch))
        self.sealed_at = time.monotonic()
        for sid in sealed:
            self.seal_epochs.setdefault(sid, (self.fence_epoch, self.sealed_at))
        return json_response({"ok": True, "sealed": sorted(sealed),
                              "mode": self.seal_mode, "fence_epoch": self.fence_epoch})

    def _refusal(self, reg: dict) -> Response:
        if reg.get("applied") or reg.get("replayed"):
            return Response(int(reg.get("status", 200)),
                            {"content-type": "application/json", "x-ks-applied": "1",
                             "x-ks-replayed": "1",
                             "x-ks-served-by": reg.get("region", "ledger")},
                            str(reg.get("body", "")).encode())
        reason = reg.get("reason", "")
        headers = {"x-ks-fenced": "1", "x-ks-applied": "0",
                   "x-ks-retry-safe": "1" if reg.get("retry") else "0",
                   "x-ks-owner": (reg.get("target") if reason == "migrating"
                                  else reg.get("owner", "")),
                   "x-ks-reason": reason}
        status = 503 if reason == "ledger-unreachable" else 409
        return Response(status, headers | {"content-type": "application/json"},
                        json.dumps({"error": "write-fenced", "reason": reason,
                                    "applied": False,
                                    "owner": headers["x-ks-owner"]}).encode())

    def _fenced_response(self, req: Request, identity: str, applied: bool) -> Response:
        """Definitive refusal: the identity did not (and will not) take effect here."""
        if applied and identity in self.idem:
            rec = self.idem[identity]
            return Response(rec.status, {"content-type": "application/json",
                                         "x-ks-applied": "1",
                                         "x-ks-served-by": self.region},
                            rec.body)
        other = self.shard_map.get(shard_of(req.q("key", "") or "", self.shards), self.peer)
        return Response(409, {"content-type": "application/json",
                              "x-ks-applied": "0",
                              "x-ks-fenced": "1",
                              "x-ks-retry-safe": "1",
                              "x-ks-owner": other,
                              "x-ks-epoch": str(self.fence_epoch)},
                        b'{"error":"write-fenced","applied":false}')

    async def _set(self, req: Request) -> Response:
        identity = req.header("x-identity")
        key = req.q("key")
        if not identity or not key:
            raise HttpError("x-identity and key are required", 400)
        shard = shard_of(key, self.shards)

        # Upstream redirect injected before any effect (e.g. a geo redirect).
        hop = int(req.header("x-ks-hop", "0") or 0)
        if hop >= self.max_redirect_hops:
            self.redirects += 1
            return Response(508, {"content-type": "application/json",
                                  "x-ks-applied": "0",
                                  "x-ks-redirect-loop": "1"}, b'{}')
        if key in self.redirect_keys or (
                self.redirect_rate and self._rng.random() < self.redirect_rate):
            self.redirects += 1
            other = self.shard_map.get(shard, self.peer)
            loc = f"http://{self.peer_origin}/set?key={key}"
            return Response(307, {"location": loc, "x-ks-applied": "0",
                                  "x-ks-owner": other, "x-ks-redirect": "pre",
                                  "content-length": "0"}, b"")

        async with self._lock(f"idem:{identity}"):
            existing = self.idem.get(identity)

        if shard in self.sealed_shards:
            # A duplicate that already applied is still answered normally.
            if existing:
                if existing.key != key:
                    return error_response(409, "identity-key-mismatch",
                                          "identity reused for another key")
                self.duplicates += 1
                return Response(existing.status,
                                {"content-type": "application/json",
                                 "x-ks-applied": "1", "x-ks-served-by": self.region,
                                 "x-ks-duplicate": "1"}, existing.body)
            # New write that never got a pre-seal claim. Ask the ledger: it
            # knows whether this identity may be retried or is already owned.
            reg = await self._register(identity, key, "write",
                                       redirected=req.header("x-ks-redirected") == "1")
            self.fenced += 1
            if not reg.get("allow"):
                return self._refusal(reg)
            # The ledger permitted the claim (e.g. a micro-window before the
            # freeze propagated). Do not apply: the shard is sealed here.
            await self._settle(identity, key, False, 409, b"")
            return self._fenced_response(req, identity, applied=False)

        preexisting_claim = self._claim_predates_seal(identity, shard)
        reg = await self._register(identity, key, "write",
                                   redirected=req.header("x-ks-redirected") == "1")
        if not reg.get("allow"):
            if reg.get("applied") or reg.get("replayed"):
                self.duplicates += 1
                return Response(int(reg.get("status", 200)),
                                {"content-type": "application/json",
                                 "x-ks-applied": "1",
                                 "x-ks-replayed": "1",
                                 "x-ks-served-by": reg.get("region", "ledger")},
                                str(reg.get("body", "")).encode())
            self.fenced += 1
            if reg.get("reason") in ("migrating",) and reg.get("retry"):
                # New (unclaimed) identity during a move: retry-safe elsewhere.
                await self._settle(identity, key, False, 409, b"")
            if reg.get("reason") == "ledger-unreachable":
                self.errors += 1
            return self._refusal(reg)

        self.claim_seen[identity] = (self.epoch, time.monotonic())
        self._claim_regions[identity] = reg.get("claim_region") or reg.get("owner") or self.region
        async with self._lock(key):
            existing = self.idem.get(identity)
            if existing:                       # register raced, but never apply twice
                self.duplicates += 1
                await self._settle(identity, key, True, existing.status, existing.body)
                return Response(existing.status,
                                {"content-type": "application/json",
                                 "x-ks-applied": "1", "x-ks-served-by": self.region,
                                 "x-ks-duplicate": "1"}, existing.body)

            if self.apply_delay:
                await asyncio.sleep(self.apply_delay)
            # Seal semantics, evaluated *after* the apply delay:
            #   fence -- a write whose claim predates the seal is dropped, so the
            #            identity is definitively unapplied and can be retried;
            #   drain -- a pre-seal write is allowed to complete here; its reply
            #            becomes a late response and the ledger mirrors state.
            if shard in self.sealed_shards and self.seal_mode == "fence":
                self.fenced += 1
                self.seal_violations += 1
                await self._settle(identity, key, False, 409, b"")
                return self._fenced_response(req, identity, applied=False)

            value = req.json().get("value", "")
            self.rev_seq += 1
            self.values[key] = str(value)
            self.revs[key] = self.rev_seq
            entry = Applied(identity=identity, key=key, region=self.region,
                            epoch=self.epoch, value=str(value), status=200,
                            body=json_response({"ok": True, "region": self.region,
                                                "key": key, "value": str(value),
                                                "rev": self.rev_seq}).body,
                            seq=self.rev_seq, at=time.monotonic())
            self.idem[identity] = entry
            self.journal.append(entry)
            self.applies += 1

        await self._settle(identity, key, True, entry.status, entry.body)
        if key in self.redirect_after_apply_keys:
            # Applied, then upstream answers with a redirect (thank-you page).
            # The proxy must not follow it with the write body again.
            self.redirects += 1
            return Response(307, {"location": f"http://{self.peer_origin}/get?key={key}",
                                  "x-ks-applied": "1",
                                  "x-ks-redirect": "after",
                                  "x-ks-served-by": self.region,
                                  "x-ks-owner": self.region, "content-length": "0"}, b"")
        if self.reply_delay:
            await asyncio.sleep(self.reply_delay)      # late response
        headers = {"content-type": "application/json",
                   "x-ks-applied": "1", "x-ks-served-by": self.region,
                   "x-ks-epoch": str(self.epoch), "x-ks-rev": str(entry.seq)}
        return Response(200, headers, entry.body)

    def _peer_port(self) -> int:
        return self.port + (100 if self.region == "A" else -100)

    async def _get(self, req: Request) -> Response:
        key = req.q("key")
        if not key:
            raise HttpError("key is required", 400)
        shard = shard_of(key, self.shards)
        applied_epoch = int(req.header("x-epoch", "0") or 0)
        if shard in self.sealed_shards and self.reads_fenced:
            other = self.shard_map.get(shard, self.peer)
            self.redirects += 1
            loc = f"http://127.0.0.1:{self._peer_port()}/get?key={key}"
            return Response(307, {"location": loc, "x-ks-owner": other,
                                  "x-ks-redirect": "read", "content-length": "0"}, b"")
        if key not in self.values:
            return Response(404, {"content-type": "application/json",
                                  "x-ks-served-by": self.region}, b"{}")
        stale = shard in self.sealed_shards and applied_epoch < self.fence_epoch
        if stale:
            self.stale_reads += 1
        return Response(200, {"content-type": "application/json",
                              "x-ks-served-by": self.region,
                              "x-ks-stale": "1" if stale else "0",
                              "x-ks-rev": str(self.revs[key])},
                        json_response({"key": key, "value": self.values[key],
                                       "rev": self.revs[key],
                                       "region": self.region}).body)

    def state(self) -> dict:
        return {
            "region": self.region, "epoch": self.epoch,
            "sealed_shards": sorted(self.sealed_shards),
            "seal_mode": self.seal_mode, "fence_epoch": self.fence_epoch,
            "reads_fenced": self.reads_fenced,
            "applies": self.applies, "duplicates": self.duplicates,
            "fenced": self.fenced, "stale_reads": self.stale_reads,
            "redirects": self.redirects, "errors": self.errors,
            "register_calls": self.register_calls,
            "register_denied": self.register_denied,
            "keys": len(self.values),
            "journal": [{"identity": j.identity, "key": j.key, "region": j.region,
                         "epoch": j.epoch, "value": j.value} for j in self.journal],
        }
