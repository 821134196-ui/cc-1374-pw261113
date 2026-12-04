"""Migration ledger: the single authority for request identity -> region.

Every mutating identity gets exactly one *migration view* record.  Lifecycle:

    claimed ──settle(applied)──▶ settled_applied ──replay──▶ (client gets stored reply)
       │                                 │
       │settle(not applied)              └─migration──▶ mirrored / late_applied
       ▼
    settled_refused ──retry──▶ claimed (possibly at a new owner)

    claimed ──no settle after forward──▶ uncertain ──duplicate──▶ suppressed

Rules enforced here (not in the proxies):

1. A duplicate identity is never granted a claim at a *second* region once any
   region has reported it applied.  Repeated claims may only target the region
   that already owns the claim (that node dedups locally), so an operation can
   never take effect on two nodes.
2. Migration is epoch-CAS'd and seals the outgoing region *before* the target
   becomes routable.  New claims are refused during the move.
3. A late response that settles at the outgoing region is recorded as
   ``late_applied`` and scheduled for a *state mirror*, never a write replay.
4. Rollback is the same operation with regions swapped, so the invariants are
   identical in both directions.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field

from .protocol import (HttpError, Request, Response, call_json, error_response,
                       json_response, start_server)


SHARD_COUNT = 8

def shard_for(key: str) -> int:
    import hashlib
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest()[:4], "big") % SHARD_COUNT


@dataclass
class View:
    identity: str
    key: str
    shard: int
    state: str = "claimed"            # claimed | settled_applied | settled_refused |
                                      # uncertain | suppressed
    owner: str = ""                   # region entitled to apply
    owner_epoch: int = 0
    attempts: int = 0
    applied: bool | None = None
    applied_region: str = ""
    applied_epoch: int = 0
    status: int = 0
    body: str = ""
    mirrored: bool = False
    created: float = field(default_factory=time.monotonic)
    updated: float = field(default_factory=time.monotonic)
    history: list[dict] = field(default_factory=list)

    def touch(self, **kw):
        self.updated = time.monotonic()
        for k, v in kw.items():
            setattr(self, k, v)

    def note(self, event: str, **kw):
        self.history.append({"at": round(time.monotonic(), 3), "event": event, **kw})
        if len(self.history) > 16:
            del self.history[:-16]

    def wire(self, verbose: bool = False) -> dict:
        d = {
            "identity": self.identity, "key": self.key, "shard": self.shard,
            "state": self.state, "owner": self.owner, "owner_epoch": self.owner_epoch,
            "attempts": self.attempts, "applied": self.applied,
            "applied_region": self.applied_region, "applied_epoch": self.applied_epoch,
            "status": self.status, "mirrored": self.mirrored,
            "created": round(self.created, 3), "updated": round(self.updated, 3),
        }
        if verbose:
            d["body"] = self.body
            d["history"] = self.history
        return d


@dataclass
class Shard:
    shard: int
    owner: str
    epoch: int = 1
    phase: str = "stable"             # stable | migrating | frozen
    target: str = ""
    frozen_at: float = 0.0
    history: list[dict] = field(default_factory=list)

    def wire(self) -> dict:
        return {"shard": self.shard, "owner": self.owner, "epoch": self.epoch,
                "phase": self.phase, "target": self.target,
                "history": self.history[-6:]}


@dataclass
class Region:
    name: str
    port: int
    control: str                      # host:port of the origin control listener


class Ledger:
    def __init__(self, regions: dict[str, Region], initial_owner: str,
                 shards: int = SHARD_COUNT, drain_deadline: float = 3.0,
                 seal_mode: str = "fence", settle_quiesce: float = 0.15):
        self.regions = regions
        self.initial_owner = initial_owner
        self.shards = {i: Shard(i, owner=initial_owner) for i in range(shards)}
        self.views: dict[str, View] = {}
        self._redirected_claims: dict[str, str] = {}
        self.key_overrides: dict[str, str] = {}
        self.drain_deadline = drain_deadline
        self.seal_mode = seal_mode
        self.settle_quiesce = settle_quiesce
        self.generation = 1
        self.epoch_counter = 1
        self.migrations: list[dict] = []
        self.late_applies: list[View] = []
        self._lock = asyncio.Lock()
        self._migration_lock = asyncio.Lock()
        self.proxies: set[tuple[str, int]] = set()
        self.mirror_mode = "state-copy"   # never "write-replay"
        self.server = None
        self.port = 0
        self._n_reg = 0
        self._n_settle = 0
        self._n_map = 0
        self._n_notify = 0
        self.mirrored = 0
        self.suppressed = 0
        self.late_settles = 0
        self.epoch_conflicts = 0
        self.double_settles = 0
        self.unknown_settles = 0
        self._background: list[asyncio.Task] = []

    # ------------------------------------------------------------ lifecycle --

    async def start(self, port: int = 9000):
        self.port = port
        self.server = await asyncio.start_server(self._conn, "127.0.0.1", port)
        self._background.append(asyncio.create_task(self._mirror_loop()))
        return self

    async def stop(self):
        for t in self._background:
            t.cancel()
        if self.server:
            self.server.close()
            await self.server.wait_closed()

    async def _conn(self, reader, writer):
        from .protocol import serve_control
        await serve_control(reader, writer, self._handle)

    # --------------------------------------------------------------- helpers --

    def shard_owner(self, shard: int) -> str:
        return self.shards[shard].owner

    def _new_epoch(self) -> int:
        self.epoch_counter += 1
        self.generation += 1
        return self.epoch_counter

    def _bump(self):
        self.generation += 1

    async def _origin(self, region: str, method: str, path: str, obj: dict | None = None,
                      timeout: float = 3.0) -> tuple[int, dict]:
        r = self.regions[region]
        host, port = r.control.split(":")
        return await call_json(host, int(port), method, path, obj, timeout)

    async def _notify(self, shard: Shard):
        """Tell proxies which shard moved so sticky connections can be closed."""
        payload = {"shard": shard.shard, "owner": shard.owner, "epoch": shard.epoch,
                   "generation": self.generation, "phase": shard.phase}
        for host, port in list(self.proxies):
            self._n_notify += 1
            asyncio.create_task(self._safe_notify(host, port, payload))

    async def _safe_notify(self, host, port, payload):
        try:
            await call_json(host, port, "POST", "/_notify", payload, timeout=1.0)
        except Exception:
            pass

    # -------------------------------------------------------------- routing --

    def _map_payload(self) -> dict:
        return {
            "generation": self.generation,
            "epoch": self.epoch_counter,
            "shards": {str(k): {"owner": s.owner, "epoch": s.epoch, "phase": s.phase}
                       for k, s in self.shards.items()},
            "regions": {k: {"data": r.port, "control": r.control}
                        for k, r in self.regions.items()},
            "keys": dict(self.key_overrides),
        }

    def _freeze_shard(self, shard: int) -> bool:
        s = self.shards[shard]
        return s.phase != "stable"

    # ------------------------------------------------------------- register --

    def _register(self, body: dict) -> dict:
        identity = body.get("identity") or ""
        key = body.get("key") or ""
        region = body.get("region") or ""
        kind = body.get("kind") or "write"
        redirected = bool(body.get("redirected"))
        if not identity or not key:
            raise HttpError("identity and key required")
        if kind != "write":
            s = self.shards[shard_for(key)]
            return {"allow": True, "owner": s.owner, "epoch": s.epoch,
                    "generation": self.generation}
        shard = shard_for(key)
        s = self.shards[shard]
        self._n_reg += 1

        # 1. Migration gate: refuse new claims while a shard is moving.
        if s.phase == "migrating":
            return {"allow": False, "reason": "migrating", "owner": s.target,
                    "target": s.target, "migrating": True,
                    "epoch": s.epoch, "retry": True,
                    "generation": self.generation}

        view = self.views.get(identity)
        if view is not None:
            if view.state == "settled_applied":
                return {"allow": False, "applied": True, "replayed": True,
                        "region": view.applied_region, "owner": view.owner,
                        "status": view.status, "body": view.body,
                        "epoch": s.epoch, "generation": self.generation}
            if view.state == "settled_refused":
                # Safe to retry: the identity never took effect anywhere.
                view.touch(state="claimed", owner=s.owner, owner_epoch=s.epoch,
                           attempts=view.attempts + 1)
                view.note("retry-claim", region=s.owner, attempt=view.attempts)
                return {"allow": True, "owner": s.owner, "epoch": s.epoch,
                        "attempt": view.attempts, "retry": True,
                        "generation": self.generation}
            if view.state == "uncertain":
                return {"allow": False, "reason": "outcome-uncertain",
                        "owner": view.owner, "applied": None, "retry": False,
                        "epoch": s.epoch, "generation": self.generation}
            if view.state == "suppressed":
                return {"allow": False, "reason": "suppressed", "owner": view.owner,
                        "applied": view.applied, "retry": False,
                        "epoch": s.epoch, "generation": self.generation}
            # state == claimed
            if region and region != view.owner:
                return {"allow": False, "reason": "in-flight-claim",
                        "owner": view.owner, "applied": None, "retry": True,
                        "retry_owner": view.owner,
                        "epoch": s.epoch, "generation": self.generation}
            return {"allow": True, "owner": view.owner, "owner_epoch": view.owner_epoch,
                    "epoch": s.epoch, "attempt": view.attempts,
                    "retry": True, "generation": self.generation}

        # An absorbed upstream redirect is evidence that this *key* lives at
        # the redirect target.  The ledger pins the key there (so reads and
        # later writes agree) and grants the claim to that region.
        pin = region if (body.get("redirected") and region and region != s.owner) else ""
        if pin:
            self.key_overrides[key] = pin
            self._redirected_claims[identity] = pin
        claim_owner = pin or s.owner
        view = View(identity=identity, key=key, shard=shard, owner=claim_owner,
                    owner_epoch=s.epoch, attempts=1)
        view.note("claimed", region=claim_owner, epoch=s.epoch,
                  by=region, claim_via="redirect" if pin else "direct")
        self.views[identity] = view
        self._bump()
        return {"allow": True, "owner": claim_owner, "epoch": s.epoch, "attempt": 1,
                "claim_region": region or s.owner,
                "claim_redirected": bool(pin),
                "generation": self.generation}

    def _settle(self, body: dict) -> dict:
        identity = body.get("identity") or ""
        region = body.get("region") or ""
        applied = bool(body.get("applied"))
        epoch = int(body.get("epoch", 0) or 0)
        status = int(body.get("status", 0) or 0)
        reply = body.get("body", "")
        view = self.views.get(identity)
        if view is None:
            # A settle for an identity the ledger never granted. The origin
            # only settles after a successful claim, so this is a bug, not a
            # migration event; count it separately from epoch conflicts.
            self.unknown_settles += 1
            return {"ok": False, "reason": "unknown-identity"}
        self._n_settle += 1
        if view.state == "settled_applied":
            return {"ok": True, "duplicate-settle": True,
                    "applied_region": view.applied_region}
        shard = self.shards[view.shard]
        redirected_from = self._redirected_claims.get(identity, "")
        expected_region = view.owner if not redirected_from else region
        if applied and view.applied and view.applied_region != region:
            # Two regions report applying the same identity: a real violation.
            self.double_settles += 1
            view.note("double-settle", first=view.applied_region, second=region)
            self._bump()
            return {"ok": False, "reason": "double-settle",
                    "first": view.applied_region}
        if applied:
            view.touch(state="settled_applied", applied=True, applied_region=region,
                       applied_epoch=epoch or view.owner_epoch, status=status,
                       body=reply)
            view.note("settled-applied", region=region, epoch=epoch,
                      claim_region=body.get("claim_region", ""),
                      other_than_claim=(region != (body.get("claim_region") or region)))
            if region != shard.owner and not redirected_from:
                # Late settle at the outgoing region after migration.
                self.late_settles += 1
                view.mirrored = False
                if view not in self.late_applies:
                    self.late_applies.append(view)
                view.note("late-apply", current_owner=shard.owner)
            elif region != shard.owner:
                view.note("settled-via-redirect", region=region, owner=shard.owner)
        else:
            view.touch(state="settled_refused", applied=False, status=status)
            view.note("settled-refused", region=region)
        self._bump()
        return {"ok": True, "state": view.state}

    def _uncertain(self, body: dict) -> dict:
        identity = body.get("identity") or ""
        view = self.views.get(identity)
        if view is None:
            return {"ok": False}
        if view.state == "claimed":
            view.touch(state="uncertain")
            view.note("outcome-uncertain", by=body.get("region", ""))
            self._bump()
        return {"ok": True}

    def _resolve(self, body: dict) -> dict:
        identity = body.get("identity") or ""
        decision = body.get("decision") or ""
        view = self.views.get(identity)
        if view is None:
            raise HttpError("unknown identity", 404)
        if decision == "suppress":
            view.touch(state="suppressed")
            self.suppressed += 1
            if view not in self.late_applies:
                self.late_applies.append(view)
        elif decision == "not-applied":
            view.touch(state="settled_refused", applied=False)
        elif decision == "applied":
            view.touch(state="settled_applied", applied=True,
                       applied_region=body.get("region", view.applied_region or view.owner))
        else:
            raise HttpError("decision must be suppress|not-applied|applied")
        self._bump()
        return {"ok": True, "state": view.state}

    # ------------------------------------------------------------- migration --

    async def _do_migration(self, target: str, shards: list[int] | None,
                            mode: str | None = None) -> dict:
        mode = mode or self.seal_mode
        if target not in self.regions:
            raise HttpError(f"unknown target {target}")
        async with self._migration_lock:
            if shards is None:
                shards = [s for s, st in self.shards.items()]
            report = {"direction": f"{self.shards[shards[0]].owner}->{target}",
                      "mode": mode, "shards": [], "started": time.monotonic()}
            active = [sid for sid in shards if self.shards[sid].owner != target]
            for sid in active:
                s = self.shards[sid]
                if s.phase != "stable":
                    raise HttpError(f"shard {sid} already {s.phase}", 409)
                s.phase = "migrating"
                s.target = target
                s.epoch = self._new_epoch()
                s.history.append({"event": "migrating", "from": s.owner, "to": target,
                                  "epoch": s.epoch,
                                  "at": round(time.monotonic(), 3)})
            self._bump()

            # Phase 1: freeze everything at once, then seal all outgoing shards
            # in parallel.  Freezing first (not per shard) is what closes the
            # window: no write can slip into a not-yet-sealed shard.
            olds = {sid: self.shards[sid].owner for sid in active}
            epochs = {sid: self.shards[sid].epoch for sid in active}
            await asyncio.gather(*(self._notify(self.shards[sid]) for sid in active))
            seal_results = await asyncio.gather(*(
                self._seal_origin(olds[sid], sid, target, epochs[sid], mode)
                for sid in active), return_exceptions=True)
            for sid, res in zip(active, seal_results):
                if isinstance(res, Exception):
                    for x in active:
                        self.shards[x].phase = "stable"
                        self.shards[x].target = ""
                    self._bump()
                    raise HttpError(f"seal failed on {olds[sid]}: {res}", 502)

            # Phase 2: drain per shard according to mode.  fence drops pre-seal
            # claims (definitive refusal); drain waits for them to finish and
            # records their settles as late applies.
            drains = await asyncio.gather(*(
                self._drain_shard(sid, olds[sid], target, epochs[sid], mode)
                for sid in active))
            report["drains"] = list(drains)

            # Phase 3: copy values, re-copy after quiesce (two-phase delta).
            # Copy first: _copy_values filters by home shard, so a key that is
            # stray on the old region is left for its own shard's migration.
            copied = await asyncio.gather(*(
                self._copy_values(olds[sid], target, sid) for sid in active))
            await self._settle_quiesce()
            copied2 = await asyncio.gather(*(
                self._copy_values(olds[sid], target, sid) for sid in active))

            # Phase 4: publish all at once.
            for sid in active:
                s = self.shards[sid]
                s.owner = target
                s.phase = "stable"
                s.target = ""
                s.history.append({"event": "published", "to": target, "epoch": s.epoch,
                                  "at": round(time.monotonic(), 3)})
            self._bump()
            await asyncio.gather(*(self._publish(olds[sid], target, sid, epochs[sid])
                                   for sid in active), return_exceptions=True)
            await asyncio.gather(*(self._notify(self.shards[sid]) for sid in active))
            for sid, d, c1, c2 in zip(active, drains, copied, copied2):
                report["shards"].append({"shard": sid, "from": olds[sid], "to": target,
                                         "epoch": epochs[sid], "copied": c1 + c2,
                                         "drain": d})
            report["finished"] = time.monotonic()
            report["duration"] = round(report["finished"] - report["started"], 4)
            self.migrations.append({k: v for k, v in report.items()
                                    if k in ("direction", "mode", "duration", "shards")})
            return report

    async def _seal_origin(self, old: str, sid: int, target: str, epoch: int,
                           mode: str):
        try:
            await self._origin(old, "POST", "/_seal",
                               {"shards": [sid], "mode": mode,
                                "fence_epoch": epoch, "epoch": epoch}, timeout=2.0)
            await self._origin(old, "POST", "/_config",
                               {"epoch": epoch, "fence_epoch": epoch,
                                "shard_map": {str(sid): target}}, timeout=2.0)
        except Exception as exc:
            raise HttpError(f"seal failed on {old}: {exc}", 502) from exc
        return True

    async def _publish(self, old: str, target: str, sid: int, epoch: int):
        try:
            await self._origin(target, "POST", "/_config",
                               {"epoch": epoch, "fence_epoch": epoch,
                                "shard_map": {str(sid): target}}, timeout=2.0)
            await self._origin(target, "POST", "/_unseal", {}, timeout=2.0)
        except Exception:
            pass

    async def _drain_shard(self, sid: int, old: str, target: str,
                           new_epoch: int, mode: str) -> dict:
        """Wait for claims created before the seal, then settle them.

        drain mode lets an already-forwarded write finish at the old region
        (measured as a late response); fence mode declares not-yet-applied
        claims refused, letting the client retry the *same identity* at B.
        """
        started = time.monotonic()
        # fence freezes *new* claims only; the origin itself refuses anything
        # that has not applied, so a short settle window is enough.
        # drain must let already-forwarded work finish: wait up to the deadline
        # for every pre-seal claim to settle (a genuinely late response).
        limit = 0.15 if mode == "fence" else self.drain_deadline
        pending: list[View] = []
        while True:
            pending = [v for v in self.views.values()
                       if v.shard == sid and v.owner == old and v.state == "claimed"]
            if not pending or time.monotonic() - started >= limit:
                break
            await asyncio.sleep(0.01)
        forced = 0
        for v in pending:
            if v.state != "claimed":
                continue
            # The origin owns the verdict; the ledger never manufactures a
            # refusal for a claim it cannot see settle.  An unsettled claim
            # becomes *uncertain*, so a duplicate is suppressed rather than
            # re-applied at a second region (which could double-apply).
            v.touch(state="uncertain")
            v.note("drain-timeout", waited=round(time.monotonic() - started, 4))
            forced += 1
        if forced:
            self._bump()
        return {"pending_at_seal": len(pending), "forced": forced, "mode": mode,
                "waited": round(time.monotonic() - started, 4),
                "deadline_hit": time.monotonic() - started >= limit}

    async def drop_stray(self) -> dict:
        """Remove value copies that live on a region other than the key shard's
        settled owner (e.g. an absorbed redirect wrote them there).  Called
        between migrations so a later copy cannot resurrect a stale value.
        """
        dropped = {}
        for sid, shard in self.shards.items():
            for name in self.regions:
                if name == shard.owner:
                    continue
                try:
                    status, payload = await self._origin(name, "GET", "/_export",
                                                         timeout=2.0)
                except Exception:
                    continue
                if status != 200:
                    continue
                keys = [k for k in payload.get("values", {}) if shard_for(k) == sid]
                if not keys:
                    continue
                try:
                    await self._origin(name, "POST", "/_drop", {"keys": keys},
                                       timeout=1.0)
                    dropped.setdefault(name, []).extend(keys)
                except Exception:
                    pass
        return dropped

    async def _copy_values(self, old: str, target: str, sid: int) -> int:
        try:
            status, payload = await self._origin(old, "GET", "/_export",
                                                 timeout=3.0)
        except Exception:
            return 0
        if status != 200:
            return 0
        vals = payload.get("values", {})
        subset = {k: v for k, v in vals.items() if shard_for(k) == sid}
        if not subset:
            return 0
        try:
            await self._origin(target, "POST", "/_import",
                               {"values": subset,
                                "revs": {k: payload.get("revs", {}).get(k, 0)
                                         for k in subset}}, timeout=3.0)
        except Exception:
            return 0
        return len(subset)

    async def _settle_quiesce(self) -> int:
        """Brief pause so in-flight settles become visible before publishing."""
        await asyncio.sleep(self.settle_quiesce)
        return len([v for v in self.views.values() if v.state == "claimed"])

    async def migrate(self, body: dict) -> dict:
        target = body.get("target")
        if not target:
            raise HttpError("target required")
        shards = body.get("shards")
        mode = body.get("mode")
        try:
            return await self._do_migration(target, shards, mode)
        except HttpError:
            raise
        except Exception as exc:
            raise HttpError(f"migration failed: {exc}", 500) from exc

    async def rollback(self, body: dict) -> dict:
        """Rollback = migrate each moved shard back to its previous owner."""
        shards = body.get("shards")
        if shards is None:
            shards = [s for s, st in self.shards.items() if st.owner != self.initial_owner]
        results = []
        for sid in shards:
            prev = self._prev_owner(sid)
            if prev is None:
                continue
            results.append(await self._do_migration(prev, [sid],
                                                    body.get("mode")))
        return {"rollback": True, "results": results}

    def _prev_owner(self, sid: int) -> str | None:
        s = self.shards[sid]
        for entry in reversed(s.history):
            if entry["event"] == "migrating":
                return entry["from"]
        return None

    # --------------------------------------------------------------- mirroring --

    async def mirror_late_applies(self) -> dict:
        """Copy late-applied values to the current owner as state, not as a write.

        A late-applied write must never be replayed to the new owner (that
        would double-apply).  Instead the ledger copies the resulting *value*
        and records the identity as mirrored.  Values are merged by revision,
        so an older copy cannot overwrite a newer one.
        """
        moved = 0
        for view in list(self.late_applies):
            if view.mirrored:
                continue
            s = self.shards[view.shard]
            if s.owner == view.applied_region:
                view.mirrored = True
                continue
            src = self.regions[view.applied_region]
            try:
                status, payload = await self._origin(view.applied_region, "GET",
                                                     "/_export", timeout=2.0)
                if status != 200:
                    continue
                val = payload.get("values", {}).get(view.key)
                if val is None:
                    # Source has not written the value yet; try again next tick.
                    continue
                rev = payload.get("revs", {}).get(view.key, 0)
                await self._origin(s.owner, "POST", "/_import",
                                   {"values": {view.key: val}, "revs": {view.key: rev}},
                                   timeout=2.0)
                view.mirrored = True
                view.note("mirrored", to=s.owner, rev=rev, mode=self.mirror_mode)
                self.mirrored += 1
                self.late_applies.remove(view)
                moved += 1
            except Exception:
                continue
        if moved:
            self._bump()
        return {"mirrored": moved, "remaining": len(self.late_applies)}

    async def _mirror_loop(self):
        while True:
            await asyncio.sleep(0.2)
            try:
                await self.mirror_late_applies()
            except Exception:
                pass

    # ------------------------------------------------------------------ HTTP --

    async def _handle(self, req: Request) -> Response:
        try:
            if req.path == "/_register" and req.method == "POST":
                return json_response(self._register(req.json()))
            if req.path == "/_settle" and req.method == "POST":
                return json_response(self._settle(req.json()))
            if req.path == "/_uncertain" and req.method == "POST":
                return json_response(self._uncertain(req.json()))
            if req.path == "/_resolve" and req.method == "POST":
                return json_response(self._resolve(req.json()))
            if req.path == "/_migrate" and req.method == "POST":
                report = await self.migrate(req.json())
                return json_response(report)
            if req.path == "/_rollback" and req.method == "POST":
                try:
                    body = req.json()
                except HttpError:
                    body = {}
                return json_response(await self.rollback(body))
            if req.path == "/_mirror" and req.method == "POST":
                return json_response(await self.mirror_late_applies())
            if req.path == "/_map" and req.method == "GET":
                self._n_map += 1
                return json_response(self._map_payload())
            if req.path == "/_views" and req.method == "GET":
                verbose = req.q("verbose", "0") == "1"
                state = req.q("state")
                views = [v.wire(verbose) for v in self.views.values()
                         if not state or v.state == state]
                return json_response({"count": len(views), "views": views})
            if req.path == "/_view" and req.method == "GET":
                v = self.views.get(req.q("identity", "") or "")
                if v is None:
                    return error_response(404, "unknown-identity")
                return json_response(v.wire(True))
            if req.path == "/_shards" and req.method == "GET":
                return json_response({"generation": self.generation,
                                      "epoch": self.epoch_counter,
                                      "shards": [s.wire() for s in self.shards.values()]})
            if req.path == "/_subscribe" and req.method == "POST":
                body = req.json()
                self.proxies.add((body.get("host", "127.0.0.1"), int(body["port"])))
                return json_response({"ok": True, "generation": self.generation})
            if req.path == "/_state" and req.method == "GET":
                return json_response(self.state())
            if req.path == "/_reset" and req.method == "POST":
                self._reset()
                return json_response({"ok": True})
            if req.path == "/_config" and req.method == "POST":
                body = req.json()
                if "seal_mode" in body:
                    self.seal_mode = body["seal_mode"]
                if "drain_deadline" in body:
                    self.drain_deadline = float(body["drain_deadline"])
                if "mirror_mode" in body:
                    self.mirror_mode = body["mirror_mode"]
                if "settle_quiesce" in body:
                    self.settle_quiesce = float(body["settle_quiesce"])
                return json_response({"ok": True})
            if req.path == "/_action" and req.method == "POST":
                # test hook: push a shard map to origins and/or seal them
                body = req.json()
                action = body.get("action")
                if action == "push":
                    for name in self.regions:
                        try:
                            await self._origin(name, "POST", "/_config", {
                                "epoch": self.epoch_counter,
                                "sealed_shards": body.get("sealed", []),
                                "shard_map": {str(k): s.owner
                                              for k, s in self.shards.items()}})
                        except Exception:
                            pass
                elif action == "seal":
                    for name in body.get("regions", list(self.regions)):
                        try:
                            await self._origin(name, "POST", "/_seal", {
                                "shards": body.get("shards", []),
                                "mode": body.get("mode", self.seal_mode),
                                "fence_epoch": self.epoch_counter})
                        except Exception:
                            pass
                return json_response({"ok": True})
            raise HttpError(f"unknown ledger path {req.path}", 404)
        except HttpError:
            raise
        except Exception as exc:
            return error_response(500, "ledger-error", repr(exc))

    def _reset(self):
        self.shards = {i: Shard(i, owner=self.initial_owner)
                       for i in range(len(self.shards))}
        self.views.clear()
        self.migrations.clear()
        self.late_applies.clear()
        self.generation += 1
        self.epoch_counter += 1
        self.mirrored = self.suppressed = self.late_settles = 0
        self.double_settles = 0
        self.epoch_conflicts = 0
        self.double_settles = 0
        self.unknown_settles = 0
        self._n_reg = self._n_settle = self._n_map = self._n_notify = 0

    def state(self) -> dict:
        states: dict[str, int] = {}
        for v in self.views.values():
            states[v.state] = states.get(v.state, 0) + 1
        return {
            "generation": self.generation,
            "epoch": self.epoch_counter,
            "shards": {str(k): s.wire() for k, s in self.shards.items()},
            "views": len(self.views),
            "view_states": states,
            "migrations": self.migrations[-5:],
            "late_applies": len(self.late_applies),
            "mirrored": self.mirrored,
            "suppressed": self.suppressed,
            "late_settles": self.late_settles,
            "epoch_conflicts": self.epoch_conflicts,
            "double_settles": self.double_settles,
            "unknown_settles": self.unknown_settles,
            "control_calls": {"register": self._n_reg, "settle": self._n_settle,
                              "map": self._n_map, "notify": self._n_notify},
            "drain_deadline": self.drain_deadline,
            "seal_mode": self.seal_mode,
            "mirror_mode": self.mirror_mode,
        }
