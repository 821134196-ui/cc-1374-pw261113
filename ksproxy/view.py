"""Request-identity anchored migration views.

Vocabulary
----------
identity (reply key)
    Stable identifier of *one attempt* to mutate state: principal, method,
    path, body digest and an explicit idempotency nonce.  Two client retries
    carry the same key; two distinct writes never do.
view
    A durable record, written at the instant a write is forwarded, saying
    "this identity is owned by region R".  Shards are named by a hash of the
    identity, so a record is reachable from either region without gossip.
verdict
    owner | foreign | suppressed -- the three outcomes a lookup may produce.

Safety invariant: before any byte of a shard-changing request leaves a node,
the node has either written a live claim for that identity or observed a live
claim by another region.  Only the region holding a commit lease may write a
*live* claim.  A later region can therefore never silently take an
in-flight write from an earlier one: it must start by moving every pre-change
record into a *prior* set, and records in that set are replayed, never
re-issued.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass, field


# ---------------------------------------------------------------- identity --

def body_digest(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def request_key(kind: str, principal: str, method: str, path: str,
                nonce: str | None, body: bytes) -> str:
    basis = "\n".join([principal or "-", method.upper(), path, nonce or body_digest(body)])
    return hashlib.blake2b(basis.encode(), digest_size=12).hexdigest()


def shard_of(key: str, shards: int = 16) -> int:
    h = int(key[:8], 16) if all(c in "0123456789abcdef" for c in key[:8]) else 0
    return h % shards


# ------------------------------------------------------------------ record --

@dataclass
class View:
    key: str
    kind: str                 # "write" | "read"
    owner: str                # settlement region
    state: str                # live | prior | suppressed | relayed
    attempt: int = 1
    outcome: str = ""          # ok | refused | forwarded | replay-pending
    epoch: int = 0
    epoch_id: str = ""
    created: float = field(default_factory=time.monotonic)
    updated: float = field(default_factory=time.monotonic)
    reply_status: int = 0
    reply_body: bytes | None = None
    reply_headers: dict | None = None
    replay_of: str = ""
    sup_reason: str = ""

    def to_wire(self) -> dict:
        return {"k": self.key, "kind": self.kind, "owner": self.owner,
                "state": self.state, "attempt": self.attempt,
                "outcome": self.outcome, "epoch": self.epoch,
                "eid": self.epoch_id[:24], "sup": self.sup_reason}

    @classmethod
    def from_wire(cls, d: dict) -> "View":
        return cls(key=d["k"], kind=d.get("kind", "write"), owner=d.get("owner", ""),
                   state=d.get("state", "live"), attempt=fmax(d), outcome=d.get("outcome", ""),
                   epoch=d.get("epoch", 0), epoch_id=d.get("eid", ""), sup_reason=d.get("sup", ""))


def fmax(d) -> int:
    try:
        return max(1, int(d.get("attempt", 1)))
    except (TypeError, ValueError):
        return 1


# ------------------------------------------------------------------ store --

class ViewStore:
    """Sharded, lock-per-shard map: cheap to copy, cheap to diff."""

    SHARDS = 16

    def __init__(self):
        self._locks = {i: asyncio.Lock() for i in range(self.SHARDS)}
        self._views: dict[str, View] = {}
        self._superseded: dict[str, View] = {}
        self._history: list[dict] = []
        self.dirty = False
        self.generation = 0

    # -- sync API is only used while holding the shard lock, or by tests ----

    def get(self, key: str) -> View | None:
        return self._views.get(key)

    def all(self) -> dict[str, View]:
        return dict(self._views)

    def live_for(self, owner: str) -> list[View]:
        return [v for v in self._views.values()
                if v.owner == owner and v.state == "live"]

    def mark_prior(self, owner_leaving: str, epoch: int, epoch_id: str) -> int:
        n = 0
        for v in self._views.values():
            if v.owner == owner_leaving and v.state == "live":
                v.state = "prior"
                v.updated = time.monotonic()
                self._history.append(v.to_wire())
                n += 1
        if n:
            self.generation += 1
        return n

    def install(self, v: View) -> None:
        self._views[v.key] = v
        self.generation += 1

    def merge_view(self, v: View) -> None:
        """Monotone merge: never regress prior->live."""
        cur = self._views.get(v.key)
        if cur is None:
            self._views[v.key] = v
            self.generation += 1
            return
        rank = {"live": 0, "relayed": 1, "prior": 2, "suppressed": 2}
        if rank.get(v.state, 9) > rank.get(cur.state, 9):
            self._views[v.key] = v
            self.generation += 1


# --------------------------------------------------------------- consensus --

class MigrationError(Exception):
    def __init__(self, code: str, message: str = "", status: int = 409):
        super().__init__(message or code)
        self.code = code
        self.status = status
        self.message = message


NO_QUORUM = MigrationError("no-quorum", "region cannot reach quorum", 503)
NOT_LIVE = MigrationError("not-live", "region is not the settled owner", 409)
CONFLICT = MigrationError("epoch-conflict", "epoch was superseded", 409)
BAD_REQUEST = MigrationError("bad-request", "malformed migration", 400)
UNAUTHORIZED = MigrationError("unauthorized", "missing or wrong forwarding token", 401)


@dataclass
class Settled:
    epoch: int
    epoch_id: str
    owner: str
    generation: int


class Membership:
    """Epoch ledger. A promote publishes a single (epoch, epoch_id, owner)."""

    def __init__(self, region: str):
        self.region = region
        self.epoch = 0
        self.epoch_id = ""
        self.owner = ""
        self.generation = 0
        self.imported_prior: list[dict] = []

    def adopt(self, epoch: int, epoch_id: str, owner: str) -> bool:
        if epoch < self.epoch:
            return False
        if epoch == self.epoch and self.epoch_id == epoch_id and self.owner == owner:
            return True
        self.epoch, self.epoch_id, self.owner = epoch, epoch_id, owner
        self.generation += 1
        return True

    def is_live(self, region: str) -> bool:
        return self.owner == region and self.epoch > 0
