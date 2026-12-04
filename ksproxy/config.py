"""Immutable configuration for one proxy node (one region)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    region: str
    peers: dict[str, tuple[str, int]]
    nominate_region: str | None = None
    # reply   -> view key is the request identity (method+path+body digest+principal)
    # pair    -> view key is (kind, principal, op) with a reply-scoped nonce
    nominate_view: str = "reply"
    view_key_mode: str = "nonce"       # "nonce": X-Request-Id | "digest"
    max_body: int = 1 << 20
    max_hops: int = 8
    connect_timeout: float = 1.0
    read_timeout: float = 5.0
    forward_timeout: float = 5.0
    hard_fail_after_forward: str = "synthetic"
    relay_hint: bool = True
    relay_hint_header: str = "X-KS-Migrate"
    mode: str = "overlay"              # overlay | switch_on_validate
    default_policy: str = "retry-read"
    apply_request_suppression: bool = True
    pull_interval: float = 0.25
    pull_single_flight: bool = True
    migrate_on_redirect_from_current: bool = True
    gc_interval: float = 10.0
    # Time a refusal may cause a replica write to be retried only via the
    # original forwarding path, never by the receiving peer.
    retry_window: float = 30.0
    fire_hint_with_view: bool = True

    def describe(self) -> dict:
        return {
            "region": self.region,
            "peers": {k: list(v) for k, v in self.peers.items()},
            "nominate": self.nominate_region,
            "view": self.nominate_view,
            "mode": self.mode,
            "key_mode": self.view_key_mode,
            "policy": self.default_policy,
        }
