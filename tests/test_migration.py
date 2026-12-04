"""End-to-end tests: real sockets, long-lived clients, migration and rollback."""

import asyncio
import json
import unittest

from ksproxy.harness import World

_next_base = [9400]


def base():
    _next_base[0] += 500
    return _next_base[0]


class WorldTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.world = World(base=base())

    async def asyncTearDown(self):
        await self.world.stop()

    def assertSingleApply(self):
        dbl = self.world.double_applies()
        self.assertEqual(dbl, [], f"double applies: {dbl}")


class TestBasics(WorldTest):
    async def test_write_read_roundtrip_and_keepalive(self):
        await self.world.start()
        conn = await self.world.connect("A")
        r, ident = await self.world.write(conn, "k1", "v1")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.headers.get("x-ks-served-by"), "A")
        r2, _ = await self.world.write(conn, "k1", "v2")
        self.assertEqual(r2.status, 200)
        got = await self.world.read(conn, "k1")
        self.assertEqual(got.status, 200)
        self.assertEqual(json.loads(got.body)["value"], "v2")
        # keep-alive: both requests on the same client connection
        self.assertEqual(conn.requests, 3)
        self.assertEqual(self.world.origins["A"].applies, 2)

    async def test_same_identity_retry_is_replayed_not_reapplied(self):
        await self.world.start()
        conn = await self.world.connect("A")
        r1, ident = await self.world.write(conn, "k1", "v1")
        self.assertEqual(r1.status, 200)
        r2, _ = await self.world.write(await self.world.connect("A"), "k1", "v1",
                                       identity=ident)
        self.assertEqual(r2.status, 200)
        self.assertEqual(r2.headers.get("x-ks-applied"), "1")
        self.assertEqual(self.world.origins["A"].applies, 1)
        self.assertSingleApply()

    async def test_distinct_identities_both_apply(self):
        await self.world.start()
        conn = await self.world.connect("A")
        r1, _ = await self.world.write(conn, "k1", "v1")
        r2, _ = await self.world.write(conn, "k1", "v2")
        self.assertEqual((r1.status, r2.status), (200, 200))
        self.assertEqual(self.world.origins["A"].applies, 2)


class TestMigration(WorldTest):
    async def test_migrate_preserves_values_and_routes_new_writes(self):
        await self.world.start()
        conn = await self.world.connect("A")
        for k, v in (("ka", "1"), ("kb", "2"), ("kc", "3")):
            r, _ = await self.world.write(conn, k, v)
            self.assertEqual(r.status, 200)
        status, report = await self.world.migrate("B")
        self.assertEqual(status, 200, report)
        self.assertEqual(report["mode"], "fence")
        for k in ("ka", "kb", "kc"):
            got = await self.world.read(conn, k)
            self.assertEqual(got.status, 200, got.body)
            self.assertEqual(json.loads(got.body)["region"], "B",
                             "read should be served by the new owner")
        r, _ = await self.world.write(conn, "kd", "4")
        self.assertEqual(r.headers.get("x-ks-served-by"), "B")
        self.assertSingleApply()

    async def test_migration_epoch_advances_and_old_region_is_fenced(self):
        await self.world.start()
        conn = await self.world.connect("A")
        await self.world.write(conn, "k1", "v1")
        status, report = await self.world.migrate("B")
        self.assertEqual(status, 200)
        shard = report["shards"][0]["shard"]
        st = await self.world.origin_state("A")
        self.assertIn(shard, st["sealed_shards"])
        self.assertGreater(st["fence_epoch"], 0)

    async def test_client_connection_survives_migration_in_req_mode(self):
        await self.world.start()
        conn = await self.world.connect("A")
        await self.world.write(conn, "k1", "v1")
        n_before = conn.requests
        await self.world.migrate("B")
        r, _ = await self.world.write(conn, "k1", "v2")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.headers.get("x-ks-served-by"), "B")
        self.assertEqual(conn.requests, n_before + 1)   # no reconnect needed

    async def test_rollback_returns_shard_and_single_apply(self):
        await self.world.start()
        conn = await self.world.connect("A")
        await self.world.write(conn, "k1", "v1")
        await self.world.migrate("B")
        r, _ = await self.world.write(conn, "k1", "v2")
        self.assertEqual(r.headers.get("x-ks-served-by"), "B")
        status, report = await self.world.rollback()
        self.assertEqual(status, 200, report)
        got = await self.world.read(conn, "k1")
        self.assertEqual(got.status, 200)
        self.assertEqual(json.loads(got.body)["region"], "A")
        r2, _ = await self.world.write(conn, "k1", "v3")
        self.assertEqual(r2.headers.get("x-ks-served-by"), "A")
        self.assertSingleApply()


class TestLateResponses(WorldTest):
    async def test_fence_mode_late_write_is_completed_or_retried_once(self):
        await self.world.start(apply_delay=0.4, reply_delay=0.3, seal_mode="fence",
                               drain_deadline=1.0)
        conn = await self.world.connect("A")
        ident = "late-1"
        task = asyncio.create_task(
            self.world.write(conn, "kslow", "vA", identity=ident, timeout=10))
        while ident not in self.world.ledger.views:
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.03)          # still inside the apply delay
        status, report = await self.world.migrate("B", mode="fence")
        self.assertEqual(status, 200, report)
        resp, _ = await task
        self.assertEqual(resp.status, 200)
        # whichever region won, the write applies exactly once
        self.assertSingleApply()
        dup, _ = await self.world.write(await self.world.connect("A"), "kslow", "vA",
                                        identity=ident)
        self.assertEqual(dup.headers.get("x-ks-applied"), "1")
        self.assertSingleApply()
        view = self.world.ledger.views[ident]
        self.assertIn(view.state, ("settled_applied", "uncertain"))

    async def test_drain_mode_lets_pre_seal_write_finish_and_mirrors_state(self):
        await self.world.start(apply_delay=0.4, reply_delay=0.5, seal_mode="drain",
                               drain_deadline=2.0)
        conn = await self.world.connect("A")
        ident = "late-2"
        task = asyncio.create_task(
            self.world.write(conn, "kslow2", "vD", identity=ident, timeout=10))
        while ident not in self.world.ledger.views:
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.03)
        status, report = await self.world.migrate("B", mode="drain")
        self.assertEqual(status, 200, report)
        resp, _ = await task
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("x-ks-served-by"), "A")
        await asyncio.sleep(0.5)          # allow the mirror loop to run
        # the value reached B by *state copy*, not by re-applying the write
        self.assertEqual(self.world.origins["B"].values.get("kslow2"), "vD")
        self.assertEqual(self.world.origins["B"].applies, 0)
        self.assertSingleApply()
        got = await self.world.read(await self.world.connect("A"), "kslow2")
        self.assertEqual(json.loads(got.body)["value"], "vD")


class TestRedirects(WorldTest):
    async def test_upstream_redirect_is_absorbed_by_the_proxy(self):
        await self.world.start(redirect_keys={"kr"})
        # only A redirects; B is the resolved target and must serve normally
        self.world.origins["B"].redirect_keys = set()
        conn = await self.world.connect("A")
        r, _ = await self.world.write(conn, "kr", "v1")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.headers.get("x-ks-served-by"), "B")
        self.assertGreater(self.world.origins["A"].redirects, 0)
        got = await self.world.read(conn, "kr")
        self.assertEqual(json.loads(got.body)["value"], "v1")

    async def test_redirect_after_apply_does_not_reissue_the_write(self):
        await self.world.start(redirect_after_apply_keys={"kr2"})
        conn = await self.world.connect("A")
        r, _ = await self.world.write(conn, "kr2", "v1")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.headers.get("x-ks-applied"), "1")
        self.assertEqual(self.world.origins["A"].applies, 1)
        self.assertSingleApply()

    async def test_redirect_loop_is_bounded(self):
        await self.world.start(redirect_keys={"kloop"})
        self.world.origins["B"].redirect_keys = {"kloop"}
        r, _ = await self.world.write(await self.world.connect("A"), "kloop", "v", timeout=15)
        self.assertEqual(r.status, 508)
        self.assertSingleApply()


class TestConnectionStrategy(WorldTest):
    async def test_conn_mode_closes_pinned_connections_on_notify(self):
        await self.world.start()
        await self.world.set_strategy("conn")
        conn = await self.world.connect("A")
        await self.world.write(conn, "k1", "v1")
        await self.world.migrate("B")
        await asyncio.sleep(0.1)
        state = await self.world.proxy_state("A")
        self.assertGreater(state["closed_conns"], 0)
        # the pinned connection now refuses rather than silently writing to A
        r, _ = await self.world.write(conn, "k1", "v2")
        self.assertEqual(r.status, 409)
        self.assertEqual(r.headers.get("x-ks-retry"), None)
        self.assertIn("connection-switched", r.text())
        # a fresh connection re-pins at B
        r2, _ = await self.world.write(await self.world.connect("A"), "k1", "v3")
        self.assertEqual(r2.status, 200)
        self.assertEqual(r2.headers.get("x-ks-served-by"), "B")
        self.assertSingleApply()

    async def test_conn_mode_never_double_applies_across_migration(self):
        await self.world.start()
        await self.world.set_strategy("conn")
        conns = [await self.world.connect("A") for _ in range(4)]
        tasks = [self.world.write(c, f"k{i}", f"v{i}") for i, c in enumerate(conns)]
        for t in tasks:
            r, _ = await t
            self.assertEqual(r.status, 200)
        await self.world.migrate("B")
        await asyncio.sleep(0.1)
        for i in range(4):
            r, _ = await self.world.write(await self.world.connect("B"),
                                          f"k{i}", f"v{i}-b")
            self.assertEqual(r.status, 200)
        self.assertSingleApply()


class TestMigrationUnderLoad(WorldTest):
    async def test_late_write_across_migrate_and_rollback_is_never_doubled(self):
        await self.world.start(apply_delay=0.35, reply_delay=0.45, seal_mode="drain",
                               drain_deadline=2.0)
        conn = await self.world.connect("A")
        ident = "rc-1"
        task = asyncio.create_task(
            self.world.write(conn, "krc", "v1", identity=ident, timeout=12))
        while ident not in self.world.ledger.views:
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.02)
        await self.world.migrate("B", mode="drain")
        await asyncio.sleep(0.4)
        await self.world.rollback(mode="drain")
        resp, _ = await task
        self.assertEqual(resp.status, 200)
        # exactly one region applied it, and the identity is not duplicated
        self.assertSingleApply()
        await asyncio.sleep(0.5)
        view = self.world.ledger.views[ident]
        self.assertEqual(view.state, "settled_applied")
        # after rollback the value is readable from A
        got = await self.world.read(await self.world.connect("A"), "krc")
        self.assertEqual(got.status, 200, got.body)
        self.assertEqual(json.loads(got.body)["value"], "v1")

    async def test_duplicate_identity_racing_a_migration_applies_once(self):
        await self.world.start(apply_delay=0.25, seal_mode="fence", drain_deadline=1.0)
        ident = "race-1"
        conn_a = await self.world.connect("A")
        first = asyncio.create_task(
            self.world.write(conn_a, "krace", "v1", identity=ident, timeout=10))
        while ident not in self.world.ledger.views:
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.02)
        # a duplicate on a *different* connection while the shard moves
        dup = asyncio.create_task(
            self.world.write(await self.world.connect("B"), "krace", "v1",
                             identity=ident, timeout=10))
        await self.world.migrate("B", mode="fence")
        r1, _ = await first
        r2, _ = await dup
        self.assertEqual(r1.status, 200)
        # the duplicate is either replayed (applied=1) or suppressed (409)
        if r2.status == 200:
            self.assertEqual(r2.headers.get("x-ks-applied"), "1")
        else:
            self.assertEqual(r2.status, 409)
        self.assertSingleApply()
        self.assertEqual(self.world.ledger.double_settles, 0)

    async def test_conn_strategy_is_safe_under_migration_load(self):
        await self.world.start(apply_delay=0.02, reply_delay=0.03)
        await self.world.set_strategy("conn")
        stop = asyncio.Event()
        errors: list[str] = []

        async def worker(name: str):
            conn = await self.world.connect("A", client_id=name)
            i = 0
            while not stop.is_set():
                try:
                    if conn.closed:
                        conn = await self.world.connect("A", client_id=name)
                    ident = f"{name}-{i}"
                    resp, _ = await self.world.write(conn, "khot", str(i),
                                                    identity=ident, client_id=name,
                                                    timeout=6.0)
                    if resp.status >= 500:
                        errors.append(f"{name}:{i}:{resp.status}")
                    if resp.status == 409 and (resp.headers.get("x-ks-retry-safe") == "0"):
                        errors.append(f"{name}:{i}:hard409")
                except Exception:
                    conn = await self.world.connect("A", client_id=name)
                i += 1
                await asyncio.sleep(0.02)

        tasks = [asyncio.create_task(worker(f"w{k}")) for k in range(4)]
        await asyncio.sleep(0.5)
        await self.world.migrate("B")
        await asyncio.sleep(0.5)
        await self.world.rollback()
        await asyncio.sleep(0.5)
        stop.set()
        for t in tasks:
            await t
        self.assertSingleApply()
        self.assertEqual(errors, [])
        self.assertEqual(self.world.ledger.double_settles, 0)


class TestUncertainOutcome(WorldTest):
    async def test_late_apply_after_drain_deadline_is_mirrored_not_replayed(self):
        # The apply delay must comfortably exceed the time migration takes to
        # reach its drain phase (freeze + seal of every shard) *and* the time
        # until the duplicate below is sent, so the claim is still in flight
        # both when the seal lands and when the duplicate arrives.  That setup
        # is normally ~10ms, but the asyncio debug loop used by
        # IsolatedAsyncioTestCase slows every round trip by orders of
        # magnitude, hence the generous margin.
        await self.world.start(apply_delay=6.0, reply_delay=1.0, seal_mode="drain",
                               drain_deadline=0.3, forward_timeout=10.0)
        conn = await self.world.connect("A")
        ident = "unc-1"
        task = asyncio.create_task(
            self.world.write(conn, "ku", "vU", identity=ident, timeout=15))
        while ident not in self.world.ledger.views:
            await asyncio.sleep(0.002)
        status, report = await self.world.migrate("B", mode="drain")
        self.assertEqual(status, 200)
        from ksproxy.ledger import shard_for
        shard = shard_for("ku")
        entry = next(s for s in report["shards"] if s["shard"] == shard)
        self.assertTrue(entry["drain"]["deadline_hit"])
        # a duplicate during uncertainty must be suppressed, not re-applied
        dup, _ = await self.world.write(await self.world.connect("A"), "ku", "vU",
                                        identity=ident, timeout=8)
        self.assertEqual(dup.status, 409)
        self.assertIn("outcome-uncertain", dup.text())
        resp, _ = await task
        self.assertEqual(resp.status, 200)
        await asyncio.sleep(1.0)
        ls = await self.world.ledger_state()
        self.assertEqual(ls["late_settles"], 1)
        self.assertEqual(ls["mirrored"], 1)
        # the late-applied value reached the new owner by state copy only
        self.assertEqual(self.world.origins["B"].values.get("ku"), "vU")
        self.assertEqual(self.world.origins["B"].applies, 0)
        self.assertSingleApply()


if __name__ == "__main__":
    unittest.main(verbosity=2)
