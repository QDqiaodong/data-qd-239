"""Tests for exact guarded-range computation and online-change coordination."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import shards
from shards import GuardWriteConflict, Scan, Shards, StaleRange


def publish(store, rows):
    ticket = store.begin_ingest(len(rows))
    ticket.append(rows)
    ticket.finish()
    return ticket, ticket.publish()


def activate_counter():
    calls = []

    def activate():
        calls.append("activated")
        return "derived-index"

    return calls, activate


class GuardedReadShapeTest(TestCase):
    def test_returns_same_scan_as_plain_read(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "a"), (12, "x"), (12, "x"), (13, "y")])
            plain = store.read(10, 14)
            scan, guard = store.guarded_read(10, 14)
            self.assertEqual(scan, plain)
            self.assertIsInstance(scan, Scan)
            # Zero-width protects nothing and still matches read().
            empty_scan, empty_guard = store.guarded_read(11, 11)
            self.assertEqual(empty_scan, Scan((), ()))
            self.assertEqual(empty_guard.commit(lambda: "ok"), "ok")
            guard.close()
            with self.assertRaises(ValueError):
                guard.commit(lambda: None)

    def test_reversed_range_and_failed_read_leave_no_guard(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            with self.assertRaises(ValueError):
                store.guarded_read(5, 4)
            self.assertEqual(store._guards, set())

            shard = store.seal([(12, "x")])
            shard.unlink()  # intersecting fault injection
            with self.assertRaises(Exception):
                store.guarded_read(10, 14)
            self.assertEqual(store._guards, set())

    def test_at_most_32_unended_guards(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            guards = []
            for index in range(32):
                _scan, guard = store.guarded_read(index, index + 1)
                guards.append(guard)
            with self.assertRaises(ValueError):
                store.guarded_read(0, 100)
            guards[0].close()
            _scan, replacement = store.guarded_read(0, 100)
            replacement.close()

    def test_guard_stores_no_rows_or_connections(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(11, "value")])
            _scan, guard = store.guarded_read(10, 12)
            # Only the range and validity bookkeeping are retained.
            self.assertEqual(
                (guard._start, guard._stop, guard._valid), (10, 12, True)
            )
            self.assertFalse(set(vars(guard)) & {"rows", "_rows", "_conn"})
            guard.close()

    def test_commit_validation_does_not_open_sqlite(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(11, "value")])
            _scan, guard = store.guarded_read(10, 12)
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                self.assertEqual(guard.commit(lambda: 7), 7)
            connect.assert_not_called()


class CommitContractTest(TestCase):
    def test_invalid_callback_does_not_end_the_guard(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            for bad in (None, 3, "activate"):
                with self.assertRaises(ValueError):
                    guard.commit(bad)
            self.assertIn(guard, store._guards)
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_callback_exception_propagates_and_ends_the_guard(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            calls = []

            def activate():
                calls.append("called")
                raise RuntimeError("downstream failure")

            with self.assertRaises(RuntimeError):
                guard.commit(activate)
            self.assertEqual(calls, ["called"])
            # No retry, and a fresh commit now rejects the ended guard.
            self.assertNotIn(guard, store._guards)
            with self.assertRaises(ValueError):
                guard.commit(lambda: calls.append("again"))

    def test_close_is_idempotent_and_blocks_commit(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            guard.close()
            guard.close()
            self.assertNotIn(guard, store._guards)
            with self.assertRaises(ValueError):
                guard.commit(lambda: None)


class AcceptanceOneTest(TestCase):
    """Same envelope, different actual keys."""

    def _prepare(self, keys):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket, public = publish(store, keys)
            return store, ticket, public

    def test_same_envelope_disjoint_keys_both_succeed(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(3)
            ticket.append([(0, "v0"), (5, "v5"), (20, "v20")])
            ticket.finish()
            scan, guard = store.guarded_read(10, 20)
            self.assertEqual(scan.rows, ())
            calls, activate = activate_counter()
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                ticket.publish()
            connect.assert_not_called()
            self.assertEqual(guard.commit(activate), "derived-index")
            self.assertEqual(calls, ["activated"])
            self.assertEqual(store.read(10, 20).rows, ())

    def test_same_envelope_matching_key_rejects_stale_activation(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(3)
            ticket.append([(0, "v0"), (15, "v15"), (20, "v20")])
            ticket.finish()
            scan, guard = store.guarded_read(10, 20)
            self.assertEqual(scan.rows, ())
            calls, activate = activate_counter()
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                ticket.publish()
            connect.assert_not_called()
            self.assertEqual(store.read(10, 20).rows, ((15, "v15"),))
            with self.assertRaises(StaleRange):
                guard.commit(activate)
            self.assertEqual(calls, [])  # downstream action never fired
            self.assertEqual(store.read(10, 20).rows, ((15, "v15"),))

    def test_failed_seal_with_late_bad_key_keeps_guard_activatable(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "seed")])
            _scan, guard = store.guarded_read(10, 20)
            before = store.read(-10, 30)
            calls, activate = activate_counter()

            def rows():
                yield (15, "would-match")
                yield ("bad-key", "invalid")

            with self.assertRaises(ValueError):
                store.seal(rows())
            # A rejected seal is not an online change.
            self.assertEqual(store.read(-10, 30), before)
            self.assertEqual(guard.commit(activate), "derived-index")
            self.assertEqual(calls, ["activated"])

    def test_legal_intersecting_seal_follows_writer_wins_contract(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            calls = []
            public = store.seal([(15, "match")])
            self.assertTrue(public.exists())
            self.assertEqual(store.read(10, 20).rows, ((15, "match"),))
            with self.assertRaises(StaleRange):
                guard.commit(lambda: calls.append("activated"))
            self.assertEqual(calls, [])


class AcceptanceTwoTest(TestCase):
    """Routing changes are not input changes; watermark-unchanged can still delete."""

    def _seed(self, tmp):
        store = Shards(tmp)
        a = store.seal([(10, "a"), (90, "a-cold")])
        wm_a = store.watermark
        b = store.seal([(10, "b"), (10, "b"), (99, "b-cold")])
        return store, a, b, wm_a

    def test_compaction_route_change_keeps_guard_valid(self):
        with TemporaryDirectory() as tmp:
            store, a, b, wm_a = self._seed(tmp)
            scan, guard = store.guarded_read(10, 20)
            self.assertEqual(
                scan.rows, ((10, "a"), (10, "b"), (10, "b"))
            )
            done = store.compact(
                10, 11, [a.name, b.name], min_retired=0, move_limit=3
            )
            self.assertLessEqual(len(done.retired), 3)
            # The hot bag actually serves the band, with unchanged contents.
            current = store.read(10, 20)
            self.assertIn(done.hot, current.opened)
            self.assertEqual(current.rows, scan.rows)
            calls, activate = activate_counter()
            self.assertEqual(guard.commit(activate), "derived-index")
            self.assertEqual(calls, ["activated"])

    def test_expiration_removing_guarded_rows_stales_only_that_computation(self):
        with TemporaryDirectory() as tmp:
            store, a, b, wm_a = self._seed(tmp)
            store.compact(
                10, 11, [a.name, b.name], min_retired=0, move_limit=3
            )
            _s1, first = store.guarded_read(10, 20)
            _s2, second = store.guarded_read(98, 101)

            result = store.expire_through(wm_a, keep_files=0, save_rows=0)
            self.assertEqual(result.held, ())
            # Expiration never advances the publication watermark.
            self.assertEqual(store.watermark, 5)
            self.assertEqual(store.read(10, 20).rows, ((10, "b"), (10, "b")))

            calls = []
            with self.assertRaises(StaleRange):
                first.commit(lambda: calls.append("first"))
            self.assertEqual(calls, [])
            # The disjoint computation is unaffected and delivers B's cold tail.
            self.assertEqual(second.commit(lambda: "cold-tail"), "cold-tail")
            self.assertEqual(store.read(98, 101).rows, ((99, "b-cold"),))
            self.assertEqual(store.read(10, 20).rows, ((10, "b"), (10, "b")))

    def test_expiration_without_intersection_keeps_guard_valid(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(10, "a"), (90, "a-cold")])
            wm_a = store.watermark
            store.seal([(10, "b"), (99, "b-cold")])
            _scan, guard = store.guarded_read(50, 60)
            store.expire_through(wm_a, keep_files=0, save_rows=0)
            self.assertEqual(guard.commit(lambda: "ok"), "ok")


class AcceptanceThreeTest(TestCase):
    """Empty read then a real online lifecycle."""

    def test_publish_then_expire_invalidates_empty_read(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            scan, guard = store.guarded_read(10, 20)
            self.assertEqual(scan.rows, ())

            ticket = store.begin_ingest(1)
            ticket.append([(15, "x")])
            ticket.finish()
            public = ticket.publish()
            wm = store.watermark
            self.assertEqual(store.read(10, 20).rows, ((15, "x"),))

            store.expire_through(wm, keep_files=0, save_rows=0)
            self.assertEqual(store.read(10, 20).rows, ())

            calls = []
            with self.assertRaises(StaleRange):
                guard.commit(lambda: calls.append("activated"))
            self.assertEqual(calls, [])
            # The public file was retired by expiration (keys only at 15).
            self.assertNotIn(public.name, [s.name for s in store._manifest])


class GuardConflictExceptionTest(TestCase):
    def test_guard_write_conflict_is_importable(self):
        self.assertTrue(issubclass(GuardWriteConflict, Exception))


class IntersectionEdgeTest(TestCase):
    def test_zero_width_never_intersects_a_change(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(15, 15)
            store.seal([(15, "hit")])
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_write_outside_range_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            store.seal([(5, "below"), (20, "at-stop"), (100, "above")])
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_identical_key_republished_counts_as_change(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(15, "same")])
            scan, guard = store.guarded_read(10, 20)
            self.assertEqual(scan.rows, ((15, "same"),))
            # The exact same (key, value) becomes online a second time.
            store.seal([(15, "same")])
            with self.assertRaises(StaleRange):
                guard.commit(lambda: None)

    def test_ticket_prepared_before_guard_and_appended_after(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(4)
            ticket.append([(1, "outside")])
            ticket.finish()
            # Finished-but-unpublished ticket is not an online change.
            _scan, guard = store.guarded_read(10, 20)
            # Reopening the ticket is impossible after finish, so test the
            # preparation-before-guard path with its existing keys.
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                ticket.publish()
            connect.assert_not_called()
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_ticket_keys_recorded_after_guard_creation_still_conflict(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(4)
            ticket.append([(1, "outside")])
            _scan, guard = store.guarded_read(10, 20)
            ticket.append([(15, "late")])
            ticket.finish()
            ticket.publish()
            with self.assertRaises(StaleRange):
                guard.commit(lambda: None)

    def test_ticket_prepared_with_matching_key_before_guard_conflicts(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(2)
            ticket.append([(15, "matching")])
            ticket.finish()
            _scan, guard = store.guarded_read(10, 20)
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                ticket.publish()
            connect.assert_not_called()
            self.assertEqual(store.read(10, 20).rows, ((15, "matching"),))
            with self.assertRaises(StaleRange):
                guard.commit(lambda: None)

    def test_noop_expiration_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(15, "x")])
            _scan, guard = store.guarded_read(10, 20)
            # Boundary 0 is already the current boundary: a pure no-op.
            self.assertEqual(
                store.expire_through(0, keep_files=0, save_rows=0).retired, ()
            )
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_stale_guard_no_longer_blocks_anything(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            store.seal([(15, "first")])
            # Already stale; subsequent intersecting writes still succeed and
            # are never refused on behalf of a dead guard.
            store.seal([(16, "second")])
            self.assertEqual(
                store.read(10, 20).rows, ((15, "first"), (16, "second"))
            )
            with self.assertRaises(StaleRange):
                guard.commit(lambda: None)

    def test_multiple_guards_each_get_their_own_answer(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _s1, left = store.guarded_read(0, 10)
            _s2, right = store.guarded_read(10, 20)
            store.seal([(15, "hit")])
            self.assertEqual(left.commit(lambda: "left"), "left")
            with self.assertRaises(StaleRange):
                right.commit(lambda: None)

    def test_prepared_but_unpublished_matching_ticket_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(2)
            ticket.append([(15, "prepared")])
            _scan, guard = store.guarded_read(10, 20)
            # Preparing/finishing is not an online change; the key is only
            # recorded, never published.
            ticket.finish()
            self.assertEqual(guard.commit(lambda: "ok"), "ok")
            self.assertEqual(store.read(10, 20).rows, ())
            ticket.abort()

    def test_failed_seal_publish_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            _scan, guard = store.guarded_read(10, 20)
            with mock.patch.object(
                shards.os, "link", side_effect=OSError("injected")
            ):
                with self.assertRaises(OSError):
                    store.seal([(15, "never-online")])
            self.assertEqual(store.read(10, 20).rows, ())
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

    def test_failed_expiration_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(15, "old")])
            wm = store.watermark
            store.seal([(16, "new")])
            # An open export still needs the expired row, but both quotas are
            # zero, so preparation is refused without side effects.
            view = store.export(10, 20)
            _scan, guard = store.guarded_read(10, 20)
            with self.assertRaises(shards.ReplayCapacityError):
                store.expire_through(wm, keep_files=0, save_rows=0)
            self.assertEqual(store._boundary, 0)
            self.assertEqual(guard.commit(lambda: "ok"), "ok")
            view.close()

    def test_compaction_moving_matching_rows_does_not_invalidate(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(12, "a"), (8, "a-cold")])
            b = store.seal([(13, "b")])
            _scan, guard = store.guarded_read(10, 14)
            store.compact(10, 14, [a.name, b.name],
                          min_retired=1, move_limit=10)
            self.assertEqual(guard.commit(lambda: "ok"), "ok")

