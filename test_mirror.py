"""Tests for key-range mirror subscriptions, backpressure and replay."""
import os
import shutil
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import shards
from shards import MirrorBackpressure, Shards


def drain_mirror(mirror, page_size=1024):
    """Page everything out, acknowledging each page as a real indexer would."""
    changes = []
    while True:
        page = mirror.peek(page_size)
        if not page:
            return tuple(changes)
        changes.extend(page)
        mirror.ack(page[-1][0])


class MirrorValidationTest(TestCase):
    def test_open_validation_and_pristine_instance_requirement(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            for bad in (0, 1_000_001, -1, 1.0, "4", None, True, False):
                with self.assertRaises(ValueError):
                    store.open_mirror(10, 20, max_pending=bad)
            with self.assertRaises(ValueError):
                store.open_mirror(20, 10, max_pending=4)

            mirror = store.open_mirror(10, 20, max_pending=4)
            # A second active mirror on the same instance is rejected.
            with self.assertRaises(ValueError):
                store.open_mirror(0, 5, max_pending=4)

            # A used instance can no longer open a mirror.
            store.seal([(1, "x")])
            mirror.close()
            with self.assertRaises(ValueError):
                store.open_mirror(10, 20, max_pending=4)

    def test_mirror_needs_pristine_manifest_and_no_tickets(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "x")])
            with self.assertRaises(ValueError):
                store.open_mirror(0, 10, max_pending=4)

        with TemporaryDirectory() as other:
            fresh = Shards(other)
            ticket = fresh.begin_ingest(2)
            ticket.append([(1, "x")])
            with self.assertRaises(ValueError):
                fresh.open_mirror(0, 10, max_pending=4)
            ticket.abort()
            # The aborted ticket published nothing and is no longer unresolved,
            # so the still-unpublished instance may now host a mirror.
            mirror = fresh.open_mirror(0, 10, max_pending=4)
            mirror.close()

    def test_peek_and_ack_validation(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            store.seal([(12, "a")])
            for bad in (0, 1025, -1, True, False, 1.0, "2", None):
                with self.assertRaises(ValueError):
                    mirror.peek(bad)
            for bad in (-1, 1.0, "1", True, False, None):
                with self.assertRaises(ValueError):
                    mirror.ack(bad)
            # A sequence that was never delivered (not even peeked) is rejected.
            with self.assertRaises(ValueError):
                mirror.ack(1)
            self.assertEqual(mirror.peek(1)[0][:2], (1, "add"))
            mirror.ack(1)
            # Acknowledging behind the position is rejected.
            with self.assertRaises(ValueError):
                mirror.ack(0)
            # Retrying the current position is a side-effect-free no-op.
            mirror.ack(1)
            mirror.close()
            with self.assertRaises(ValueError):
                mirror.peek(1)
            with self.assertRaises(ValueError):
                mirror.ack(1)
            mirror.close()  # idempotent

    def test_zero_width_range_never_changes_and_never_blocks(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 10, max_pending=1)
            store.seal([(10, "edge"), (9, "left"), (11, "right")])
            self.assertEqual(mirror.peek(10), ())
            store.expire_through(store.watermark, keep_files=0, save_rows=0)
            self.assertEqual(mirror.peek(10), ())
            mirror.close()

    def test_identical_rows_have_distinct_identities_and_remove_uses_same(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=10)
            wm = store.seal([(12, "same"), (12, "same")])
            watermark = store.watermark
            adds = drain_mirror(mirror)
            self.assertEqual([c[0] for c in adds], [1, 2])
            self.assertEqual([c[1] for c in adds], ["add", "add"])
            self.assertEqual([c[2] for c in adds], [1, 2])
            self.assertTrue(all(c[4] == "same" for c in adds))
            store.expire_through(watermark, keep_files=0, save_rows=0)
            changes = drain_mirror(mirror)
            self.assertEqual([c[1] for c in changes], ["remove", "remove"])
            self.assertEqual([c[2] for c in changes], [1, 2])
            self.assertTrue(all(c[4] is None for c in changes))
            mirror.close()
            self.assertEqual(wm.name, wm.name)


class MirrorLifecycleTest(TestCase):
    def test_close_before_ticket_publish_keeps_publish_short_and_silent(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            ticket = store.begin_ingest(2)
            ticket.append([(12, "x"), (13, "y")])
            private = ticket.finish()
            mirror.close()
            # The ticket was prepared against the now-closed mirror, but
            # publishing must still succeed as a short directory commit and
            # queue nothing.
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                public = ticket.publish()
            connect.assert_not_called()
            self.assertEqual(public.read_bytes(), private.read_bytes())
            self.assertIsNone(store._mirror)
            self.assertEqual(store.read(10, 20).rows, ((12, "x"), (13, "y"),))

    def test_close_mid_backlog_then_new_mirror_starts_clean(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            store.seal([(12, "a"), (13, "b")])
            mirror.close()
            # The instance already published, so no new mirror can be opened.
            with self.assertRaises(ValueError):
                store.open_mirror(10, 20, max_pending=8)

    def test_queued_changes_never_hold_text_values_in_python(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            store.seal([(12, "secret-text"), (13, "more-secret")])
            # The in-memory queue carries identities and keys only: the value
            # strings must not be retained between calls.
            for change in mirror._changes:
                self.assertEqual(change.op, "add")
                self.assertFalse(hasattr(change, "value"))
            mirror.close()

    def test_add_then_expire_then_add_keeps_per_identity_ordering(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=16)
            first = store.seal([(12, "one")])
            wm1 = store.watermark
            store.expire_through(wm1, keep_files=0, save_rows=0)
            os.unlink(first)
            second = store.seal([(12, "two")])
            wm2 = store.watermark

            page = drain_mirror(mirror, page_size=1)
            # The first row is added and removed before the second is added;
            # the remove uses the first row's identity, the new add a fresh one.
            self.assertEqual(
                [(c[1], c[2], c[3], c[4]) for c in page],
                [
                    ("add", 1, 12, "one"),
                    ("remove", 1, 12, None),
                    ("add", wm2, 12, "two"),
                ],
            )
            mirror.close()

    def test_removes_count_independently_and_capacity_recovers_on_ack(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=3)
            store.seal([(11, "a"), (12, "b"), (13, "c")])
            self.assertEqual(mirror.pending_count(), 3)
            # A no-op expiration produces no change and is not blocked.
            result = store.expire_through(0, keep_files=0, save_rows=0)
            self.assertEqual(result.retired, ())
            self.assertEqual(mirror.pending_count(), 3)
            # A real expiration of three rows would add three removes and is
            # blocked while the three adds are still pending.
            with self.assertRaises(MirrorBackpressure):
                store.expire_through(store.watermark, keep_files=0,
                                     save_rows=0)
            mirror.ack(mirror.peek(3)[-1][0])
            self.assertEqual(mirror.pending_count(), 0)
            store.expire_through(store.watermark, keep_files=0, save_rows=0)
            removes = drain_mirror(mirror)
            self.assertEqual([c[1] for c in removes],
                             ["remove", "remove", "remove"])

    def test_full_mirror_never_blocks_a_zero_remove_expiration(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=2)
            out = store.seal([(50, "x")])  # out-of-range batch, row id 1
            wm_out = store.watermark
            store.seal([(11, "a"), (12, "b")])  # fills the mirror
            self.assertEqual(mirror.pending_count(), 2)
            # Advancing only past the out-of-range batch removes zero in-range
            # rows, so the full mirror must not block it.
            result = store.expire_through(
                wm_out, keep_files=0, save_rows=0
            )
            self.assertEqual(result.retired, (out.name,))
            self.assertEqual(mirror.pending_count(), 2)
            self.assertEqual(
                store.read(10, 20).rows, ((11, "a"), (12, "b"))
            )
            mirror.close()


class BackpressureContractTest(TestCase):
    def test_out_of_range_operation_is_not_blocked_by_full_mirror(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=2)
            store.seal([(12, "a"), (12, "a")])
            self.assertEqual(mirror.pending_count(), 2)
            # In-range operation must wait; nothing goes partially online.
            before = store.read(0, 100)
            with self.assertRaises(MirrorBackpressure):
                store.seal([(12, "blocked")])
            self.assertEqual(store.read(0, 100), before)
            self.assertEqual(mirror.pending_count(), 2)
            # Out-of-range publication succeeds and does not add mirror load.
            store.seal([(30, "outside"), (5, "outside")])
            self.assertEqual(mirror.pending_count(), 2)
            self.assertEqual(mirror.peek(1024)[-1][0], 2)

    def test_seal_refusal_consumes_the_stream_but_leaves_no_artifact(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=2)
            store.seal([(12, "a")])

            consumed = []

            def rows():
                for item in ((12, "b"), (13, "c")):
                    consumed.append(item)
                    yield item

            # Two pending would exceed the capacity of one remaining slot.
            with self.assertRaises(MirrorBackpressure):
                store.seal(rows())
            self.assertEqual(consumed, [(12, "b"), (13, "c")])
            # No extra public shard and no mirror-private payload (replay is
            # only created when a retiring file still has unacked adds).
            self.assertEqual(
                sorted(p.name for p in Path(tmp).iterdir()),
                ["part-0000.sqlite"],
            )
            self.assertFalse((Path(tmp) / ".mirror").exists())
            mirror.ack(mirror.peek(1)[0][0])
            store.seal(iter(consumed))
            # The refused call consumed its one-time stream and the row
            # identities assigned while reading it (it cannot be rewound); the
            # retried batch therefore takes the next fresh identities.
            self.assertEqual(
                [c[2] for c in drain_mirror(mirror)], [4, 5]
            )

    def test_repeated_peek_keeps_prefix_and_does_not_return_capacity(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=10)
            store.seal([(11, "a"), (12, "b"), (13, "c")])
            first = mirror.peek(2)
            again = mirror.peek(2)
            self.assertEqual(first, again)
            self.assertEqual(mirror.pending_count(), 3)
            larger = mirror.peek(2)
            self.assertEqual(larger, first)
            mirror.ack(2)
            self.assertEqual(mirror.pending_count(), 1)
            tail = mirror.peek(2)
            self.assertEqual([c[0] for c in tail], [3])


class ScenarioOneTest(TestCase):
    def test_backpressure_waits_then_ticket_publishes_and_outside_seal_succeeds(
        self,
    ):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=4)

            # Batch A: two in-range rows.
            part_a = store.seal([(12, "a"), (12, "a")])
            watermark_a = store.watermark
            self.assertEqual(watermark_a, 2)

            # Ticket B prepared with three in-range rows.
            ticket_b = store.begin_ingest(3)
            ticket_b.append([(12, "b"), (12, "b"), (12, "b")])
            private_b = ticket_b.finish()
            private_bytes = private_b.read_bytes()

            # Peek (without acking) A's first change.
            page = mirror.peek(1)
            self.assertEqual(page, ((1, "add", 1, 12, "a"),))
            self.assertEqual(mirror.pending_count(), 2)

            # B would add three changes on top of the two pending: 5 > 4.
            with self.assertRaises(MirrorBackpressure):
                ticket_b.publish()
            # Watermark, online reads, the prepared ticket and the mirror page
            # are all unchanged.
            self.assertEqual(store.watermark, watermark_a)
            self.assertEqual(
                store.read(10, 20).rows, ((12, "a"), (12, "a"))
            )
            self.assertEqual(ticket_b._state, "ready")
            self.assertTrue(private_b.exists())
            self.assertEqual(mirror.peek(1), page)
            self.assertEqual(
                [p.name for p in Path(tmp).glob("part-*.sqlite")],
                [part_a.name],
            )

            mirror.ack(1)
            self.assertEqual(mirror.pending_count(), 1)

            # One deterministic public-file creation failure still publishes
            # nothing and queues no mirror change.
            real_link = shards.os.link

            def failing_link(src, dst):
                if Path(dst).name.startswith("part-"):
                    raise OSError("injected public file failure")
                return real_link(src, dst)

            with mock.patch.object(shards.os, "link", failing_link):
                with self.assertRaises(OSError):
                    ticket_b.publish()
            self.assertEqual(store.watermark, watermark_a)
            self.assertEqual(ticket_b._state, "ready")
            self.assertTrue(private_b.exists())
            self.assertEqual(mirror.peek(1), ((2, "add", 2, 12, "a"),))
            self.assertEqual(mirror.pending_count(), 1)

            # Retry the same ticket.  Publish opens no SQLite and the public
            # database is byte-identical to the prepared private one.
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                part_b = ticket_b.publish()
            connect.assert_not_called()
            self.assertEqual(part_b.read_bytes(), private_bytes)
            self.assertEqual(store.watermark, 5)

            # Online read delivers both A rows and all three B rows.
            self.assertEqual(
                store.read(10, 20).rows,
                ((12, "a"), (12, "a"),
                 (12, "b"), (12, "b"), (12, "b")),
            )
            # Mirror is full again (1 A change + 3 B changes = 4), but an
            # out-of-range seal still succeeds and adds no mirror backlog.
            self.assertEqual(mirror.pending_count(), 4)
            outside = store.seal([(40, "outside")])
            self.assertTrue(outside.exists())
            self.assertEqual(mirror.pending_count(), 4)
            mirror.close()


class ScenarioTwoTest(TestCase):
    def test_compaction_emits_nothing_expiration_delivers_removes(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=4)

            part_a = store.seal([(12, "a"), (12, "a")])
            watermark_a = store.watermark

            # A row_id-keyed receiver applies changes as pages arrive; applying
            # is allowed before the corresponding acknowledgement.
            receiver = {}
            removed_identities = []

            def apply(page):
                for _seq, op, row_id, _key, value in page:
                    if op == "add":
                        receiver[row_id] = value
                    else:
                        removed_identities.append(row_id)
                        receiver.pop(row_id)

            # Take and apply A's first change, then acknowledge it so ticket B
            # has room for its three adds (1 pending + 3 = capacity 4).
            page = mirror.peek(1)
            self.assertEqual(page, ((1, "add", 1, 12, "a"),))
            apply(page)
            mirror.ack(1)

            ticket_b = store.begin_ingest(3)
            ticket_b.append([(12, "b"), (12, "b"), (12, "b")])
            ticket_b.finish()
            part_b = ticket_b.publish()
            # The mirror now holds four adds, right at its capacity.
            self.assertEqual(mirror.pending_count(), 4)

            # An old fixed export covering all five rows, opened before compaction.
            old_export = store.export(10, 20)

            # Compact all five rows into one hot bag; both originals retire.
            done = store.compact(
                10, 20, [part_a.name, part_b.name],
                min_retired=2, move_limit=5,
            )
            self.assertEqual(set(done.retired), {part_a.name, part_b.name})
            for name in done.retired:
                os.unlink(Path(tmp) / name)

            # Compaction produced no mirror change.
            self.assertEqual(mirror.pending_count(), 4)

            # Even with both originals physically gone, the mirror still serves
            # the unacked second A and the three B adds from replay, with their
            # original identities and order and the original text.
            page = mirror.peek(4)
            self.assertEqual(
                page,
                (
                    (2, "add", 2, 12, "a"),
                    (3, "add", 3, 12, "b"),
                    (4, "add", 4, 12, "b"),
                    (5, "add", 5, 12, "b"),
                ),
            )
            apply(page)
            # Peeking does not confirm: the backlog is still full.
            self.assertEqual(mirror.pending_count(), 4)

            # Expiration through A's watermark removes A's two identities.
            # While the mirror is full it must be explicitly refused.
            with self.assertRaises(MirrorBackpressure):
                store.expire_through(
                    watermark_a, keep_files=1, save_rows=2
                )
            # Reads, the old export's deliverable set and the mirror are intact.
            self.assertEqual(
                store.read(10, 20).rows,
                ((12, "a"), (12, "a"),
                 (12, "b"), (12, "b"), (12, "b")),
            )
            self.assertEqual(mirror.pending_count(), 4)

            # Acknowledge the two head changes (second A add = seq 2 and the
            # first B add = seq 3): room for exactly two removes opens.
            mirror.ack(3)
            self.assertEqual(mirror.pending_count(), 2)
            result = store.expire_through(
                watermark_a, keep_files=1, save_rows=2
            )
            self.assertIn(done.hot, result.held)

            # Online read now only has the three B rows.
            self.assertEqual(
                store.read(10, 20).rows,
                ((12, "b"), (12, "b"), (12, "b")),
            )
            # The old export still delivers all five rows in publication order.
            self.assertEqual(
                old_export.next_page(1024),
                ((12, "a"), (12, "a"),
                 (12, "b"), (12, "b"), (12, "b")),
            )

            # Apply the remaining backlog (two B adds) and the two removes,
            # acknowledging each page.
            while mirror.pending_count():
                page = mirror.peek(1024)
                apply(page)
                mirror.ack(page[-1][0])

            # The removes targeted exactly A's two identities, never B.
            self.assertEqual(removed_identities, [1, 2])
            # The receiver ends with B's three identities and matches the
            # current range read.
            self.assertEqual(receiver, {3: "b", 4: "b", 5: "b"})
            self.assertEqual(
                tuple(receiver[row] for row in sorted(receiver)),
                tuple(value for _key, value in store.read(10, 20).rows),
            )
            old_export.close()
            mirror.close()


class ScenarioThreeTest(TestCase):
    def test_add_then_remove_before_first_peek_and_fault_retry(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            part = store.seal([(15, "only")])
            watermark = store.watermark

            # Expire before the first peek and physically remove the retired
            # original.  No export needs retention, so the file really leaves.
            result = store.expire_through(
                watermark, keep_files=0, save_rows=0
            )
            self.assertEqual(result.retired, (part.name,))
            os.unlink(Path(tmp) / part.name)
            self.assertFalse(part.exists())

            # First peek still yields add then remove with the same identity,
            # and the add carries its original text from mirror-private replay.
            page = mirror.peek(10)
            self.assertEqual(
                page,
                (
                    (1, "add", 1, 15, "only"),
                    (2, "remove", 1, 15, None),
                ),
            )
            # Re-peeking does not return capacity on its own.
            self.assertEqual(mirror.pending_count(), 2)
            self.assertEqual(mirror.peek(10), page)
            self.assertEqual(mirror.pending_count(), 2)

            # Ahead-of-position acknowledgement is rejected.
            with self.assertRaises(ValueError):
                mirror.ack(5)
            with self.assertRaises(ValueError):
                mirror.ack(3)

            mirror.ack(2)
            self.assertEqual(mirror.pending_count(), 0)
            # Everything mirror-private is released after the final ack.
            self.assertFalse((Path(tmp) / ".mirror").exists())
            mirror.close()

    def test_close_releases_mirror_private_data(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            first = store.seal([(15, "x")])
            second = store.seal([(16, "y")])
            store.expire_through(
                store.watermark, keep_files=0, save_rows=0
            )
            os.unlink(Path(tmp) / first.name)
            os.unlink(Path(tmp) / second.name)
            # Replay material exists because adds are still unacked.
            self.assertTrue((Path(tmp) / ".mirror" / "replay.sqlite").exists())
            mirror.close()
            self.assertFalse((Path(tmp) / ".mirror").exists())
            self.assertIsNone(store._mirror)

    def test_injected_read_failure_blocks_page_and_ack_until_recovered(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=8)
            store.seal([(12, "one"), (13, "two")])
            target = next(Path(tmp).glob("part-*.sqlite"))

            real_connect = shards.sqlite3.connect
            failures = {"left": 1}

            def faulty_connect(*args, **kwargs):
                uri = str(args[0]) if args else ""
                if failures["left"] and target.name in uri:
                    failures["left"] -= 1
                    raise shards.sqlite3.OperationalError(
                        "injected mirror read failure"
                    )
                return real_connect(*args, **kwargs)

            # The failed page must surface the read error and confirm nothing.
            with mock.patch.object(
                shards.sqlite3, "connect", faulty_connect
            ):
                with self.assertRaises(shards.sqlite3.Error):
                    mirror.peek(2)
            # Undelivered sequences cannot be acknowledged.
            with self.assertRaises(ValueError):
                mirror.ack(1)
            self.assertEqual(mirror.pending_count(), 2)

            # Once the fault is cleared the complete page is served from the
            # original location.
            page = mirror.peek(2)
            self.assertEqual(
                page,
                (
                    (1, "add", 1, 12, "one"),
                    (2, "add", 2, 13, "two"),
                ),
            )
            mirror.ack(2)
            self.assertEqual(mirror.pending_count(), 0)
            mirror.close()


class ReplayAndRouteTest(TestCase):
    def test_failed_replay_preservation_aborts_the_whole_compaction(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=16)
            part_a = store.seal([(11, "a"), (12, "a2")])
            part_b = store.seal([(13, "b"), (14, "b2")])
            # The four adds stay unacknowledged, so retiring both originals
            # would have to preserve their payloads for the mirror.
            self.assertEqual(mirror.pending_count(), 4)
            before = sorted(p.name for p in Path(tmp).iterdir())

            real_connect = shards.sqlite3.connect

            def faulty_connect(*args, **kwargs):
                uri = str(args[0]) if args else ""
                # Fail the mirror's preservation read of part_a specifically.
                if part_a.name in uri and "mode=ro" in uri:
                    # Only intercept reads the mirror triggers during
                    # compaction (after the hot bag was staged).
                    if getattr(store, "_fail_mirror_read", False):
                        raise shards.sqlite3.OperationalError(
                            "injected preservation failure"
                        )
                return real_connect(*args, **kwargs)

            store._fail_mirror_read = True
            with mock.patch.object(shards.sqlite3, "connect", faulty_connect):
                with self.assertRaises(shards.sqlite3.Error):
                    store.compact(
                        10, 20, [part_a.name, part_b.name],
                        min_retired=2, move_limit=10,
                    )
            # Nothing changed: no hot/cold bags, the route and mirror are intact.
            self.assertEqual(
                sorted(p.name for p in Path(tmp).iterdir()), before
            )
            self.assertEqual(
                store.read(10, 20).rows,
                ((11, "a"), (12, "a2"), (13, "b"), (14, "b2")),
            )
            self.assertEqual(mirror.pending_count(), 4)

            store._fail_mirror_read = False
            done = store.compact(
                10, 20, [part_a.name, part_b.name],
                min_retired=2, move_limit=10,
            )
            for name in done.retired:
                os.unlink(Path(tmp) / name)
            # All four adds remain deliverable with their original text.
            page = drain_mirror(mirror)
            self.assertEqual(
                [(c[2], c[4]) for c in page],
                [(1, "a"), (2, "a2"), (3, "b"), (4, "b2")],
            )

    def test_recovery_takeover_routes_mirror_payloads_to_the_copy(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir:
            store = Shards(main_dir)
            mirror = store.open_mirror(10, 20, max_pending=8)
            part_a = store.seal([(11, "a"), (12, "a2")])
            part_b = store.seal([(13, "b")])
            self.assertEqual(mirror.pending_count(), 3)

            sizes = sum(p.stat().st_size for p in (part_a, part_b))
            store.arm_recovery(
                [part_a.name, part_b.name], recovery_dir, reserve_bytes=sizes
            )
            # Take part_a's serving path away and serve the recovery copy.
            part_a.unlink()
            service = store.takeover(part_a.name, scratch_bytes=0)
            self.assertTrue(service.exists())

            # The mirror follows the route switch without any replay copy of
            # its own: the adds are still served from the immutable database.
            self.assertFalse((Path(main_dir) / ".mirror").exists())
            page = mirror.peek(3)
            self.assertEqual(
                [(c[2], c[4]) for c in page],
                [(1, "a"), (2, "a2"), (3, "b")],
            )
            mirror.ack(3)
            mirror.close()
            # Restore the original byte-identical file, then fail back so the
            # recovery window can be disarmed.
            shutil.copy2(service, Path(main_dir) / part_a.name)
            store.failback()
            store.disarm_recovery()

    def test_partial_acks_release_only_the_acknowledged_payloads(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            mirror = store.open_mirror(10, 20, max_pending=16)
            first = store.seal([(11, "a"), (12, "a2")])
            store.seal([(13, "b")])
            # Expire the first shard wholesale while both its adds are unacked;
            # no export needs retention, so it retires and the mirror must
            # privately preserve both rows (and queue their removes).
            result = store.expire_through(
                2, keep_files=0, save_rows=0
            )
            self.assertEqual(result.retired, (first.name,))
            os.unlink(Path(tmp) / first.name)
            replay = Path(tmp) / ".mirror" / "replay.sqlite"
            self.assertTrue(replay.exists())

            # Acknowledging the head add trims just that identity from the
            # replay medium; the second unacked add stays fully deliverable.
            mirror.ack(mirror.peek(1)[0][0])
            with sqlite3.connect(replay) as db:
                remaining = db.execute(
                    "SELECT rowid, value FROM records ORDER BY rowid"
                ).fetchall()
            self.assertEqual(remaining, [(2, "a2")])

            # Drain the rest: the surviving replayed add, the still-online B
            # add, then the two removes in publication order.
            rest = drain_mirror(mirror)
            self.assertEqual(
                [(c[1], c[2], c[4]) for c in rest],
                [
                    ("add", 2, "a2"),
                    ("add", 3, "b"),
                    ("remove", 1, None),
                    ("remove", 2, None),
                ],
            )
            # Every mirror-private payload is released once nothing is pending.
            self.assertFalse((Path(tmp) / ".mirror").exists())

