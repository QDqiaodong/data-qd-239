"""Tests for interleaved ticket preparation and acceptance-order publication."""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import shards
from shards import IngestOrderError, Scan, Shards


def drain(view, page_size=10):
    rows = []
    while True:
        page = view.next_page(page_size)
        if not page:
            return tuple(rows)
        rows.extend(page)


def record_pairs(path):
    with sqlite3.connect(path) as db:
        return [
            (key, value)
            for key, value in db.execute(
                "SELECT key, value FROM records ORDER BY rowid"
            )
        ]


def record_orders(path):
    with sqlite3.connect(path) as db:
        return [
            rowid
            for (rowid,) in db.execute(
                "SELECT rowid FROM records ORDER BY rowid"
            )
        ]


class NoConsume:
    def __iter__(self):
        return self

    def __next__(self):
        raise AssertionError("blocked seal consumed its one-time input")


class TicketValidationTest(TestCase):
    def test_max_rows_validation_does_not_take_a_queue_slot(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            for bad in (0, -1, 100_001, 1.0, "10", None, True, False):
                with self.assertRaises(ValueError):
                    store.begin_ingest(bad)
            self.assertEqual(store._tickets, [])
            self.assertEqual(store.watermark, 0)

            ticket = store.begin_ingest(1)
            ticket.append([(1, "ok")])
            ticket.finish()
            public = ticket.publish()
            self.assertEqual(public.name, "part-0000.sqlite")
            self.assertEqual(store.watermark, 1)

    def test_at_most_eight_unresolved_tickets(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            tickets = [store.begin_ingest(1) for _ in range(8)]
            with self.assertRaises(ValueError):
                store.begin_ingest(1)
            self.assertEqual(len(store._tickets), 8)

            tickets[0].abort()
            replacement = store.begin_ingest(1)
            self.assertEqual(len(store._tickets), 8)
            replacement.abort()
            for ticket in tickets[1:]:
                ticket.abort()
            self.assertEqual(store._tickets, [])

    def test_empty_chunks_and_empty_finish_state(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(2)
            ticket.append(())
            with self.assertRaises(ValueError):
                ticket.finish()

            ticket.append(iter(()))
            with self.assertRaises(ValueError):
                ticket.finish()

            ticket.append([(1, "x")])
            private = ticket.finish()
            private_bytes = private.read_bytes()
            self.assertEqual(record_pairs(private), [(1, "x")])
            with self.assertRaises(ValueError):
                ticket.append([(2, "y")])
            with self.assertRaises(ValueError):
                ticket.finish()

            public = ticket.publish()
            self.assertEqual(public.read_bytes(), private_bytes)
            for operation in (
                lambda: ticket.append([]),
                ticket.finish,
                ticket.publish,
                ticket.abort,
            ):
                with self.assertRaises(ValueError):
                    operation()

    def test_abort_rejects_second_terminal_operation(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(1)
            ticket.append([(1, "x")])
            private = ticket._path
            ticket.abort()
            self.assertFalse(Path(private).exists())
            for operation in (
                lambda: ticket.append([]),
                ticket.finish,
                ticket.publish,
                ticket.abort,
            ):
                with self.assertRaises(ValueError):
                    operation()


class TicketAppendTest(TestCase):
    def test_failed_chunk_is_atomic_and_can_be_replaced(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(8)
            ticket.append([(1, "first")])

            def upstream_failure():
                yield (2, "rolled-back-iteration-row")
                raise RuntimeError("upstream stream failed")

            with self.assertRaises(RuntimeError):
                ticket.append(upstream_failure())

            def bad_record():
                yield (3, "rolled-back-validation-row")
                yield ("not-a-key", "bad")

            with self.assertRaises(ValueError):
                ticket.append(bad_record())

            # The replacement chunk is accepted; failed chunks consumed no
            # permanent order identities.
            ticket.append([(2, "second"), (3, "third")])
            private = ticket.finish()
            self.assertEqual(
                record_pairs(private),
                [(1, "first"), (2, "second"), (3, "third")],
            )
            self.assertEqual(record_orders(private), [1, 2, 3])
            ticket.abort()

    def test_non_iterable_rows_are_value_error(self):
        with TemporaryDirectory() as tmp:
            ticket = Shards(tmp).begin_ingest(1)
            with self.assertRaises(ValueError):
                ticket.append(42)
            ticket.abort()

    def test_row_limit_rejects_whole_offending_chunk(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(2)
            ticket.append([(1, "one")])
            with self.assertRaises(ValueError):
                ticket.append([(2, "two"), (3, "too many")])
            self.assertEqual(ticket._row_count, 1)

            ticket.append([(2, "two")])
            private = ticket.finish()
            self.assertEqual(record_orders(private), [1, 2])
            self.assertEqual(len(record_pairs(private)), 2)
            ticket.abort()

    def test_sqlite_write_error_is_not_masked_as_value_error(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            ticket = store.begin_ingest(3)
            ticket.append([(1, "one")])
            ticket._db.execute(
                "CREATE TRIGGER reject_write BEFORE INSERT ON records "
                "BEGIN SELECT RAISE(ABORT, 'injected write failure'); END"
            )
            ticket._db.commit()
            with self.assertRaises(sqlite3.Error):
                ticket.append([(2, "two")])
            self.assertEqual(ticket._row_count, 1)
            ticket.abort()


class AcceptanceScenarioTest(TestCase):
    def test_blocked_b_then_ordered_publish_compaction_and_expiration(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)

            # A normal sealed batch, its watermark, and a fixed old export.
            seed = store.seal([(12, "seed"), (7, "seed-cold")])
            seed_watermark = store.watermark
            old_export = store.export(10, 14)

            # Acceptance order is A then B, even though B finishes first.
            a = store.begin_ingest(3)
            b = store.begin_ingest(3)
            a.append([(8, "A-cold")])
            b.append([
                (12, "dup"),
                (12, "dup"),
                (15, "B-cold"),
            ])
            b_private = b.finish()
            self.assertEqual(
                record_pairs(b_private),
                [(12, "dup"), (12, "dup"), (15, "B-cold")],
            )
            self.assertEqual(record_orders(b_private), [6, 7, 8])

            before = (
                store.read(-100, 100),
                store.watermark,
                set(Path(tmp).iterdir()),
            )
            with self.assertRaises(IngestOrderError):
                b.publish()
            with self.assertRaises(IngestOrderError):
                store.seal(NoConsume())
            after_block = (
                store.read(-100, 100),
                store.watermark,
                set(Path(tmp).iterdir()),
            )
            self.assertEqual(before, after_block)
            self.assertEqual(
                list(Path(tmp).glob("part-*.sqlite")), [seed]
            )

            # One legal row arrives before the bad key; the whole chunk fails.
            def failed_a_chunk():
                yield (12, "A-ghost")
                yield ("bad-key", "bad")

            with self.assertRaises(ValueError):
                a.append(failed_a_chunk())
            a.append([(12, "A-one"), (12, "A-two")])
            a_private = a.finish()
            self.assertEqual(
                record_pairs(a_private),
                [(8, "A-cold"), (12, "A-one"), (12, "A-two")],
            )
            self.assertEqual(record_orders(a_private), [3, 4, 5])

            a_bytes = a_private.read_bytes()
            b_bytes = b_private.read_bytes()
            with mock.patch.object(shards.sqlite3, "connect") as connect:
                public_a = a.publish()
                watermark_a = store.watermark
                public_b = b.publish()
                watermark_b = store.watermark
            connect.assert_not_called()

            self.assertEqual(seed_watermark, 2)
            self.assertEqual(watermark_a, 5)
            self.assertEqual(watermark_b, 8)
            self.assertLess(seed_watermark, watermark_a)
            self.assertLess(watermark_a, watermark_b)
            self.assertEqual(public_a.read_bytes(), a_bytes)
            self.assertEqual(public_b.read_bytes(), b_bytes)

            # The pre-ticket export remains on the original snapshot.
            self.assertEqual(drain(old_export), ((12, "seed"),))
            old_export.close()

            target_rows = (
                (12, "seed"),
                (12, "A-one"),
                (12, "A-two"),
                (12, "dup"),
                (12, "dup"),
            )
            self.assertEqual(store.read(10, 14).rows, target_rows)
            self.assertEqual(
                store.read(-100, 100).rows,
                (
                    (12, "seed"),
                    (7, "seed-cold"),
                    (8, "A-cold"),
                    (12, "A-one"),
                    (12, "A-two"),
                    (12, "dup"),
                    (12, "dup"),
                    (15, "B-cold"),
                ),
            )

            # A new fixed view consumes the old normal row first.  Compact A
            # and B target rows into one hot bag while both keep cold tails.
            view = store.export(10, 14)
            self.assertEqual(view.next_page(1), ((12, "seed"),))
            done = store.compact(
                10, 14, [public_a.name, public_b.name],
                min_retired=2, move_limit=6,
            )
            self.assertEqual(done.rows_written, 6)
            self.assertEqual(
                record_pairs(Path(tmp) / done.hot),
                [
                    (12, "A-one"),
                    (12, "A-two"),
                    (12, "dup"),
                    (12, "dup"),
                ],
            )
            self.assertEqual(
                record_pairs(Path(tmp) / done.cold),
                [(8, "A-cold"), (15, "B-cold")],
            )

            result = store.expire_through(
                watermark_a, keep_files=1, save_rows=0
            )
            self.assertEqual(result.held, (done.hot,))
            self.assertEqual(store.watermark, watermark_b)

            # Actual reads and pages, not physical row counts, verify state.
            self.assertEqual(
                store.read(10, 14),
                Scan(((12, "dup"), (12, "dup")), (done.hot,)),
            )
            self.assertEqual(
                store.read(15, 16),
                Scan(((15, "B-cold"),), (done.cold,)),
            )
            for expected in (
                ((12, "A-one"),),
                ((12, "A-two"),),
                ((12, "dup"),),
                ((12, "dup"),),
                (),
            ):
                self.assertEqual(view.next_page(1), expected)
            view.close()


class AbortAndFaultRetryTest(TestCase):
    def test_abort_changes_only_a_queue_state_and_failed_link_is_retryable(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.begin_ingest(3)
            b = store.begin_ingest(3)
            a.append([(8, "A-partial")])
            b.append([(12, "dup"), (12, "dup"), (15, "B-cold")])
            b_private = b.finish()
            b_bytes = b_private.read_bytes()

            with self.assertRaises(IngestOrderError):
                b.publish()

            a_private = Path(a._path)
            self.assertTrue(a_private.exists())
            a.abort()
            self.assertFalse(a_private.exists())
            self.assertEqual(store._tickets, [b])
            self.assertEqual(b._state, "ready")
            self.assertEqual(b_private.read_bytes(), b_bytes)

            before_read = store.read(-100, 100)
            with mock.patch.object(
                shards.os, "link", side_effect=OSError("injected link failure")
            ):
                with self.assertRaises(OSError):
                    b.publish()

            self.assertTrue(b_private.exists())
            self.assertEqual(b_private.read_bytes(), b_bytes)
            self.assertEqual(store.watermark, 0)
            self.assertEqual(store.read(-100, 100), before_read)
            self.assertEqual(list(Path(tmp).glob("part-*.sqlite")), [])
            self.assertEqual(store._tickets, [b])

            public_b = b.publish()
            watermark_b = store.watermark
            # A's reserved max_rows interval remains a legal order hole.
            self.assertEqual(record_orders(public_b), [4, 5, 6])
            self.assertEqual(watermark_b, 6)
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "dup"), (12, "dup")),
            )
            self.assertEqual(
                store.read(15, 16).rows, ((15, "B-cold"),)
            )

            after = store.seal([(12, "after-b")])
            self.assertGreater(store.watermark, watermark_b)
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "dup"), (12, "dup"), (12, "after-b")),
            )
            self.assertTrue(after.exists())
