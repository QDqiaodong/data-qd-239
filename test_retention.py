"""Tests for fixed export views, watermarks and rolling retention."""
import os
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import shards
from shards import ExpireResult, ReplayCapacityError, Shards


def listing(directory):
    return sorted(p.name for p in Path(directory).iterdir())


def drain(export, page_size=1024):
    rows = []
    while True:
        page = export.next_page(page_size)
        if not page:
            return tuple(rows)
        rows.extend(page)


def build_abc(store):
    """The canonical A/B/C publication layout used by the required scenarios."""
    a = store.seal([(11, "同值"), (90, "区间外"), (11, "同值")])
    wm_a = store.watermark
    b = store.seal([(11, "后批"), (12, "尾")])
    c = store.seal([(11, "新到")])
    return a, b, c, wm_a


class WatermarkTest(TestCase):
    def test_watermark_starts_at_zero_and_only_non_empty_seals_advance(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            self.assertEqual(store.watermark, 0)
            self.assertIsNone(store.seal([]))
            self.assertEqual(store.watermark, 0)
            with self.assertRaises(ValueError):
                store.seal([(1, "ok"), (True, "bad key")])
            self.assertEqual(store.watermark, 0)
            store.seal([(1, "x"), (2, "y")])
            first = store.watermark
            self.assertIsInstance(first, int)
            self.assertGreater(first, 0)
            store.seal([(3, "z")])
            self.assertGreater(store.watermark, first)

    def test_identical_rows_keep_distinct_order_identity(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(11, "同值"), (11, "同值")])
            wm = store.watermark
            view = store.export(10, 12)
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            # Expiring through the batch keeps the second copy reachable.
            store.expire_through(wm, keep_files=0, save_rows=1)
            self.assertEqual(view.next_page(10), ((11, "同值"),))
            self.assertEqual(view.next_page(10), ())


class ExportContractTest(TestCase):
    def test_export_matches_read_range_semantics_and_order(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            for batch in range(5):
                store.seal([(k % 9, f"b{batch}-{k}") for k in range(13)])
            expected = store.read(2, 8).rows
            for page_size in (1, 2, 5, 37, 1024):
                view = store.export(2, 8)
                self.assertEqual(drain(view, page_size), expected)
                view.close()

    def test_creation_does_not_buffer_matching_rows(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(k, f"v{k}") for k in range(100)])
            view = store.export(0, 100)
            # No cursor, connection or buffered row exists before the first page.
            self.assertEqual(view._pending, {})
            self.assertEqual(view._cursors, {})

    def test_snapshot_excludes_rows_sealed_after_creation(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "old")])
            view = store.export(0, 100)
            store.seal([(2, "new")])
            self.assertEqual(drain(view), ((1, "old"),))
            # A later export sees both batches.
            self.assertEqual(
                drain(store.export(0, 100)), ((1, "old"), (2, "new"))
            )

    def test_expired_history_is_not_resurrected_by_new_exports(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(1, "gone")])
            wm = store.watermark
            store.seal([(1, "kept")])
            store.expire_through(wm, keep_files=0, save_rows=0)
            self.assertEqual(drain(store.export(0, 100)), ((1, "kept"),))
            self.assertEqual(store.read(0, 100).rows, ((1, "kept"),))

    def test_page_size_validation_and_closed_view(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "x")])
            view = store.export(0, 10)
            for bad in (0, 1025, -1, True, False, 1.0, "3", None):
                with self.assertRaises(ValueError):
                    view.next_page(bad)
            view.close()
            view.close()  # idempotent
            with self.assertRaises(ValueError):
                view.next_page(1)

    def test_empty_and_reversed_ranges(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(5, "x")])
            self.assertEqual(store.export(5, 5).next_page(10), ())
            with self.assertRaises(ValueError):
                store.export(6, 5)

    def test_each_physical_file_opened_at_most_once_per_page(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            for i in range(5):
                store.seal([(k, f"f{i}-{k}") for k in range(30)])
            view = store.export(0, 30)
            real_connect = shards.sqlite3.connect
            for trial in range(4):
                opened = []

                def tracking_connect(*args, **kwargs):
                    opened.append(Path(args[0].split("?")[0]).name)
                    return real_connect(*args, **kwargs)

                with mock.patch.object(shards.sqlite3, "connect",
                                       tracking_connect):
                    view.next_page(7)
                self.assertEqual(len(opened), len(set(opened)))
                # Cursors persist, so later pages need no fresh connection.
                if trial > 0:
                    self.assertEqual(opened, [])
            view.close()

    def test_pending_buffer_never_exceeds_page_size(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(k % 4, f"v{k}") for k in range(3000)])
            for size in (1, 2, 16, 256):
                view = store.export(0, 4)
                for _ in range(8):
                    view.next_page(size)
                    self.assertTrue(
                        all(len(buf) <= size for buf in view._pending.values())
                    )
                view.close()


class ScenarioOneTest(TestCase):
    def test_capacity_refusal_then_progress_allows_retirement(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            # Required ordering: A, then B, open the view and page once, and
            # only then seal C so the fixed view must never observe it.
            a = store.seal([(11, "同值"), (90, "区间外"), (11, "同值")])
            wm_a = store.watermark
            b = store.seal([(11, "后批"), (12, "尾")])
            view = store.export(10, 13)
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            c = store.seal([(11, "新到")])

            # Both quotas zero while the second 同值 row is still unread.
            with self.assertRaises(ReplayCapacityError):
                store.expire_through(wm_a, keep_files=0, save_rows=0)
            # Online query and directory are untouched after the refusal.
            self.assertEqual(
                store.read(10, 13).rows,
                ((11, "同值"), (11, "同值"), (11, "后批"),
                 (12, "尾"), (11, "新到")),
            )
            self.assertIn(a.name, listing(tmp))

            # Advancing the export past the last A-only row makes retention
            # unnecessary, so zero quotas now retire A.
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            result = store.expire_through(wm_a, keep_files=0, save_rows=0)
            self.assertEqual(result, ExpireResult((a.name,), (), 0))

            # Moving the public file away must not break the in-flight export,
            # which still has to finish B without ever seeing C.
            os.unlink(Path(tmp) / a.name)
            self.assertEqual(view.next_page(1), ((11, "后批"),))
            self.assertEqual(view.next_page(1), ((12, "尾"),))
            self.assertEqual(view.next_page(10), ())

            # Ordinary reads and fresh exports only see online B and C.
            online = ((11, "后批"), (12, "尾"), (11, "新到"))
            self.assertEqual(store.read(10, 13).rows, online)
            self.assertEqual(drain(store.export(10, 13)), online)


class ScenarioTwoTest(TestCase):
    def _seed(self, tmp):
        store = Shards(tmp)
        a, b, c, wm_a = build_abc(store)
        view = store.export(10, 13)
        view.next_page(1)
        return store, a, wm_a, view

    def test_hold_keeps_same_inode_and_releases_after_last_view(self):
        with TemporaryDirectory() as tmp:
            store, a, wm_a, view = self._seed(tmp)
            result = store.expire_through(wm_a, keep_files=1, save_rows=1)
            self.assertEqual(result.held, (a.name,))
            self.assertEqual(result.saved_rows, 0)
            hold = Path(tmp) / ".hold" / f"{a.name}.hold"
            self.assertTrue(hold.exists())
            original = os.stat(Path(tmp) / a.name)
            retained = os.stat(hold)
            # A separate readable path backed by the same file entity, not a
            # whole-file byte copy.
            self.assertEqual((original.st_dev, original.st_ino),
                             (retained.st_dev, retained.st_ino))

            os.unlink(Path(tmp) / a.name)
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            self.assertTrue(hold.exists())
            view.close()
            self.assertFalse(hold.exists())
            self.assertFalse((Path(tmp) / ".hold").exists())

    def test_replay_writes_exactly_one_row_and_frees_original_early(self):
        with TemporaryDirectory() as tmp:
            store, a, wm_a, view = self._seed(tmp)
            result = store.expire_through(wm_a, keep_files=0, save_rows=1)
            self.assertEqual(result.held, ())
            self.assertEqual(result.saved_rows, 1)
            replay_files = list((Path(tmp) / ".replay").iterdir())
            self.assertEqual(len(replay_files), 1)
            db = sqlite3.connect(replay_files[0])
            self.assertEqual(
                db.execute("SELECT rowid, key, value FROM records").fetchall(),
                [(3, 11, "同值")],
            )
            db.close()
            # Row-level retention no longer depends on the original storage.
            os.unlink(Path(tmp) / a.name)
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            self.assertEqual(view.next_page(1), ((11, "后批"),))
            view.close()
            self.assertFalse((Path(tmp) / ".replay").exists())

    def test_tightening_quotas_rejects_without_retiring(self):
        with TemporaryDirectory() as tmp:
            store, a, wm_a, view = self._seed(tmp)
            before = listing(tmp)
            with self.assertRaises(ReplayCapacityError):
                store.expire_through(wm_a, keep_files=0, save_rows=0)
            with self.assertRaises(ReplayCapacityError):
                # One row must be retained but neither quota covers it.
                store.expire_through(wm_a, keep_files=0, save_rows=0)
            self.assertEqual(listing(tmp), before)
            self.assertEqual(store._boundary, 0)

    def test_two_views_share_one_copy_of_a_needed_row(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(11, "同值"), (90, "x"), (11, "同值")])
            wm_a = store.watermark
            store.seal([(11, "后批"), (12, "尾")])
            fast = store.export(10, 13)
            fast.next_page(1)
            slow = store.export(10, 13)

            # Replay mode: the union of needed rows is exactly two distinct
            # order identities, even though both views need order 3.
            result = store.expire_through(wm_a, keep_files=0, save_rows=2)
            self.assertEqual(result.saved_rows, 2)
            replay = next((Path(tmp) / ".replay").iterdir())
            db = sqlite3.connect(replay)
            self.assertEqual(
                db.execute("SELECT rowid FROM records ORDER BY rowid").fetchall(),
                [(1,), (3,)],
            )
            db.close()

            self.assertEqual(
                fast.next_page(100),
                ((11, "同值"), (11, "后批"), (12, "尾")),
            )
            fast.close()
            # The slower export still depends on rows 1 and 3.
            self.assertTrue((Path(tmp) / ".replay").exists())
            self.assertEqual(
                slow.next_page(100),
                ((11, "同值"), (11, "同值"), (11, "后批"), (12, "尾")),
            )
            slow.close()
            self.assertFalse((Path(tmp) / ".replay").exists())

    def test_hold_mode_shared_across_two_views(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(11, "同值"), (90, "x"), (11, "同值")])
            wm_a = store.watermark
            store.seal([(11, "后批"), (12, "尾")])
            fast = store.export(10, 13)
            fast.next_page(1)
            slow = store.export(10, 13)
            result = store.expire_through(wm_a, keep_files=1, save_rows=2)
            self.assertEqual(result.held, (a.name,))
            hold = Path(tmp) / ".hold" / f"{a.name}.hold"
            fast.next_page(100)
            fast.close()
            self.assertTrue(hold.exists())
            self.assertEqual(
                slow.next_page(100),
                ((11, "同值"), (11, "同值"), (11, "后批"), (12, "尾")),
            )
            slow.close()
            self.assertFalse(hold.exists())


class ScenarioThreeTest(TestCase):
    def test_mixed_bag_expiration_then_recompaction_and_fault(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(11, "同值"), (90, "区间外"), (11, "同值")])
            wm_a = store.watermark
            b = store.seal([(11, "后批"), (12, "尾")])

            # Compact the [11,12) band of A and B into one shared hot bag;
            # both files keep their cold tails.
            first = store.compact(11, 12, [a.name, b.name],
                                  min_retired=0, move_limit=100)
            view = store.export(10, 13)
            self.assertEqual(view.next_page(1), ((11, "同值"),))
            c = store.seal([(11, "新到")])

            result = store.expire_through(wm_a, keep_files=1, save_rows=2)
            # The mixed hot bag stays online but is privately held.
            self.assertIn(first.hot, result.held)
            self.assertEqual(
                store.read(10, 13).rows,
                ((11, "后批"), (12, "尾"), (11, "新到")),
            )

            # Recompact the mixed bag together with C, retiring both using an
            # exact two-row move budget.
            second = store.compact(11, 12, [first.hot, c.name],
                                   min_retired=2, move_limit=2)
            self.assertEqual(set(second.retired), {first.hot, c.name})
            for name in second.retired:
                os.unlink(Path(tmp) / name)

            # Online reads never resurrect A.
            self.assertEqual(
                store.read(10, 13).rows,
                ((11, "后批"), (12, "尾"), (11, "新到")),
            )
            # The old export still delivers A's unread copy and the rest of B.
            self.assertEqual(view.next_page(1), ((11, "同值"),))

            # Remove the active hot bag the next page needs: the failure must
            # not skip the page or advance the position.
            new_hot = Path(tmp) / second.hot
            saved = new_hot.read_bytes()
            position = view._position
            new_hot.unlink()
            with self.assertRaises(sqlite3.OperationalError):
                view.next_page(10)
            self.assertEqual(view._position, position)
            new_hot.write_bytes(saved)
            self.assertEqual(view.next_page(1), ((11, "后批"),))
            self.assertEqual(view.next_page(10), ((12, "尾"),))
            self.assertEqual(view.next_page(10), ())


class ScenarioFourTest(TestCase):
    def test_injected_hold_failure_rolls_back_and_is_retryable(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(11, "同值"), (90, "x"), (11, "同值")])
            wm_a = store.watermark
            store.seal([(11, "后批")])
            view = store.export(10, 13)
            view.next_page(1)
            before_listing = listing(tmp)
            before_read = store.read(10, 13)
            real_link = shards.os.link

            def failing_link(src, dst):
                if ".hold" in str(dst):
                    raise OSError("injected hold failure")
                return real_link(src, dst)

            with mock.patch.object(shards.os, "link", failing_link):
                with self.assertRaises(OSError):
                    store.expire_through(wm_a, keep_files=1, save_rows=1)

            self.assertEqual(store._boundary, 0)
            self.assertEqual(view._position, 1)
            self.assertEqual(listing(tmp), before_listing)
            self.assertEqual(store.read(10, 13), before_read)
            self.assertFalse((Path(tmp) / ".hold").exists())

            result = store.expire_through(wm_a, keep_files=1, save_rows=1)
            self.assertEqual(result.held, (a.name,))
            self.assertEqual(
                view.next_page(100),
                ((11, "同值"), (11, "后批"),
            ))

    def test_injected_replay_failure_rolls_back_and_is_retryable(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(11, "同值"), (90, "x"), (11, "同值")])
            wm_a = store.watermark
            store.seal([(11, "后批")])
            view = store.export(10, 13)
            view.next_page(1)
            before_listing = listing(tmp)
            real_link = shards.os.link

            def failing_link(src, dst):
                if ".replay" in str(dst):
                    raise OSError("injected replay failure")
                return real_link(src, dst)

            with mock.patch.object(shards.os, "link", failing_link):
                with self.assertRaises(OSError):
                    store.expire_through(wm_a, keep_files=0, save_rows=2)
            self.assertEqual(store._boundary, 0)
            # Failed preparation leaves no replay artifact behind.
            self.assertEqual(listing(tmp), before_listing)

            result = store.expire_through(wm_a, keep_files=0, save_rows=2)
            # Order 1 was already delivered before expiration, so only the
            # unread order 3 has to be replayed.
            self.assertEqual(result.saved_rows, 1)
            self.assertEqual(
                view.next_page(100),
                ((11, "同值"), (11, "后批")),
            )


class ExpirationValidationTest(TestCase):
    def test_cutoff_must_be_zero_or_published_watermark(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(1, "x")])
            store.seal([(2, "y")])
            wm = store.watermark
            self.assertEqual(sorted(store._marks), [0, 1, wm])
            # None of these is 0 or a watermark actually reached.
            for bad in (wm + 1, wm + 2, 1 << 40, 1.0, "1", True, None):
                with self.assertRaises(ValueError):
                    store.expire_through(bad, keep_files=0, save_rows=0)
            # A watermark from an earlier successful seal is accepted and
            # retires the shard whose orders are all at or below the boundary.
            result = store.expire_through(1, keep_files=0, save_rows=0)
            self.assertEqual(result.retired, ("part-0000.sqlite",))
            self.assertEqual(result.held, ())
            self.assertEqual(result.saved_rows, 0)
            # Repeating the same boundary is a side-effect-free no-op.
            again = store.expire_through(1, keep_files=0, save_rows=0)
            self.assertEqual(again, ExpireResult((), (), 0))
            # Zero below the current boundary is also a no-op.
            self.assertEqual(
                store.expire_through(0, keep_files=0, save_rows=0),
                ExpireResult((), (), 0),
            )

    def test_quotas_reject_bool_and_negative_even_on_no_op(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            for bad in (True, False, -1, 1.5, "0"):
                with self.assertRaises(ValueError):
                    store.expire_through(0, keep_files=bad, save_rows=0)
                with self.assertRaises(ValueError):
                    store.expire_through(0, keep_files=0, save_rows=bad)

    def test_repeated_boundary_is_a_side_effect_free_no_op(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(1, "x")])
            wm = store.watermark
            first = store.expire_through(wm, keep_files=0, save_rows=0)
            self.assertEqual(first.retired, (a.name,))
            again = store.expire_through(wm, keep_files=99, save_rows=99)
            self.assertEqual(again, ExpireResult((), (), 0))

    def test_zero_quotas_succeed_when_no_open_view_needs_rows(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(1, "a")])
            b = store.seal([(1, "b")])
            wm_b = store.watermark
            result = store.expire_through(wm_b, keep_files=0, save_rows=0)
            self.assertEqual(set(result.retired), {a.name, b.name})
            self.assertEqual(result.held, ())
            self.assertEqual(result.saved_rows, 0)


class InterleavingTest(TestCase):
    def test_compaction_between_expirations_never_loses_export_rows(self):
        # Regression: rows migrated into a replacement hot bag, then expired
        # and held, must remain readable by a fixed view created up front.
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            marks = []
            for i in range(12):
                store.seal([(k % 10, f"b{i:02d}-{k}") for k in range(5)])
                marks.append(store.watermark)
            view = store.export(0, 10)
            delivered = len(view.next_page(2))
            for i, mark in enumerate(marks):
                if i > 0 and i % 4 == 0:
                    active = [shard.name for shard in store._manifest][:2]
                    if len(active) == 2:
                        store.compact(0, 10, active,
                                      min_retired=1, move_limit=1_000_000)
                store.expire_through(mark, keep_files=64, save_rows=1_000_000)
            while True:
                page = view.next_page(1024)
                if not page:
                    break
                delivered += len(page)
            self.assertEqual(delivered, 12 * 5)
            view.close()
            self.assertEqual(store._retention, [])
            self.assertEqual(store._hold_refs, {})


class RetentionLifecycleTest(TestCase):
    def test_unneeded_copies_are_released_while_other_views_stay_open(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(1, "a"), (2, "a2")])
            wm = store.watermark
            store.seal([(3, "b")])
            needs_a = store.export(0, 10)
            unrelated = store.export(100, 200)  # never matches A's keys
            result = store.expire_through(wm, keep_files=1, save_rows=0)
            self.assertEqual(result.held, (a.name,))
            hold = Path(tmp) / ".hold" / f"{a.name}.hold"
            drain(needs_a)
            needs_a.close()
            # The unrelated export being open must not pin A's retention.
            self.assertFalse(hold.exists())
            unrelated.close()

    def test_compaction_never_moves_expired_rows(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal([(1, "old"), (2, "old2")])
            wm = store.watermark
            b = store.seal([(1, "new")])
            c = store.seal([(2, "c")])
            # The view is open before expiration, so the expired rows are held
            # privately for it while they leave the online set.
            view = store.export(0, 100)
            store.expire_through(wm, keep_files=1, save_rows=0)
            done = store.compact(
                0, 100, [b.name, c.name], min_retired=2, move_limit=100
            )
            db = sqlite3.connect(Path(tmp) / done.hot)
            values = [r[0] for r in db.execute(
                "SELECT value FROM records ORDER BY rowid")]
            db.close()
            self.assertNotIn("old", values)
            self.assertNotIn("old2", values)
            # The export still reads the expired rows through the hold plus
            # the online rows.
            self.assertEqual(
                drain(view),
                ((1, "old"), (2, "old2"), (1, "new"), (2, "c")),
            )
            view.close()
