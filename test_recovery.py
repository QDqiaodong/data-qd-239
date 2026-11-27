"""Tests for explicitly armed single-file recovery windows."""
import hashlib
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import shards
from shards import (
    RecoveryCapacityError,
    RecoveryDataError,
    Shards,
)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return path.stat().st_size, digest.hexdigest()


def drain(view, page_size=1024):
    rows = []
    while True:
        page = view.next_page(page_size)
        if not page:
            return tuple(rows)
        rows.extend(page)


def make_scenario(main_dir):
    """A retained A cold tail, a hot bag, and a disjoint differently sized B."""
    store = Shards(main_dir)
    a = store.seal([
        (12, "A-hot-1"),
        (12, "A-hot-2"),
        (20, "A-cold"),
    ])
    c = store.seal([(13, "C-hot")])
    compaction = store.compact(
        10, 14, [a.name, c.name], min_retired=1, move_limit=10
    )
    b = store.seal([(1000 + i, "B-" + ("x" * 48)) for i in range(80)])
    return store, a, c, b, compaction


class RecoveryAcceptanceTest(TestCase):
    def test_takeover_fault_retry_failback_and_window_guards(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir, \
                TemporaryDirectory() as backup_dir:
            main = Path(main_dir)
            recovery = Path(recovery_dir)
            store, a, c, b, compaction = make_scenario(main)
            self.assertEqual(compaction.retired, (c.name,))

            a_identity = sha256_file(a)
            b_identity = sha256_file(b)
            self.assertNotEqual(a_identity[0], b_identity[0])
            original_a_inode = a.stat().st_ino

            store.arm_recovery(
                [a.name, b.name], recovery,
                reserve_bytes=a_identity[0] + b_identity[0],
            )
            self.assertEqual(
                sorted(p.name for p in recovery.iterdir()),
                sorted([a.name, b.name]),
            )
            service_a = recovery / a.name
            self.assertEqual(sha256_file(service_a), a_identity)
            self.assertNotEqual(service_a.stat().st_ino, original_a_inode)

            # Open and consume one page before the later seal and A fault.
            view = store.export(10, 21)
            self.assertEqual(view.next_page(1), ((12, "A-hot-1"),))
            new_shard = store.seal([(15, "new-batch")])
            outside = store.seal([(300, "outside-window")])

            saved_a = Path(backup_dir) / a.name
            shutil.copy2(a, saved_a)
            a.unlink()

            with self.assertRaises(sqlite3.OperationalError):
                store.read(10, 21)

            returned = store.takeover(a.name, scratch_bytes=0)
            self.assertIsInstance(returned, Path)
            self.assertTrue(returned.is_absolute())
            self.assertEqual(returned, service_a.resolve())
            self.assertEqual(returned.name, a.name)
            self.assertFalse(a.exists())
            self.assertEqual(sha256_file(returned), a_identity)
            self.assertNotEqual(returned.stat().st_ino, original_a_inode)

            expected_current = (
                (12, "A-hot-1"),
                (12, "A-hot-2"),
                (20, "A-cold"),
                (13, "C-hot"),
                (15, "new-batch"),
            )
            current = store.read(10, 21)
            self.assertEqual(current.rows, expected_current)
            self.assertNotIn(b.name, current.opened)
            # Migrated A hot rows are served once by the hot bag, not resurrected
            # a second time from the exact physical A copy.
            self.assertEqual(
                [row for row in current.rows if row[1].startswith("A-hot")],
                [(12, "A-hot-1"), (12, "A-hot-2")],
            )

            cold = store.read(20, 21)
            self.assertEqual(cold.rows, ((20, "A-cold"),))
            self.assertEqual(cold.opened, (a.name,))
            self.assertEqual(store.read(1000, 1001).opened, (b.name,))
            self.assertEqual(
                store.read(300, 301).rows, ((300, "outside-window"),)
            )
            continued = store.seal([(301, "while-taken-over")])
            self.assertEqual(
                store.read(301, 302).rows, ((301, "while-taken-over"),)
            )
            self.assertTrue(continued.exists())
            self.assertTrue(outside.exists())

            # The old view resumes at its second delivered-order position.
            self.assertEqual(view.next_page(1), ((12, "A-hot-2"),))

            # Same length, openable, but wrong bytes must not pass failback.
            wrong_original = main / a.name
            shutil.copyfile(service_a, wrong_original)
            db = sqlite3.connect(wrong_original)
            try:
                db.execute(
                    "UPDATE records SET value = 'A-COLD' "
                    "WHERE value = 'A-cold'"
                )
                db.commit()
            finally:
                db.close()
            self.assertEqual(wrong_original.stat().st_size, a_identity[0])
            with sqlite3.connect(wrong_original) as check_db:
                self.assertEqual(
                    check_db.execute(
                        "SELECT value FROM records WHERE key = 20"
                    ).fetchone(),
                    ("A-COLD",),
                )

            with self.assertRaises(RecoveryDataError):
                store.failback()
            self.assertEqual(store._recovery.target, a.name)
            self.assertEqual(store.read(20, 21).rows, ((20, "A-cold"),))

            # Losing the active recovery file must not fall back to main.
            moved_service = recovery / "service-away"
            service_a.rename(moved_service)
            with self.assertRaises(sqlite3.OperationalError):
                store.read(20, 21)
            with self.assertRaises(sqlite3.OperationalError):
                view.next_page(1)

            # Restoring the verified file retries the undelivered A row; the
            # failed page did not skip its delivery position.
            moved_service.rename(service_a)
            self.assertEqual(view.next_page(1), ((20, "A-cold"),))
            self.assertEqual(view.next_page(1), ((13, "C-hot"),))
            self.assertEqual(view.next_page(1), ())

            # A new view sees the post-arm seal, while the old view did not.
            self.assertEqual(drain(store.export(10, 21)), expected_current)

            # Exact bytes restore the original route.
            shutil.copy2(saved_a, wrong_original)
            self.assertEqual(sha256_file(wrong_original), a_identity)
            store.failback()
            self.assertIsNone(store._recovery.target)
            self.assertEqual(store.read(20, 21).opened, (a.name,))

            # A legal group-member compaction is blocked without side effects.
            blocked_args = (15, 21, [a.name, new_shard.name])
            before_manifest = tuple(s.name for s in store._manifest)
            with self.assertRaises(ValueError):
                store.compact(
                    *blocked_args, min_retired=2, move_limit=10
                )
            self.assertEqual(
                tuple(s.name for s in store._manifest), before_manifest
            )

            store.disarm_recovery()
            self.assertEqual(list(recovery.iterdir()), [])

            done = store.compact(
                *blocked_args, min_retired=2, move_limit=10
            )
            self.assertEqual(set(done.retired), {a.name, new_shard.name})
            self.assertEqual(
                store.read(15, 21).rows,
                ((20, "A-cold"), (15, "new-batch")),
            )


class RecoveryBudgetAndRetryTest(TestCase):
    def test_zero_scratch_direct_copy_serves_either_different_member(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir, \
                TemporaryDirectory() as backup_dir:
            recovery = Path(recovery_dir)
            store, a, _c, b, _compaction = make_scenario(main_dir)
            a_size, a_digest = sha256_file(a)
            b_size, b_digest = sha256_file(b)
            total = a_size + b_size

            with self.assertRaises(RecoveryCapacityError):
                store.arm_recovery(
                    [a.name, b.name], recovery, reserve_bytes=total - 1
                )
            self.assertEqual(list(recovery.iterdir()), [])
            self.assertIsNone(store._recovery)

            store.arm_recovery([a.name, b.name], recovery, reserve_bytes=total)
            data_bytes = sum(
                p.stat().st_size for p in recovery.iterdir() if p.is_file()
            )
            self.assertEqual(data_bytes, total)

            for bad_scratch in (True, False, -1):
                with self.assertRaises(ValueError):
                    store.takeover(a.name, scratch_bytes=bad_scratch)
            self.assertIsNone(store._recovery.target)

            saved_a = Path(backup_dir) / a.name
            shutil.copy2(a, saved_a)
            a.unlink()
            service_a = store.takeover(a.name, scratch_bytes=0)
            self.assertEqual(service_a, (recovery / a.name).resolve())
            self.assertEqual(sha256_file(service_a), (a_size, a_digest))
            self.assertEqual(
                store.read(20, 21).rows, ((20, "A-cold"),)
            )

            shutil.copy2(saved_a, a)
            store.failback()

            saved_b = Path(backup_dir) / b.name
            shutil.copy2(b, saved_b)
            b.unlink()
            service_b = store.takeover(b.name, scratch_bytes=0)
            self.assertEqual(service_b, (recovery / b.name).resolve())
            self.assertEqual(sha256_file(service_b), (b_size, b_digest))
            self.assertNotEqual(service_a, service_b)
            self.assertNotEqual(service_a.stat().st_size,
                                service_b.stat().st_size)
            self.assertEqual(
                store.read(1000, 1002).rows,
                ((1000, "B-" + ("x" * 48)),
                 (1001, "B-" + ("x" * 48))),
            )

            shutil.copy2(saved_b, b)
            store.failback()
            store.disarm_recovery()
            self.assertEqual(list(recovery.iterdir()), [])

    def test_injected_arm_failure_cleans_and_retry_can_take_over(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir:
            recovery = Path(recovery_dir)
            store = Shards(main_dir)
            a = store.seal([(1, "a")])
            b = store.seal([(2, "bb" * 100)])
            total = a.stat().st_size + b.stat().st_size
            before = store.read(0, 10)

            with mock.patch.object(
                shards.os, "replace", side_effect=OSError("injected I/O fault")
            ):
                with self.assertRaises(RecoveryDataError):
                    store.arm_recovery(
                        [a.name, b.name], recovery, reserve_bytes=total
                    )

            self.assertIsNone(store._recovery)
            self.assertEqual(list(recovery.iterdir()), [])
            self.assertEqual(store.read(0, 10), before)
            self.assertFalse((recovery / a.name).exists())
            self.assertFalse((recovery / b.name).exists())

            store.arm_recovery([a.name, b.name], recovery, reserve_bytes=total)
            a.unlink()
            service = store.takeover(a.name, scratch_bytes=0)
            self.assertEqual(service.name, a.name)
            self.assertEqual(store.read(1, 2).rows, ((1, "a"),))

    def test_failed_takeover_verification_leaves_route_and_is_retryable(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir:
            recovery = Path(recovery_dir)
            store = Shards(main_dir)
            a = store.seal([(1, "a")])
            b = store.seal([(2, "bb")])
            total = a.stat().st_size + b.stat().st_size
            store.arm_recovery([a.name, b.name], recovery, reserve_bytes=total)
            service = recovery / a.name

            corrupted = bytearray(service.read_bytes())
            corrupted[len(corrupted) // 2] ^= 0x01
            service.write_bytes(bytes(corrupted))

            before_manifest = tuple(s.path for s in store._manifest)
            with self.assertRaises(RecoveryDataError):
                store.takeover(a.name, scratch_bytes=0)
            self.assertIsNone(store._recovery.target)
            self.assertEqual(tuple(s.path for s in store._manifest), before_manifest)
            self.assertEqual(
                sorted(p.name for p in recovery.iterdir()), [a.name, b.name]
            )

            shutil.copyfile(a, service)
            returned = store.takeover(a.name, scratch_bytes=0)
            self.assertEqual(returned, service.resolve())
            self.assertEqual(store.read(1, 2).rows, ((1, "a"),))


class RecoveryValidationAndGuardsTest(TestCase):
    def test_arm_validation_and_single_window_state(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir, \
                TemporaryDirectory() as other_dir:
            main = Path(main_dir)
            recovery = Path(recovery_dir)
            store = Shards(main)
            a = store.seal([(1, "a")])
            b = store.seal([(2, "b")])
            active_names = [a.name, b.name]

            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, recovery, reserve_bytes=True
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, recovery, reserve_bytes=-1
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    [a.name], recovery, reserve_bytes=10**9
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    [f"x-{i}" for i in range(9)], recovery,
                    reserve_bytes=10**9,
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    [a.name, a.name], recovery, reserve_bytes=10**9
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    [a.name, "missing.sqlite"], recovery,
                    reserve_bytes=10**9,
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    [a.name, "../" + b.name], recovery,
                    reserve_bytes=10**9,
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, main / "does-not-exist",
                    reserve_bytes=10**9,
                )
            nonempty = Path(other_dir)
            (nonempty / "occupied").write_text("x", encoding="utf-8")
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, nonempty, reserve_bytes=10**9
                )
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, main, reserve_bytes=10**9
                )
            nested = main / ".recovery-nested"
            nested.mkdir()
            with self.assertRaises(ValueError):
                store.arm_recovery(
                    active_names, nested, reserve_bytes=10**9
                )

            store.arm_recovery(active_names, recovery, reserve_bytes=10**9)
            with self.assertRaises(ValueError):
                store.arm_recovery(active_names, recovery, reserve_bytes=10**9)

            with self.assertRaises(ValueError):
                store.takeover("missing.sqlite", scratch_bytes=0)
            service = store.takeover(a.name, scratch_bytes=0)
            self.assertEqual(service.name, a.name)
            with self.assertRaises(ValueError):
                store.takeover(b.name, scratch_bytes=0)
            with self.assertRaises(ValueError):
                store.disarm_recovery()
            # Original is still present and exact in this validation test.
            store.failback()
            store.disarm_recovery()
            self.assertEqual(list(recovery.iterdir()), [])
            with self.assertRaises(ValueError):
                store.disarm_recovery()
            with self.assertRaises(ValueError):
                store.failback()

    def test_compaction_and_advancing_expiration_are_blocked(self):
        with TemporaryDirectory() as main_dir, \
                TemporaryDirectory() as recovery_dir:
            store = Shards(main_dir)
            a = store.seal([(1, "a"), (100, "a-cold")])
            b = store.seal([(2, "b")])
            outside1 = store.seal([(3, "c")])
            outside2 = store.seal([(4, "d")])
            watermark = store.watermark
            store.arm_recovery(
                [a.name, b.name], recovery_dir, reserve_bytes=10**9
            )

            before = tuple(s.name for s in store._manifest)
            with self.assertRaises(ValueError):
                store.compact(
                    0, 10, [a.name, b.name], min_retired=2, move_limit=100
                )
            self.assertEqual(tuple(s.name for s in store._manifest), before)

            with self.assertRaises(ValueError):
                store.expire_through(
                    watermark, keep_files=0, save_rows=10**9
                )
            self.assertEqual(store._boundary, 0)
            # Existing idempotent no-op behavior remains available.
            self.assertEqual(
                store.expire_through(0, keep_files=0, save_rows=0),
                shards.ExpireResult((), (), 0),
            )

            # Seals, outside-file compaction, and ordinary queries continue.
            extra = store.seal([(5, "new")])
            self.assertTrue(Path(extra).exists())
            done = store.compact(
                0, 10, [outside1.name, outside2.name],
                min_retired=2, move_limit=100,
            )
            self.assertEqual(
                set(done.retired), {outside1.name, outside2.name}
            )
            self.assertEqual(
                store.read(3, 6).rows,
                ((3, "c"), (4, "d"), (5, "new")),
            )

            store.disarm_recovery()
            done_group = store.compact(
                0, 10, [a.name, b.name], min_retired=2, move_limit=100
            )
            self.assertEqual(set(done_group.retired), {a.name, b.name})
