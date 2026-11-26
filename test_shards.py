import os
import sqlite3
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest import TestCase, mock

import shards
from demo import run
from shards import Compaction, CompactionBudgetError, Scan, Shards


def directory_listing(directory):
    return sorted(path.name for path in Path(directory).iterdir())


def bag_rows(directory, name):
    with sqlite3.connect(Path(directory) / name) as db:
        columns = [row[1] for row in db.execute("PRAGMA table_info(records)")]
        assert columns == ["key", "value"]
        return [(key, value) for key, value in
                db.execute("SELECT key, value FROM records ORDER BY rowid")]


def seal_three(store):
    a = store.seal(iter([(12, "a1"), (8, "a-cold"), (12, "a2")]))
    b = store.seal(iter([(7, "b-cold1"), (12, "b"), (15, "b-cold2")]))
    c = store.seal(iter([(6, "c-cold1"), (13, "c"), (17, "c-cold2")]))
    return a, b, c


class ShardTest(TestCase):
    def test_exact_result_reads_only_overlapping_partition(self):
        self.assertEqual(run(), Scan(((12, "match"),), ("part-0001.sqlite",)))

    def test_nonintersecting_file_not_opened_and_intersecting_errors_bubble(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            cold = store.seal([(1, "cold")])
            store.seal([(10, "yes"), (1, "no"), (10, "also")])
            cold.unlink()  # fault injection: an eligible open of this file would fail.
            self.assertEqual(store.read(10, 11).rows, ((10, "yes"), (10, "also")))
            with self.assertRaises(sqlite3.OperationalError):
                store.read(1, 2)

    def test_failed_or_empty_seal_does_not_add_a_shard(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            self.assertIsNone(store.seal([]))
            with self.assertRaises(ValueError):
                store.seal([(1, "written only to staging"), (True, "invalid")])
            self.assertEqual(list(Path(tmp).iterdir()), [])
            self.assertEqual(store.seal([(2, "ok")]).name, "part-0000.sqlite")
            self.assertEqual(store.read(2, 2), Scan((), ()))
            with self.assertRaises(ValueError):
                store.read(3, 2)

    def test_maximum_key_is_queryable(self):
        high = (1 << 63) - 1
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            store.seal([(high - 1, "before"), (high, "last")])
            self.assertEqual(store.read(high, high + 1).rows, ((high, "last"),))


class CompactTest(TestCase):
    def test_tight_budget_retires_forced_source_and_moves_its_cold_tail(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            snapshot = (directory_listing(tmp), store.read(10, 14))

            with self.assertRaises(CompactionBudgetError):
                store.compact(10, 14, [a.name, b.name, c.name],
                              min_retired=1, move_limit=4)
            # Nothing visible changed: route, original files and directory.
            self.assertEqual(directory_listing(tmp), snapshot[0])
            self.assertEqual(store.read(10, 14), snapshot[1])

            done = store.compact(10, 14, [a.name, b.name, c.name],
                                 min_retired=1, move_limit=5)
            self.assertEqual(done.retired, (a.name,))
            self.assertIsNotNone(done.cold)
            self.assertEqual(done.rows_written, 5)
            self.assertEqual(
                bag_rows(tmp, done.hot),
                [(12, "a1"), (12, "a2"), (12, "b"), (13, "c")],
            )
            self.assertEqual(bag_rows(tmp, done.cold), [(8, "a-cold")])

            self.assertEqual(store.read(10, 14).opened, (done.hot,))
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "a1"), (12, "a2"), (12, "b"), (13, "c")),
            )
            self.assertEqual(
                store.read(6, 8).opened, (b.name, c.name),
            )

            # A retired file can disappear immediately; the route must not
            # depend on it any more.
            (Path(tmp) / a.name).unlink()
            self.assertEqual(store.read(10, 14).opened, (done.hot,))

    def test_roomy_budget_accepts_any_valid_allocation(self):
        tails = {
            "a": ({"a-cold"}, {8}),
            "b": ({"b-cold1", "b-cold2"}, {7, 15}),
            "c": ({"c-cold1", "c-cold2"}, {6, 17}),
        }
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            by_name = {"a": a.name, "b": b.name, "c": c.name}
            original = store.read(-20, 20)
            done = store.compact(10, 14, [a.name, b.name, c.name],
                                 min_retired=1, move_limit=8)

            self.assertGreaterEqual(len(done.retired), 1)
            self.assertLessEqual(done.rows_written, 8)
            self.assertNotIn(done.cold, (None, done.hot))

            hot = bag_rows(tmp, done.hot)
            self.assertEqual(
                [(key, value) for key, value in hot if 10 <= key < 14],
                [(12, "a1"), (12, "a2"), (12, "b"), (13, "c")],
            )
            cold = bag_rows(tmp, done.cold)
            # Every selected source's cold tail is either wholly in the cold
            # bag or wholly left behind; partial tails are forbidden.
            for label, (values, keys) in tails.items():
                placed = {value for _, value in cold if value in values}
                self.assertIn(placed, (set(), values), label)
                if by_name[label] in done.retired:
                    self.assertEqual(placed, values, label)

            # Actual written rows match the two bags exactly.
            self.assertEqual(done.rows_written, len(hot) + len(cold))

            # Full range is unchanged and order is preserved.
            self.assertEqual(store.read(-20, 20).rows, original.rows)

            # A pure hot query must not open the same call's cold bag.
            self.assertNotIn(done.cold, store.read(10, 14).opened)

            # The cold query opens whichever file now holds keys 6 and 7.
            expected = []
            for label, keys in (("b", {7}), ("c", {6})):
                values, _ = tails[label]
                in_cold = any(value in values for _, value in cold)
                expected.append(done.cold if in_cold else by_name[label])
            self.assertEqual(set(store.read(6, 8).opened), set(expected))
            self.assertEqual(
                store.read(6, 8).rows, ((7, "b-cold1"), (6, "c-cold1")),
            )

    def test_retired_source_is_removed_but_unselected_files_are_untouched(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            before = (Path(tmp) / c.name).read_bytes()
            done = store.compact(10, 14, [a.name, b.name],
                                 min_retired=1, move_limit=100)
            self.assertEqual(set(done.retired), {a.name})
            # b still owns cold rows, so it stays in the route.
            self.assertIn(b.name, store.read(7, 8).opened)
            # c was never selected: not opened, written, or retired.
            self.assertEqual((Path(tmp) / c.name).read_bytes(), before)
            self.assertNotIn(c.name, done.retired)
            self.assertEqual(store.read(17, 18).opened, (c.name,))

    def test_hot_bag_failure_is_not_masked_by_old_sources(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            done = store.compact(10, 14, [a.name, b.name, c.name],
                                 min_retired=1, move_limit=5)
            hot_path = Path(tmp) / done.hot
            saved = hot_path.read_bytes()
            hot_path.unlink()
            # Cold tails living elsewhere are still served correctly...
            self.assertEqual(
                store.read(6, 8).rows, ((7, "b-cold1"), (6, "c-cold1")),
            )
            # ...but the hot read must not fall back to any original copy.
            with self.assertRaises(sqlite3.OperationalError):
                store.read(10, 14)
            hot_path.write_bytes(saved)

    def test_moving_source_around_compaction(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            b_path = Path(tmp) / b.name
            saved = b_path.read_bytes()

            # Before compaction, a hot read depends on B: removing it fails.
            b_path.unlink()
            with self.assertRaises(sqlite3.OperationalError):
                store.read(10, 14)
            b_path.write_bytes(saved)

            done = store.compact(10, 14, [a.name, b.name, c.name],
                                 min_retired=1, move_limit=5)
            self.assertEqual(done.retired, (a.name,))

            # A retired file can go right away.
            (Path(tmp) / a.name).unlink()
            self.assertEqual(store.read(10, 14).opened, (done.hot,))
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "a1"), (12, "a2"), (12, "b"), (13, "c")),
            )

            # B keeps its cold tail, so removing it breaks only that tail.
            b_path.unlink()
            self.assertEqual(store.read(10, 14).opened, (done.hot,))
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "a1"), (12, "a2"), (12, "b"), (13, "c")),
            )
            with self.assertRaises(sqlite3.OperationalError):
                store.read(15, 16)

    def test_second_round_compaction_over_stale_original(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b, c = seal_three(store)
            original = store.read(-20, 20).rows
            first = store.compact(10, 14, [a.name, b.name, c.name],
                                  min_retired=1, move_limit=5)
            second = store.compact(-20, 20, [b.name, first.hot],
                                   min_retired=2, move_limit=6)
            self.assertEqual(set(second.retired), {b.name, first.hot})
            self.assertIsNone(second.cold)
            self.assertEqual(second.rows_written, 6)
            # B's key-12 row was already migrated to the first hot bag, so it
            # is not re-read from B: only B's two surviving cold rows (7, 15)
            # plus the hot bag's four rows are written.
            (Path(tmp) / b.name).unlink()
            (Path(tmp) / first.hot).unlink()
            self.assertEqual(store.read(-20, 20).rows, original)

            store.seal(iter([(11, "new")]))
            self.assertEqual(
                store.read(10, 14).rows,
                ((12, "a1"), (12, "a2"), (12, "b"), (13, "c"), (11, "new")),
            )

    def test_injected_publish_failure_leaves_route_and_directory_clean(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a, b = store.seal(iter([(12, "a"), (8, "a-cold")])),\
                store.seal(iter([(13, "b")]))
            snapshot = (store.read(-20, 20), directory_listing(tmp))
            real_link = os.link
            calls = []

            def flaky_link(source, target):
                calls.append(target)
                if len(calls) == 2:
                    raise OSError("injected failure after first bag linked")
                return real_link(source, target)

            with mock.patch.object(shards.os, "link", flaky_link):
                with self.assertRaises(OSError):
                    store.compact(10, 14, [a.name, b.name],
                                  min_retired=2, move_limit=100)
            self.assertEqual(store.read(-20, 20), snapshot[0])
            self.assertEqual(directory_listing(tmp), snapshot[1])

            # Retrying after removing the fault succeeds.
            done = store.compact(10, 14, [a.name, b.name],
                                 min_retired=2, move_limit=100)
            self.assertEqual(set(done.retired), {a.name, b.name})
            self.assertEqual(store.read(10, 14).rows, ((12, "a"), (13, "b")))
            self.assertNotIn(done.hot, (a.name, b.name))

    def test_parameter_validation(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal(iter([(12, "a"), (8, "cold")]))
            b = store.seal(iter([(12, "b")]))
            c = store.seal(iter([(1, "out of band")]))
            names = [a.name, b.name]
            for bad_range in ((14, 14), (14, 10)):
                with self.assertRaises(ValueError):
                    store.compact(bad_range[0], bad_range[1], names,
                                  min_retired=1, move_limit=10)
            for bad_sources in ([a.name], names + [names[0]], ["nope", b.name],
                                [a.name, "../x"]):
                with self.assertRaises(ValueError):
                    store.compact(10, 14, bad_sources,
                                  min_retired=1, move_limit=10)
            with self.assertRaises(ValueError):
                store.compact(10, 14, names, min_retired=True, move_limit=10)
            with self.assertRaises(ValueError):
                store.compact(10, 14, names, min_retired=0, move_limit=True)
            with self.assertRaises(ValueError):
                store.compact(10, 14, names, min_retired=0, move_limit=-1)
            with self.assertRaises(ValueError):
                store.compact(10, 14, names, min_retired=3, move_limit=10)
            # A source with no live in-band record is rejected, not skipped.
            with self.assertRaises(ValueError):
                store.compact(10, 14, [a.name, c.name],
                              min_retired=1, move_limit=10)

    def test_missing_active_source_raises_database_error(self):
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal(iter([(12, "a"), (8, "cold")]))
            b = store.seal(iter([(13, "b")]))
            (Path(tmp) / b.name).unlink()
            with self.assertRaises(sqlite3.OperationalError):
                store.compact(10, 14, [a.name, b.name],
                              min_retired=1, move_limit=100)

    def test_max_key_boundary_compacts(self):
        high = (1 << 63) - 1
        with TemporaryDirectory() as tmp:
            store = Shards(tmp)
            a = store.seal(iter([(high, "a")]))
            b = store.seal(iter([(high - 1, "b"), (high, "c")]))
            done = store.compact(high - 1, high + 1, [a.name, b.name],
                                 min_retired=2, move_limit=10)
            self.assertEqual(store.read(high - 1, high + 1).rows,
                             ((high, "a"), (high - 1, "b"), (high, "c")))
            self.assertEqual(set(done.retired), {a.name, b.name})
