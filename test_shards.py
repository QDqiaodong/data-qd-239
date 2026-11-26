import sqlite3
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest import TestCase

from demo import run
from shards import Scan, Shards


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
