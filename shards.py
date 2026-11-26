"""Write sealed SQLite shards, then prune them using trusted key ranges."""
from contextlib import closing
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


_MAX = (1 << 63) - 1


def _key(value):
    if type(value) is not int or not -(1 << 63) <= value <= _MAX:
        raise ValueError("key must be a signed 64-bit integer")
    return value


@dataclass(frozen=True)
class _Shard:
    path: Path
    minimum: int
    maximum: int


@dataclass(frozen=True)
class Scan:
    rows: tuple
    opened: tuple


class Shards:
    """One owner of immutable shards in a trusted local directory."""

    def __init__(self, directory):
        self._directory = Path(directory).resolve()
        self._manifest = []

    def seal(self, rows):
        """Consume (key, text) rows once, and publish their exact key range."""
        target = self._directory / f"part-{len(self._manifest):04d}.sqlite"
        with TemporaryDirectory(dir=self._directory, prefix=".part-") as tmp:
            staged = Path(tmp) / "part.sqlite"
            with closing(sqlite3.connect(staged)) as db, db:
                db.execute("CREATE TABLE records (key INTEGER NOT NULL, value TEXT NOT NULL)")
                for key, value in rows:
                    if type(value) is not str:
                        raise ValueError("record value must be text")
                    db.execute("INSERT INTO records VALUES (?, ?)", (_key(key), value))
                low, high = db.execute("SELECT min(key), max(key) FROM records").fetchone()
                db.execute("CREATE INDEX records_key ON records(key)")
            if low is None:
                return None
            os.link(staged, target)
        self._manifest.append(_Shard(target, low, high))
        return target

    def read(self, start, stop):
        """Read exact half-open key range in publication order, then insertion order."""
        _key(start)
        if type(stop) is not int or stop != _MAX + 1:
            _key(stop)
        if start > stop:
            raise ValueError("range is reversed")
        if start == stop:
            return Scan((), ())
        rows, opened = [], []
        for shard in self._manifest:
            if shard.maximum < start or shard.minimum >= stop:
                continue
            with closing(sqlite3.connect(shard.path.as_uri() + "?mode=ro", uri=True)) as db:
                if stop == _MAX + 1:
                    part = db.execute(
                        "SELECT key, value FROM records WHERE key >= ? ORDER BY rowid", (start,),
                    )
                else:
                    part = db.execute(
                        "SELECT key, value FROM records WHERE key >= ? AND key < ? ORDER BY rowid",
                        (start, stop),
                    )
                rows.extend(part)
            opened.append(shard.path.name)
        return Scan(tuple(rows), tuple(opened))
