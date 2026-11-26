"""Write sealed SQLite shards, then compact them using trusted key ranges."""
from contextlib import closing
from dataclasses import dataclass
import heapq
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


_MAX = (1 << 63) - 1
_MIN = -(1 << 63)
_MAX_STOP = _MAX + 1
_MAX_MOVE = 1_000_000
_CHUNK = 2048


def _key(value):
    if type(value) is not int or not _MIN <= value <= _MAX:
        raise ValueError("key must be a signed 64-bit integer")
    return value


def _stop(value):
    if type(value) is not int:
        raise ValueError("stop must be a signed 64-bit integer or max + 1")
    if value == _MAX_STOP:
        return value
    _key(value)
    return value


def _count(value, low, high, label):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label} must be an integer in {low}..{high}")
    return value


def _source_names(sources):
    if isinstance(sources, (str, bytes)):
        raise ValueError("sources must be a collection of file names")
    try:
        names = tuple(sources)
    except TypeError:
        raise ValueError("sources must be a collection of file names") from None
    if not 2 <= len(names) <= 64:
        raise ValueError("sources must contain between 2 and 64 file names")
    for name in names:
        if (type(name) is not str or not name or "\x00" in name
                or name != os.path.basename(name) or name in (".", "..")):
            raise ValueError("source must be a plain file name in this directory")
    if len(set(names)) != len(names):
        raise ValueError("sources must not repeat")
    return names


def _merge(intervals):
    """Merge inclusive integer intervals into disjoint sorted spans."""
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged = [ordered[0]]
    for low, high in ordered[1:]:
        last_low, last_high = merged[-1]
        if low <= last_high + 1:
            if high > last_high:
                merged[-1] = (last_low, high)
        else:
            merged.append((low, high))
    return merged


def _subtract(intervals, low, high):
    """Remove the inclusive span [low, high] from a live-interval list.

    This is how a compacted-away band stays retired: later compactions start
    from the stored live spans, so rows already migrated out of an original
    file can never be read back from it.
    """
    result = []
    for start, stop in intervals:
        if stop < low or start > high:
            result.append((start, stop))
            continue
        if start < low:
            result.append((start, low - 1))
        if stop > high:
            result.append((high + 1, stop))
    return _merge(result)


def _clip(intervals, start, stop):
    """Clip live intervals to the half-open query range [start, stop)."""
    if start >= stop:
        return []
    high = min(stop - 1, _MAX)
    clipped = []
    for low, top in intervals:
        low = max(low, start)
        top = min(top, high)
        if low <= top:
            clipped.append((low, top))
    return clipped


def _below_above(intervals, start, stop):
    """Split cold intervals into parts under start and parts at/above stop."""
    below, above = [], []
    for low, high in intervals:
        if high < start:
            below.append((low, high))
        elif low >= stop:
            above.append((low, high))
        else:  # defensive: a cold span must not straddle the compacted band
            if low < start:
                below.append((low, min(high, start - 1)))
            if high >= stop:
                above.append((max(low, stop), high))
    return below, above


def _where(intervals):
    """Build an OR-of-BETWEEN predicate for inclusive key spans."""
    conditions, parameters = [], []
    for low, high in intervals:
        conditions.append("(key BETWEEN ? AND ?)")
        parameters.extend((low, high))
    return conditions, parameters


def _create_records(db):
    db.execute("CREATE TABLE records (key INTEGER NOT NULL, value TEXT NOT NULL)")


_INSERT = "INSERT INTO records(rowid, key, value) VALUES (?, ?, ?)"


def _count_live(db, intervals):
    conditions, parameters = _where(intervals)
    if not conditions:
        return 0
    sql = "SELECT COUNT(*) FROM records WHERE " + " OR ".join(conditions)
    return db.execute(sql, parameters).fetchone()[0]


def _copy_live(dst, source, intervals):
    """Stream a source's live rows into a staged bag, preserving row order.

    Returns the number of rows copied plus the exact low/high key seen in each
    span group, so later reads can prune tightly without touching this file.
    """
    conditions, parameters = _where(intervals)
    if not conditions:
        return 0, None, None
    sql = (
        "SELECT rowid, key, value FROM records WHERE "
        + " OR ".join(conditions)
        + " ORDER BY rowid"
    )
    copied = 0
    low = high = None
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src:
        cursor = src.execute(sql, parameters)
        while True:
            chunk = cursor.fetchmany(_CHUNK)
            if not chunk:
                break
            dst.executemany(_INSERT, chunk)
            copied += len(chunk)
            for _, key, _value in chunk:
                low = key if low is None or key < low else low
                high = key if high is None or key > high else high
    return copied, low, high


def _span_of(parts):
    spans = []
    for low, high in parts:
        if low is not None:
            spans.append((low, high))
    return _merge(spans)


@dataclass(frozen=True)
class _Shard:
    path: Path
    # Disjoint inclusive key spans that this physical file still provides.
    # They may be conservative, but bands already migrated away are always
    # subtracted, so stale rows can never be read back.
    live: tuple

    @property
    def name(self):
        return self.path.name


@dataclass(frozen=True)
class Scan:
    rows: tuple
    opened: tuple


class CompactionBudgetError(Exception):
    """No allocation satisfies both the retirement and move budgets."""


@dataclass(frozen=True)
class Compaction:
    hot: str
    cold: object
    retired: tuple
    rows_written: int


class Shards:
    """One owner of immutable shards in a trusted local directory."""

    def __init__(self, directory):
        self._directory = Path(directory).resolve()
        self._manifest = []
        self._names = set()
        self._generation = 0
        # Global logical order of every published record: publication batch
        # order, then insertion order inside a batch.  Compaction copies this
        # row identity, so any regrouping keeps the original read order.
        self._next_order = 1

    # -- publishing ---------------------------------------------------------
    def _fresh_name(self, kind):
        while True:
            name = f"{kind}-{self._generation:04d}.sqlite"
            self._generation += 1
            if name not in self._names and not (self._directory / name).exists():
                return name

    def _staging(self, kind):
        holder = TemporaryDirectory(dir=self._directory, prefix=f".{kind}-")
        return holder, Path(holder.name) / f"{kind}.sqlite"

    @staticmethod
    def _publish(staged, target):
        """Expose a fully written staging file under its final name."""
        os.link(staged, target)

    def seal(self, rows):
        """Consume (key, text) rows once, and publish their exact key range."""
        with TemporaryDirectory(dir=self._directory, prefix=".part-") as tmp:
            staged = Path(tmp) / "part.sqlite"
            with closing(sqlite3.connect(staged)) as db, db:
                _create_records(db)
                for key, value in rows:
                    if type(value) is not str:
                        raise ValueError("record value must be text")
                    _key(key)
                    order = self._next_order
                    self._next_order += 1
                    db.execute(_INSERT, (order, key, value))
                low, high = db.execute("SELECT min(key), max(key) FROM records").fetchone()
                db.execute("CREATE INDEX records_key ON records(key)")
            if low is None:
                return None
            name = self._fresh_name("part")
            target = self._directory / name
            self._publish(staged, target)
        self._names.add(name)
        self._manifest.append(_Shard(target, ((low, high),)))
        return target

    # -- reads --------------------------------------------------------------
    def read(self, start, stop):
        """Read exact half-open key range in publication order, then insertion order."""
        _key(start)
        _stop(stop)
        if start > stop:
            raise ValueError("range is reversed")
        if start == stop:
            return Scan((), ())

        opened, chunks = [], []
        for shard in self._manifest:
            selected = _clip(shard.live, start, stop)
            if not selected:
                continue
            with closing(
                sqlite3.connect(shard.path.as_uri() + "?mode=ro", uri=True)
            ) as db:
                conditions, parameters = _where(selected)
                sql = (
                    "SELECT rowid, key, value FROM records WHERE "
                    + " OR ".join(conditions)
                    + " ORDER BY rowid"
                )
                chunks.append(db.execute(sql, parameters).fetchall())
            opened.append(shard.name)

        if not chunks:
            return Scan((), ())
        # Row ids encode the global logical order, so merging by them restores
        # publication order even across several bags and untouched files.
        ordered = heapq.merge(*chunks, key=lambda row: row[0])
        return Scan(tuple((key, value) for _, key, value in ordered), tuple(opened))

    # -- compaction ---------------------------------------------------------
    def compact(self, start, stop, sources, *, min_retired, move_limit):
        """Consolidate the live in-band rows of ``sources`` into a hot bag."""
        _key(start)
        _stop(stop)
        if start >= stop:
            raise ValueError("range must be non-empty and increasing")
        names = _source_names(sources)
        min_retired = _count(min_retired, 0, len(names), "min_retired")
        move_limit = _count(move_limit, 0, _MAX_MOVE, "move_limit")

        active = {}
        for shard in self._manifest:
            active[shard.name] = shard
        missing = [name for name in names if name not in active]
        if missing:
            raise ValueError(f"source is not an active shard: {missing[0]!r}")
        selected = [active[name] for name in names]

        band_high = min(stop - 1, _MAX)

        # Inspect every selected source up front.  After parameter validation a
        # missing or corrupt active source must fail loudly rather than look
        # empty or under budget.  Only live spans are inspected, so rows that
        # were already migrated out of an original file are never resurrected.
        plan = []
        hot_total = 0
        for shard in selected:
            with closing(
                sqlite3.connect(shard.path.as_uri() + "?mode=ro", uri=True)
            ) as db:
                hot_spans = _clip(shard.live, start, stop)
                hot_count = _count_live(db, hot_spans)
                # Surviving live spans, with every previously migrated band
                # still subtracted, so stale rows stay unreadable.
                cold_spans = _subtract(shard.live, start, band_high)
                cold_count = _count_live(db, cold_spans)
            if not hot_count:
                raise ValueError(
                    f"source {shard.name!r} has no live in-band record"
                )
            hot_total += hot_count
            plan.append((shard, hot_spans, cold_spans, cold_count))

        # A source whose live rows are all in-band has nothing left to keep,
        # so it retires for free.  Retiring any other source requires moving
        # its whole cold tail; taking the smallest tails first is the
        # minimum-write way to reach the retirement floor, so if no greedy
        # choice fits, no allocation fits at all.
        forced = {index for index, item in enumerate(plan) if not item[3]}
        movable = sorted(
            (item[3], index) for index, item in enumerate(plan) if item[3]
        )
        need = max(0, min_retired - len(forced))
        moved = {index for _, index in movable[:need]}
        retired = forced | moved
        cold_total = sum(plan[index][3] for index in moved)
        rows_written = hot_total + cold_total
        if len(retired) < min_retired or rows_written > move_limit:
            raise CompactionBudgetError(
                f"compaction would retire {len(retired)} source(s) and write "
                f"{rows_written} row(s); min_retired={min_retired}, "
                f"move_limit={move_limit}"
            )

        hot_name = self._fresh_name("hot")
        cold_name = self._fresh_name("cold") if moved else None

        hot_below_above = []  # exact spans contributed by the hot bag
        cold_below = []
        cold_above = []
        holders = []
        written = 0
        try:
            # Build the hot bag; all of every selected source's live in-band
            # rows land here exactly once, keeping their global row identity.
            holder, staged_hot = self._staging("hot")
            holders.append(holder)
            with closing(sqlite3.connect(staged_hot)) as dst, dst:
                _create_records(dst)
                for shard, hot_spans, _cold_spans, _cold in plan:
                    copied, low, high = _copy_live(dst, shard.path, hot_spans)
                    written += copied
                    hot_below_above.append((low, high))
                dst.execute("CREATE INDEX records_key ON records(key)")
            hot_live = _span_of(hot_below_above)

            staged_cold = None
            if moved:
                # Retiring a source needs its whole cold tail in one shared bag.
                # Cold spans are already on one side of the band, so grouping
                # them per side keeps the bag's read envelopes out of the hot
                # zone.
                holder, staged_cold = self._staging("cold")
                holders.append(holder)
                with closing(sqlite3.connect(staged_cold)) as dst, dst:
                    _create_records(dst)
                    for index in sorted(moved):
                        _shard, _hot, cold_spans, _cold = plan[index]
                        below, above = _below_above(cold_spans, start, stop)
                        for group, spans_out in ((below, cold_below), (above, cold_above)):
                            copied, low, high = _copy_live(dst, _shard.path, group)
                            written += copied
                            spans_out.append((low, high))
                    dst.execute("CREATE INDEX records_key ON records(key)")
                cold_live = _span_of(cold_below) + _span_of(cold_above)
                cold_live = tuple(_merge(list(cold_live)))
            else:
                cold_live = ()

            if written != rows_written:
                raise RuntimeError("selected sources changed during compaction")

            # Compute the next route before publishing anything, then expose
            # both bags or neither.
            retained_live = {}
            for index, (shard, _hot_spans, _cold_spans, _cold) in enumerate(plan):
                if index not in retired:
                    retained_live[shard.name] = tuple(
                        _subtract(shard.live, start, band_high)
                    )
            rebuilt = []
            for shard in self._manifest:
                if shard.name not in set(names):
                    rebuilt.append(shard)
                elif shard.name in retained_live and retained_live[shard.name]:
                    rebuilt.append(_Shard(shard.path, retained_live[shard.name]))
            rebuilt.append(_Shard(self._directory / hot_name, hot_live))
            if cold_name is not None:
                rebuilt.append(_Shard(self._directory / cold_name, cold_live))

            targets = []
            try:
                hot_target = self._directory / hot_name
                self._publish(staged_hot, hot_target)
                targets.append(hot_target)
                if cold_name is not None:
                    cold_target = self._directory / cold_name
                    self._publish(staged_cold, cold_target)
                    targets.append(cold_target)
            except BaseException:
                for target in targets:
                    try:
                        target.unlink()
                    except FileNotFoundError:
                        pass
                raise
        finally:
            for holder in holders:
                holder.cleanup()

        self._manifest = rebuilt
        self._names.add(hot_name)
        if cold_name is not None:
            self._names.add(cold_name)
        retired_names = tuple(
            shard.name for index, shard in enumerate(selected) if index in retired
        )
        return Compaction(hot_name, cold_name, retired_names, written)
