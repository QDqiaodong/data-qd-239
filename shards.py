"""Write sealed SQLite shards, page out fixed views, and age out old batches."""
from collections import deque
from contextlib import closing
from dataclasses import dataclass, replace
import hashlib
import heapq
import os
from pathlib import Path
import shutil
import sqlite3
import stat
from tempfile import TemporaryDirectory
import tempfile
import weakref


_MAX = (1 << 63) - 1
_MIN = -(1 << 63)
_MAX_STOP = _MAX + 1
_MAX_MOVE = 1_000_000
_CHUNK = 2048
_COPY_CHUNK = 1024 * 1024
_MAX_PAGE = 1024
_MAX_RECOVERY_MEMBERS = 8
_MAX_ACTIVE_TICKETS = 8
_MAX_INGEST_ROWS = 100_000
_MAX_ACTIVE_GUARDS = 32
_MAX_MIRROR_PENDING = 1_000_000

_HOLD_DIR = ".hold"
_REPLAY_DIR = ".replay"
_MIRROR_DIR = ".mirror"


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


def _nonneg_int(value, label):
    # bool is a subclass of int; publication boundaries and quotas reject it.
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} must be a non-negative integer")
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


def _where(intervals, floor=0):
    """Build a predicate for inclusive key spans, all rows above ``floor``.

    Key spans are OR-ed into one group; the order floor ANDs the whole group,
    so a file whose live rows live in several disjoint spans is filtered
    correctly.  Returns (sql fragment, parameters).
    """
    if not intervals:
        return "", []
    key_conditions = ["(key BETWEEN ? AND ?)" for _low, _high in intervals]
    parameters = [value for low, high in intervals for value in (low, high)]
    fragment = "(" + " OR ".join(key_conditions) + ")"
    if floor:
        fragment += " AND (rowid > ?)"
        parameters.append(floor)
    return fragment, parameters


def _view_predicate(spans, band_lo, band_hi, view):
    """Predicate selecting one view's unread rows inside an expiration band."""
    fragment, params = _where(spans)
    if not fragment:
        return "", []
    return (
        fragment + " AND (rowid > ?) AND (rowid <= ?)"
        " AND (rowid > ?) AND (rowid <= ?)",
        params + [band_lo, band_hi, view._position, view._snapshot],
    )


def _create_records(db):
    db.execute("CREATE TABLE records (key INTEGER NOT NULL, value TEXT NOT NULL)")


_INSERT = "INSERT INTO records(rowid, key, value) VALUES (?, ?, ?)"


def _count_live(db, intervals, floor=0):
    fragment, parameters = _where(intervals, floor)
    if not fragment:
        return 0
    sql = "SELECT COUNT(*) FROM records WHERE " + fragment
    return db.execute(sql, parameters).fetchone()[0]


def _copy_live(dst, source, intervals, floor=0):
    """Stream a source's live rows into a staged bag, preserving row order.

    Returns the number of rows copied, the exact low/high key seen, and the
    minimum/maximum publication order (rowid) carried over, so later reads can
    prune tightly without touching this file.
    """
    fragment, parameters = _where(intervals, floor)
    if not fragment:
        return 0, None, None, None, None
    sql = (
        "SELECT rowid, key, value FROM records WHERE "
        + fragment
        + " ORDER BY rowid"
    )
    copied = 0
    low = high = None
    order_lo = order_hi = None
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src:
        cursor = src.execute(sql, parameters)
        while True:
            chunk = cursor.fetchmany(_CHUNK)
            if not chunk:
                break
            dst.executemany(_INSERT, chunk)
            copied += len(chunk)
            for order, key, _value in chunk:
                low = key if low is None or key < low else low
                high = key if high is None or key > high else high
                order_lo = order if order_lo is None or order < order_lo else order_lo
                order_hi = order if order_hi is None or order > order_hi else order_hi
    return copied, low, high, order_lo, order_hi


def _span_of(parts):
    spans = []
    for low, high in parts:
        if low is not None:
            spans.append((low, high))
    return _merge(spans)


def _connect_ro(path):
    return sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)


@dataclass(frozen=True)
class _Shard:
    path: Path
    # Disjoint inclusive key spans that this physical file still provides.
    # They may be conservative, but bands already migrated away are always
    # subtracted, so stale rows can never be read back.
    live: tuple
    # Publication orders <= floor are logically expired for this file.
    floor: int
    # Physical min/max publication order contained in the file.
    lo: int
    hi: int

    @property
    def name(self):
        return self.path.name


@dataclass(frozen=True)
class Scan:
    rows: tuple
    opened: tuple


class CompactionBudgetError(Exception):
    """No allocation satisfies both the retirement and move budgets."""


class IngestOrderError(Exception):
    """An earlier accepted ingest ticket has not been published or aborted."""


class ReplayCapacityError(Exception):
    """The retention quotas cannot cover rows an open export still needs."""


class MirrorBackpressure(Exception):
    """A mirror's unacknowledged change budget would be exceeded.

    The operation that raises this makes no partial change: the publication
    watermark, expiration boundary, online route and the mirror queue all stay
    exactly as they were.
    """


class RecoveryCapacityError(Exception):
    """The recovery byte budget cannot hold the required material."""


class RecoveryDataError(Exception):
    """Recovery input is unreadable, inconsistent, or could not be prepared."""


class StaleRange(Exception):
    """A guarded range computation can no longer be activated.

    The online row set intersecting the guarded range changed after the
    guarded read succeeded, so the caller's derived result is stale.
    """


class GuardWriteConflict(Exception):
    """Reserved conflict signal for a write that yields to a guarded range.

    This implementation is writer-wins, so it never raises this type; it is
    exported so downstream code (and tests) can distinguish the conflict
    contract.  If a different policy makes a write yield, that write call
    must raise this type with no online change.
    """


class _RangeGuard:
    """A lightweight exact-key-range protection token.

    It deliberately stores only the half-open range and a validity bit: no
    connection is kept open, no row values are retained and no shard is
    copied.  Validation during ``commit`` is therefore a pure in-memory
    check.
    """

    def __init__(self, store, start, stop):
        self._store = store
        self._start = start
        self._stop = stop
        # A zero-width range can never intersect a real key change.
        self._active = start < stop
        self._valid = True
        self._ended = False

    def _contains(self, key):
        return (
            self._active
            and self._valid
            and self._start <= key < self._stop
        )

    def _invalidate(self):
        self._valid = False

    def _end(self):
        if self._ended:
            return
        self._ended = True
        self._store._remove_guard(self)

    def commit(self, activate):
        """Atomically validate the input and, if fresh, invoke ``activate``."""
        if self._ended:
            raise ValueError("range guard has already ended")
        if not callable(activate):
            raise ValueError("activate must be a callable")
        # Every valid commit attempt is terminal: success, staleness and a
        # callback failure all end this guard.  Validation is purely in
        # memory (no SQLite open, no data-file read), and happens in the same
        # synchronous step as the callback invocation.
        self._end()
        if not self._valid:
            raise StaleRange(
                "the online rows in the guarded range changed"
            )
        return activate()

    def close(self):
        """Abandon this guard.  Idempotent; later commits raise ValueError."""
        self._end()


@dataclass(frozen=True)
class _MirrorChange:
    """One queued mirror change.

    Only identities, routing and progress live in memory: an ``add`` never
    carries its text value.  ``file_id`` identifies the immutable physical file
    the row was published in; ``value`` is streamed back from that file (or a
    mirror-private replay of it) only while a page is being assembled.
    """

    seq: int
    op: str
    row_id: int
    key: int
    file_id: object


class _MirrorSource:
    """Routing entry for one immutable file an unacknowledged add was born in.

    ``path`` is the current online route (or ``None`` once the file retired).
    When the public file goes away while adds from it are still unacknowledged,
    those rows are copied into the mirror-private replay database and
    ``replayed`` is set, so peek never loses a queued add and maintenance is
    free to remove the retired original immediately.
    """

    def __init__(self, file_id, path):
        self.file_id = file_id
        self.path = Path(path)
        self.replayed = False
        # Sequence numbers of still-queued adds born in this file.
        self.pending = set()


class Mirror:
    """A subscription to online adds/removes inside one fixed key range."""

    def __init__(self, store, start, stop, max_pending):
        self._store = store
        self._start = start
        self._stop = stop
        self._max_pending = max_pending
        self._closed = False
        # Append-only change queue.  Values are never retained here: adds hold
        # only the row identity and the immutable file they were born in.
        self._changes = deque()
        self._by_seq = {}
        self._next_seq = 1
        # Everything at or below this sequence has been acknowledged.
        self._acked = 0
        # Greatest sequence ever handed back by a fully successful peek.
        # ack() cannot advance past what the downstream has actually received.
        self._peeked = 0
        self._sources = {}
        self._next_file_id = 1
        self._dir = store._directory / _MIRROR_DIR
        self._replay_path = self._dir / "replay.sqlite"
        self._replay_db = None

    # -- range and capacity -------------------------------------------------
    def _contains(self, key):
        return self._start <= key < self._stop

    def pending_count(self):
        """Number of changes not yet acknowledged (peeked or not)."""
        return len(self._changes)

    def _check_capacity(self, incoming):
        if incoming and len(self._changes) + incoming > self._max_pending:
            raise MirrorBackpressure(
                f"mirror would hold {len(self._changes) + incoming} "
                f"unacknowledged change(s), but max_pending="
                f"{self._max_pending}"
            )

    # -- queueing, driven by the store's commit points ---------------------
    def _source_for(self, path):
        for source in self._sources.values():
            if source.path == Path(path):
                return source
        file_id = self._next_file_id
        self._next_file_id += 1
        source = _MirrorSource(file_id, path)
        self._sources[file_id] = source
        return source

    def _enqueue_adds(self, rows, path):
        """Queue in-range adds for one committed publication, in row order."""
        if self._closed or not rows:
            return
        source = self._source_for(path)
        for row_id, key in rows:
            change = _MirrorChange(
                self._next_seq, "add", row_id, key, source.file_id
            )
            self._next_seq += 1
            self._changes.append(change)
            self._by_seq[change.seq] = change
            source.pending.add(change.seq)

    def _enqueue_removes(self, rows):
        """Queue removes for rows an advancing expiration takes offline."""
        if self._closed or not rows:
            return
        for row_id, key in rows:
            change = _MirrorChange(
                self._next_seq, "remove", row_id, key, None
            )
            self._next_seq += 1
            self._changes.append(change)
            self._by_seq[change.seq] = change

    # -- mirror-private replay of retiring files ---------------------------
    def _ensure_replay_db(self):
        if self._replay_db is not None:
            return self._replay_db
        self._dir.mkdir(exist_ok=True)
        db = sqlite3.connect(self._replay_path)
        _create_records(db)
        db.execute("CREATE INDEX replay_key ON records(key)")
        db.commit()
        self._replay_db = db
        return db

    def _preserve_source(self, source):
        """Copy still-queued adds of one file into the private replay database.

        Reads happen before the public route changes, so a failure leaves the
        online operation free to abort with no half change.  This is the only
        point a mirror causes payload bytes to be copied; files still serving
        unacknowledged adds through their online path are never copied.
        """
        if source.replayed or not source.pending:
            return
        orders = sorted(
            self._by_seq[seq].row_id
            for seq in source.pending
            if self._by_seq[seq].op == "add"
        )
        if not orders:
            return
        db = self._ensure_replay_db()
        placeholders = ",".join("?" for _ in orders)
        sql = (
            "SELECT rowid, key, value FROM records WHERE rowid IN ("
            + placeholders
            + ") ORDER BY rowid"
        )
        with closing(_connect_ro(source.path)) as src:
            rows = src.execute(sql, orders).fetchall()
        db.executemany(_INSERT, rows)
        db.commit()
        source.replayed = True

    def _retire_path(self, path):
        """Mark every source backing this online path as replay-only."""
        target = Path(path)
        for source in self._sources.values():
            if source.path == target:
                self._preserve_source(source)
                source.path = None

    def _route_changed(self, name, new_path):
        """A recovery takeover/failback moved one file's physical path."""
        target = Path(name).name if not isinstance(name, Path) else name.name
        for source in self._sources.values():
            if source.path is not None and source.path.name == target:
                source.path = Path(new_path)

    # -- paging -------------------------------------------------------------
    def peek(self, limit):
        """Return up to ``limit`` unacknowledged changes without confirming."""
        if self._closed:
            raise ValueError("mirror has been closed")
        if type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
            raise ValueError(f"limit must be an integer in 1..{_MAX_PAGE}")
        if not self._changes:
            return ()

        chosen = []
        for change in self._changes:
            chosen.append(change)
            if len(chosen) == limit:
                break

        # Group adds by physical source so every file is opened at most once
        # per page and no unread segment is buffered: at most one page's rows
        # are fetched per source.  A read failure on any needed payload raises
        # before the page is returned, so a half page can never be confirmed.
        groups = {}
        order = []
        for change in chosen:
            if change.op != "add":
                continue
            source = self._sources[change.file_id]
            if source.file_id not in groups:
                groups[source.file_id] = []
                order.append(source.file_id)
            groups[source.file_id].append(change)

        values = {}
        for file_id in order:
            source = self._sources[file_id]
            wanted = groups[file_id]
            orders = [change.row_id for change in wanted]
            placeholders = ",".join("?" for _ in orders)
            sql = (
                "SELECT rowid, value FROM records WHERE rowid IN ("
                + placeholders
                + ") ORDER BY rowid"
            )
            if source.path is not None:
                with closing(_connect_ro(source.path)) as db:
                    rows = db.execute(sql, orders).fetchall()
            else:
                with closing(_connect_ro(self._replay_path)) as db:
                    rows = db.execute(sql, orders).fetchall()
            if len(rows) != len(orders):
                raise sqlite3.DatabaseError(
                    "mirror payload is missing queued row(s)"
                )
            for row_id, value in rows:
                values[(file_id, row_id)] = value

        page = []
        for change in chosen:
            if change.op == "add":
                value = values[(change.file_id, change.row_id)]
            else:
                value = None
            page.append(
                (change.seq, change.op, change.row_id, change.key, value)
            )
        self._peeked = max(self._peeked, page[-1][0])
        return tuple(page)

    def ack(self, seq):
        """Acknowledge every change through ``seq`` (inclusive)."""
        if self._closed:
            raise ValueError("mirror has been closed")
        if type(seq) is not int:
            raise ValueError("ack sequence must be an integer")
        if seq < self._acked:
            raise ValueError("cannot acknowledge behind the current position")
        if seq > self._peeked:
            raise ValueError(
                "cannot acknowledge a sequence that has not been delivered"
            )
        if seq == self._acked:
            # Retrying the current position is a side-effect-free no-op.
            return
        while self._changes and self._changes[0].seq <= seq:
            change = self._changes.popleft()
            self._by_seq.pop(change.seq, None)
            if change.op == "add":
                source = self._sources[change.file_id]
                source.pending.discard(change.seq)
                if source.replayed:
                    # Release every payload whose add is now confirmed, even if
                    # this source still has other unacked rows.  An immutable
                    # online file serving other adds is never rewritten; only
                    # the mirror-private replay medium is trimmed.
                    self._trim_replay(source)
                if not source.pending:
                    self._sources.pop(source.file_id, None)
        self._acked = seq

    def _trim_replay(self, source):
        if self._replay_db is None:
            return
        # Every replay row backs a still-queued add of some source, so keep
        # exactly the union of orders the remaining sources still need.
        orders = [
            self._by_seq[change_seq].row_id
            for other in self._sources.values()
            if other is not source
            for change_seq in other.pending
        ]
        # Include rows the trimmed source itself still owes: the trim must
        # release only confirmed identities, never its surviving unacked adds.
        orders.extend(
            self._by_seq[change_seq].row_id
            for change_seq in source.pending
        )
        if orders:
            placeholders = ",".join("?" for _ in orders)
            self._replay_db.execute(
                "DELETE FROM records WHERE rowid NOT IN (" + placeholders + ")",
                orders,
            )
        else:
            self._replay_db.execute("DELETE FROM records")
        self._replay_db.commit()
        # Count through a separate read connection so the result reflects the
        # committed file rather than this writer connection's snapshot.
        with closing(_connect_ro(self._replay_path)) as check:
            remaining = check.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        if remaining == 0:
            self._replay_db.close()
            self._replay_db = None
            self._unlink_replay()

    def _unlink_replay(self):
        try:
            self._replay_path.unlink()
        except FileNotFoundError:
            pass
        try:
            self._dir.rmdir()
        except OSError:
            pass

    # -- teardown -----------------------------------------------------------
    def close(self):
        """Abandon the mirror and release everything held only for it."""
        if self._closed:
            return
        self._closed = True
        self._changes.clear()
        self._by_seq.clear()
        self._sources.clear()
        if self._replay_db is not None:
            self._replay_db.close()
            self._replay_db = None
        self._unlink_replay()
        self._store._mirror = None


@dataclass(frozen=True)
class Compaction:
    hot: str
    cold: object
    retired: tuple
    rows_written: int


@dataclass(frozen=True)
class ExpireResult:
    retired: tuple
    held: tuple
    saved_rows: int


@dataclass(frozen=True)
class _RecoveryMember:
    name: str
    original_path: Path
    service_path: Path
    size: int
    digest: str


class _RecoveryWindow:
    """An explicitly armed set of fixed physical shard identities."""

    def __init__(self, directory, reserve_bytes, members):
        self.directory = directory
        self.reserve_bytes = reserve_bytes
        self.members = members
        self.target = None
        # The direct-copy scheme creates no additional takeover file, but keep
        # the accounting fields explicit for the public quota semantics.
        self.scratch_limit = 0
        self.scratch_used = 0
        self.extra_paths = ()

    def member(self, name):
        return self.members[name]


@dataclass(frozen=True)
class _RetentionEntry:
    """A private source for rows that have left the online set.

    Normal reads, compaction and freshly created exports never consult these;
    only fixed views that were open when the rows expired may.  Each entry
    describes exactly one expiration band (``order_lo``, ``order_hi``] inside
    its key envelope, so a held whole file never exposes rows that were not
    online when it was retired.
    """

    entry_id: int
    kind: str
    path: Path
    spans: tuple
    order_lo: int
    order_hi: int
    # export -> greatest order it still needs from this entry
    dependents: dict

    def __eq__(self, other):
        return (
            isinstance(other, _RetentionEntry)
            and self.entry_id == other.entry_id
        )

    def __hash__(self):
        return hash(self.entry_id)


class _Export:
    """Fixed, pageable view of the records online at creation time."""

    def __init__(self, store, start, stop):
        self._store = store
        self._start = start
        self._stop = stop
        self._snapshot = store.watermark
        # Retention entries born after this point are private views of rows
        # that were online when this export was created.
        self._ret_after = store._ret_next_id - 1
        self._position = 0
        self._closed = False
        self._done = False
        self._deps = {}
        # One streaming cursor per physical source, reused across pages.  A
        # source is still opened at most once per page (a new cursor is only
        # created the first time a page needs that source, or after a fault),
        # each page pulls at most the page size of fresh candidates from it,
        # and whole unread segments are never loaded into Python.
        self._conns = {}
        self._cursors = {}
        # All per-source state is keyed by physical inode identity rather than
        # path, because retention hard links expose the same file under a new
        # name once the public shard retires.  Tracking by identity keeps the
        # fetched position and buffered rows across that rename so no row is
        # read twice or lost.
        self._key_of_path = {}
        # Rows already fetched but not yet consumed by the global merge, and
        # the greatest order fetched per physical source.
        self._pending = {}
        self._through = {}
        # Inodes whose cursor already returned an empty batch.
        self._drained = set()
        # Statement skeleton that each cursor was opened with.
        self._sql = {}
        store._exports.add(self)

    def _identity(self, path):
        stat = os.stat(Path(path))
        return (stat.st_dev, stat.st_ino)

    def _get_cursor(self, path, sql, params, low_order, high_order, band_layout):
        target = Path(path)
        key = self._identity(target)
        self._key_of_path[target] = key
        # The low bounds move with the view's position and must not invalidate
        # the cursor by themselves: identity is the statement text plus the
        # overall envelope.
        skeleton = (sql, high_order)
        if self._sql.get(key) != skeleton:
            # The route envelope for this inode changed (e.g. its public shard
            # retired and it is now reached through a retention hard link).
            # Fetch progress (_through, pending) is inode-wide and survives;
            # only the old statement handle is replaced.
            self._replace_cursor(key)
        cursor = self._cursors.get(key)
        if cursor is not None:
            return cursor
        # On reopen every band's exclusive low bound is raised to the last
        # fetched order, so already delivered and buffered rows are never read
        # twice even when one file carries several expiration bands.
        resume = max(low_order, self._through.get(key, low_order))
        reopen_params = list(params)
        for low_index in band_layout:
            reopen_params[low_index] = resume
        db = _connect_ro(target)
        try:
            cursor = db.execute(sql, reopen_params)
        except BaseException:
            db.close()
            raise
        self._conns[key] = db
        self._cursors[key] = cursor
        self._sql[key] = skeleton
        self._through.setdefault(key, resume)
        self._pending.setdefault(key, [])
        self._drained.discard(key)
        return cursor

    def _replace_cursor(self, key):
        self._cursors.pop(key, None)
        self._sql.pop(key, None)
        db = self._conns.pop(key, None)
        if db is not None:
            db.close()

    def _drop_source(self, path, keep_pending=True):
        target = Path(path)
        key = self._key_of_path.pop(target, None)
        if key is None:
            return
        self._cursors.pop(key, None)
        self._sql.pop(key, None)
        db = self._conns.pop(key, None)
        if db is not None:
            db.close()
        if not keep_pending:
            self._pending.pop(key, None)
            self._through.pop(key, None)
        # With keep_pending, _through survives so the replacement cursor
        # resumes strictly past every row already fetched into the buffer.
        self._drained.discard(key)

    def _prune_sources(self, active_paths):
        active_keys = set()
        for path in active_paths:
            key = self._key_of_path.get(path)
            if key is not None:
                active_keys.add(key)
        # Reconcile every inode this view has touched, not only open cursors:
        # an inode can lose its cursor earlier while still holding buffered
        # rows that compaction has since moved into a replacement bag.
        tracked = set(self._cursors) | set(self._pending) | set(self._through)
        for key in [k for k in tracked if k not in active_keys]:
            # The inode left the active route.  Still-online rows were migrated
            # into a replacement bag the manifest now routes, and expired rows
            # are served through retention, so the dead inode's local state
            # must be dropped rather than shadow the surviving copy.
            self._cursors.pop(key, None)
            self._sql.pop(key, None)
            db = self._conns.pop(key, None)
            if db is not None:
                db.close()
            self._pending.pop(key, None)
            self._through.pop(key, None)
            self._drained.discard(key)

    def _close_all(self):
        for db in self._conns.values():
            db.close()
        self._conns.clear()
        self._cursors.clear()
        self._pending.clear()
        self._through.clear()
        self._drained.clear()
        self._sql.clear()
        self._key_of_path.clear()

    def _reset_sources_to_position(self):
        """Close all physical cursors without rewinding delivered position.

        A route switch or an uncommitted failed page must not retain a cursor
        or fetched watermark for an old/damaged inode.  The next statement is
        opened with ``rowid > _position``, so delivered rows are not replayed
        and rows fetched but not committed by a failed page are not skipped.
        """
        self._close_all()

    def next_page(self, limit):
        if self._closed:
            raise ValueError("export is closed")
        if type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
            raise ValueError(f"limit must be an integer in 1..{_MAX_PAGE}")
        if self._done:
            return ()
        try:
            return self._store._page_export(self, limit)
        except BaseException:
            # A failed page commits no position.  Discard fetched watermarks
            # and cursors so retry resumes strictly after the last delivered
            # order rather than skipping rows popped into the discarded page.
            if not self._closed:
                self._reset_sources_to_position()
            raise

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._store._close_export(self)

    @property
    def position(self):
        return self._position


class IngestTicket:
    """An accepted batch whose preparation and visibility commit are separate."""

    def __init__(self, store, max_rows, order_lo):
        self._store = store
        self._max_rows = max_rows
        self._order_lo = order_lo
        self._row_count = 0
        # Exact keys committed to this ticket, remembered purely in Python so
        # publish can decide guard conflicts without opening SQLite or reading
        # a data page.  Bounded by max_rows.
        self._keys = set()
        # open -> ready -> published/aborted.  A failed finish stays open.
        self._state = "open"
        self._private_dir = None
        self._finalizer = None
        self._path = None
        self._db = None
        self._low = None
        self._high = None
        self._last_order = None
        self._public_path = None
        # The mirror active while rows were accepted, and the in-range row
        # identities/keys in insertion order.  Only keys and identities are
        # retained (no values), so publish never opens SQLite for the mirror.
        self._mirror = None
        self._mirror_rows = []

    def _ensure_db(self):
        if self._db is not None:
            return self._db
        private_dir = tempfile.mkdtemp(
            prefix=".ingest-", dir=self._store._directory
        )
        path = Path(private_dir) / "ingest.sqlite"
        db = None
        try:
            db = sqlite3.connect(path)
            _create_records(db)
            db.commit()
        except BaseException:
            if db is not None:
                db.close()
            shutil.rmtree(private_dir, ignore_errors=True)
            raise
        self._private_dir = Path(private_dir)
        # Published tickets may retain the extra private hard link while the
        # caller still holds the ticket; this finalizer reclaims it once the
        # ticket object is gone.  abort() removes it deterministically.
        self._finalizer = weakref.finalize(
            self, shutil.rmtree, private_dir, ignore_errors=True
        )
        self._path = path
        self._db = db
        return db

    def _require_mutable(self):
        if self._state == "published":
            raise ValueError("ingest ticket has already been published")
        if self._state == "aborted":
            raise ValueError("ingest ticket has already been aborted")
        if self._state == "ready":
            raise ValueError("ingest ticket has already been finished")

    def append(self, rows):
        """Append one streaming chunk, atomically for that whole chunk."""
        self._require_mutable()
        try:
            iterator = iter(rows)
        except TypeError as exc:
            raise ValueError("rows must be an iterable of (key, value) pairs") from exc

        db = self._ensure_db()
        added = 0
        keys_seen = set()
        try:
            while True:
                try:
                    item = next(iterator)
                except StopIteration:
                    break

                # Consume the offending extra row before rejecting the chunk;
                # no insert for it is attempted.
                if self._row_count + added >= self._max_rows:
                    raise ValueError(
                        f"ingest ticket accepts at most {self._max_rows} rows"
                    )

                try:
                    key, value = item
                except (TypeError, ValueError) as exc:
                    raise ValueError(
                        "record must be a (key, value) pair"
                    ) from exc

                if type(value) is not str:
                    raise ValueError("record value must be text")
                key = _key(key)
                order = self._order_lo + self._row_count + added
                db.execute(_INSERT, (order, key, value))
                added += 1
                keys_seen.add(key)
                mirror = self._store._mirror
                if mirror is not None:
                    if self._mirror is None:
                        self._mirror = mirror
                    if self._mirror is mirror and mirror._contains(key):
                        self._mirror_rows.append((order, key))

            db.commit()
        except BaseException:
            # Every successful earlier chunk was committed.  Roll back only
            # inserts from this failed append() call.
            db.rollback()
            raise

        self._row_count += added
        self._keys.update(keys_seen)

    def finish(self):
        """Build indexes, close the writer, and return the private database."""
        self._require_mutable()
        if self._row_count == 0:
            raise ValueError("cannot finish an empty ingest ticket")

        db = self._db
        try:
            low, high = db.execute(
                "SELECT min(key), max(key) FROM records"
            ).fetchone()
            db.execute("CREATE INDEX records_key ON records(key)")
            db.commit()
        except BaseException:
            db.rollback()
            raise

        db.close()
        self._db = None
        self._low = low
        self._high = high
        self._last_order = self._order_lo + self._row_count - 1
        self._state = "ready"
        return self._path

    def _preceding_blocker(self):
        tickets = self._store._tickets
        try:
            index = tickets.index(self)
        except ValueError:
            # Terminal tickets are rejected before this is consulted.
            return None
        return tickets[0] if index else None

    def publish(self):
        """Atomically expose a finished ticket in acceptance order."""
        if self._state == "published":
            raise ValueError("ingest ticket has already been published")
        if self._state == "aborted":
            raise ValueError("ingest ticket has already been aborted")

        blocker = self._preceding_blocker()
        if blocker is not None:
            raise IngestOrderError(
                "an earlier ingest ticket must be published or aborted first"
            )
        if self._state != "ready":
            raise ValueError("ingest ticket must be finished before publishing")

        store = self._store
        # Mirror backpressure is an in-memory count: it happens before the
        # directory-entry commit and opens no SQLite, reads no data page and
        # copies no payload.  A refusal leaves the prepared ticket and queue
        # untouched so the same ticket can be retried later.
        if self._mirror is not None and self._mirror is store._mirror:
            self._mirror._check_capacity(len(self._mirror_rows))
        name = store._fresh_name("part")
        target = store._directory / name
        # A directory-entry commit only: os.link creates the public name for
        # the already fully built and closed private database.  This must not
        # open SQLite, inspect pages, rewrite, or copy table data.
        try:
            store._publish(self._path, target)
        except BaseException:
            # A failed creation normally leaves no target.  If a fault wrapper
            # created the name before reporting failure, roll that entry back
            # so there is no unrouted/partial public shard.
            try:
                target.unlink()
            except OSError:
                # Preserve the original creation error for the caller.
                pass
            raise

        shard = _Shard(
            target, ((self._low, self._high),), store._boundary,
            self._order_lo, self._last_order,
        )
        store._names.add(name)
        store._manifest.append(shard)
        store._watermark = self._last_order
        store._marks.add(self._last_order)
        store._tickets.remove(self)
        self._state = "published"
        self._public_path = target
        # Only after the short directory-entry commit succeeds do intersecting
        # guards become stale.  Keys were recorded during append, so this
        # check opens no SQLite and reads no data page.
        store._invalidate_guards_for_keys(self._keys)
        if self._mirror is not None and self._mirror is store._mirror:
            self._mirror._enqueue_adds(self._mirror_rows, target)
        # Keep the private Path readable while the caller still holds this
        # ticket.  It is an extra hard link to the public inode and is reclaimed
        # by the ticket finalizer; the contract gives no guarantee after this
        # terminal transition.
        return target

    def abort(self):
        """Discard this ticket's private data and queue position."""
        if self._state == "published":
            raise ValueError("ingest ticket has already been published")
        if self._state == "aborted":
            raise ValueError("ingest ticket has already been aborted")

        try:
            if self._db is not None:
                self._db.close()
        finally:
            self._db = None
            try:
                if self._private_dir is not None:
                    shutil.rmtree(self._private_dir)
            finally:
                self._path = None
                self._private_dir = None
                finalizer = self._finalizer
                self._finalizer = None
                if finalizer is not None:
                    finalizer.detach()
                try:
                    self._store._tickets.remove(self)
                except ValueError:
                    pass
                self._state = "aborted"


class Shards:
    """One owner of immutable shards in a trusted local directory."""

    def __init__(self, directory):
        self._directory = Path(directory).resolve()
        self._manifest = []
        self._names = set()
        self._generation = 0
        # Accepted tickets that have not yet been published or aborted, in
        # acceptance order.
        self._tickets = []
        # Global logical order of every published record: publication batch
        # order, then insertion order inside a batch.  Ticket acceptance
        # reserves each ticket's max_rows-sized interval so a slow earlier
        # ticket cannot receive row ids below a fast later ticket.  Compaction
        # copies this row identity, so any regrouping keeps the original order.
        self._next_order = 1
        self._watermark = 0
        # Every watermark a successful non-empty seal has ever reached.
        self._marks = {0}
        # Monotonic online retention boundary: orders <= it are expired.
        self._boundary = 0
        self._exports = set()
        self._retention = []
        self._ret_next_id = 1
        # Hard links may back several band entries of one active file.
        self._hold_refs = {}
        # At most one explicitly armed single-file recovery window per owner.
        self._recovery = None
        # Active range guards.  They carry no row values, connections or file
        # copies; only their exact key range and validity are tracked.
        self._guards = set()
        # At most one active mirror subscription per instance.  None means no
        # mirror was ever opened or the previous one has been closed.
        self._mirror = None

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

    def begin_ingest(self, max_rows):
        """Accept a new ordered batch and reserve its publication-order span."""
        if type(max_rows) is not int or not 1 <= max_rows <= _MAX_INGEST_ROWS:
            raise ValueError(
                "max_rows must be an integer in "
                f"1..{_MAX_INGEST_ROWS}"
            )
        if len(self._tickets) >= _MAX_ACTIVE_TICKETS:
            raise ValueError(
                f"at most {_MAX_ACTIVE_TICKETS} ingest tickets may be open"
            )

        order_lo = self._next_order
        # Reserve the worst-case span now.  Actual watermarks use the last
        # accepted row, leaving explicit legal holes for unused capacity.
        self._next_order += max_rows
        ticket = IngestTicket(self, max_rows, order_lo)
        self._tickets.append(ticket)
        return ticket

    def seal(self, rows):
        """Consume (key, text) rows once, and publish their exact key range."""
        if self._tickets:
            raise IngestOrderError(
                "an unresolved ingest ticket must be published or aborted "
                "before direct sealing"
            )
        with TemporaryDirectory(dir=self._directory, prefix=".part-") as tmp:
            staged = Path(tmp) / "part.sqlite"
            first_order = self._next_order
            staged_keys = set()
            # In-range rows for the active mirror, kept in insertion order and
            # carrying only identities/keys -- never their text values.
            mirror = self._mirror
            mirror_rows = []
            with closing(sqlite3.connect(staged)) as db, db:
                _create_records(db)
                for key, value in rows:
                    if type(value) is not str:
                        raise ValueError("record value must be text")
                    _key(key)
                    order = self._next_order
                    self._next_order += 1
                    db.execute(_INSERT, (order, key, value))
                    if self._any_guard_contains(key):
                        staged_keys.add(key)
                    if mirror is not None and mirror._contains(key):
                        mirror_rows.append((order, key))
                low, high = db.execute("SELECT min(key), max(key) FROM records").fetchone()
                db.execute("CREATE INDEX records_key ON records(key)")
            if low is None:
                return None
            last_order = self._next_order - 1
            # Backpressure is decided on the whole batch before any public
            # directory entry appears, so a refusal publishes nothing and the
            # mirror queue, watermark and route stay untouched.
            if mirror is not None:
                mirror._check_capacity(len(mirror_rows))
            name = self._fresh_name("part")
            target = self._directory / name
            self._publish(staged, target)
            self._names.add(name)
            self._manifest.append(
                _Shard(target, ((low, high),), self._boundary,
                       first_order, last_order)
            )
            # Only a successful non-empty seal advances the watermark.
            self._watermark = last_order
            self._marks.add(last_order)
            # A successful public write wins: any guard whose range contains a
            # newly online key becomes stale and can no longer activate.
            self._invalidate_guards_for_keys(staged_keys)
            if mirror is not None:
                mirror._enqueue_adds(mirror_rows, target)
            return target

    @property
    def watermark(self):
        """Publication order of the last row of the latest sealed batch."""
        return self._watermark

    # -- guarded range computation -----------------------------------------
    def _remove_guard(self, guard):
        self._guards.discard(guard)

    def guarded_read(self, start, stop):
        """Read a range and protect its result until commit/close.

        Returns ``(scan, guard)`` where ``scan`` is exactly what
        ``read(start, stop)`` would return at the same moment.  The guard
        carries only the exact half-open range and a validity bit; a failed
        read registers nothing.
        """
        _key(start)
        _stop(stop)
        if start > stop:
            raise ValueError("range is reversed")
        if len(self._guards) >= _MAX_ACTIVE_GUARDS:
            raise ValueError(
                f"at most {_MAX_ACTIVE_GUARDS} range guards may be open"
            )
        scan = self.read(start, stop)
        guard = _RangeGuard(self, start, stop)
        self._guards.add(guard)
        return scan, guard

    # -- mirror subscriptions ----------------------------------------------
    def open_mirror(self, start, stop, *, max_pending):
        """Open a change subscription over the fixed half-open key range."""
        _key(start)
        _stop(stop)
        if start > stop:
            raise ValueError("range is reversed")
        if type(max_pending) is not int or not (
            1 <= max_pending <= _MAX_MIRROR_PENDING
        ):
            raise ValueError(
                "max_pending must be an integer in "
                f"1..{_MAX_MIRROR_PENDING}"
            )
        # Mirrors only start from a pristine instance: nothing has ever been
        # published and no ingest ticket is unresolved.  An aborted ticket
        # published nothing, so it does not disqualify the instance.
        if self._watermark != 0 or self._manifest:
            raise ValueError(
                "a mirror can only be opened before the first publication"
            )
        if self._tickets:
            raise ValueError(
                "a mirror cannot be opened while ingest tickets are unresolved"
            )
        if self._mirror is not None:
            raise ValueError("this Shards instance already has an active mirror")
        mirror = Mirror(self, start, stop, max_pending)
        self._mirror = mirror
        return mirror

    # -- guard invalidation on real online changes -------------------------
    def _any_guard_contains(self, key):
        return any(guard._contains(key) for guard in self._guards)

    def _invalidate_guards_for_keys(self, keys):
        """Invalidate guards covering any key actually added/removed online.

        Only exact record keys are passed in; a shard envelope or file name
        must never invalidate a guard on its own.
        """
        if not keys or not self._guards:
            return
        for guard in list(self._guards):
            if any(guard._contains(key) for key in keys):
                guard._invalidate()

    def _mirror_expiration_rows(self, cutoff):
        """(row_id, key) pairs an advancing expiration removes in mirror range.

        These are the exact online rows crossing the retention boundary in this
        call, ordered by their stable publication identity.  Read before any
        mutation; nothing is queued until the expiration actually commits.
        """
        mirror = self._mirror
        if mirror is None or mirror._start >= mirror._stop:
            return ()
        rows = []
        for shard in self._manifest:
            if shard.hi <= self._boundary or shard.lo > cutoff:
                continue
            selected = _clip(shard.live, mirror._start, mirror._stop)
            if not selected:
                continue
            fragment, parameters = _where(
                _merge(selected), max(self._boundary, shard.floor)
            )
            sql = (
                "SELECT rowid, key FROM records WHERE "
                + fragment
                + " AND (rowid <= ?) ORDER BY rowid"
            )
            with closing(_connect_ro(shard.path)) as db:
                rows.extend(db.execute(sql, parameters + [cutoff]).fetchall())
        rows.sort(key=lambda row: row[0])
        return tuple(rows)

    def _expired_guard_keys(self, cutoff):
        """Exact keys an advancing expiration removes from the online set.

        Only keys inside some active guard are collected, so the scan stays
        proportional to the protected ranges rather than the whole database.
        This runs before any mutation; the caller invalidates guards only once
        the expiration has actually committed.
        """
        if not self._guards:
            return ()
        spans = []
        for guard in self._guards:
            if not guard._active or not guard._valid:
                continue
            high = min(guard._stop - 1, _MAX)
            if guard._start <= high:
                spans.append((guard._start, high))
        spans = _merge(spans)
        if not spans:
            return ()
        keys = set()
        for shard in self._manifest:
            if shard.hi <= self._boundary or shard.lo > cutoff:
                continue
            selected = []
            for low, high in spans:
                selected.extend(_clip(shard.live, low, high + 1))
            if not selected:
                continue
            floor = max(self._boundary, shard.floor)
            fragment, parameters = _where(_merge(selected), floor)
            sql = (
                "SELECT DISTINCT key FROM records WHERE "
                + fragment
                + " AND (rowid <= ?)"
            )
            with closing(_connect_ro(shard.path)) as db:
                keys.update(
                    row[0] for row in db.execute(sql, parameters + [cutoff])
                )
        return keys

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
            with closing(_connect_ro(shard.path)) as db:
                fragment, parameters = _where(selected, shard.floor)
                sql = (
                    "SELECT rowid, key, value FROM records WHERE "
                    + fragment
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

    # -- fixed views --------------------------------------------------------
    def export(self, start, stop):
        """Open a pageable fixed view with the same range semantics as read().

        Only the view boundary (watermark, range) is captured; no matching row
        is read, copied or buffered here.
        """
        _key(start)
        _stop(stop)
        if start > stop:
            raise ValueError("range is reversed")
        return _Export(self, start, stop)

    def _export_groups(self, view):
        """Build (path, sql, params, low order, high order) for paging.

        Each physical file yields one statement whose WHERE clause is a UNION
        of per-band predicates (key spans AND order range), so a held file that
        accumulated several expiration bands is still read correctly.  Every
        band is clipped to the view's position and snapshot; the returned low/
        high are the overall envelope used for fault-driven cursor resume.
        """
        # path -> ([band sql], [band params], env low, env high, low indices)
        # The last entry records each band's low-bound parameter offset in the
        # flat params list, used to rebuild them on a fault-driven resume.
        grouped = {}
        order = []
        position = view._position
        snapshot = view._snapshot

        def add(path, spans, low_order, high_order):
            clipped = _clip(spans, view._start, view._stop)
            if not clipped:
                return
            low = max(low_order, position)
            high = min(high_order, snapshot)
            if low >= high:
                return
            key_fragment, key_params = _where(clipped)
            band_sql = key_fragment + " AND (rowid > ?) AND (rowid <= ?)"
            if path not in grouped:
                grouped[path] = [[], [], low, high, []]
                order.append(path)
            low_index = len(grouped[path][1]) + len(key_params)
            grouped[path][1].extend(key_params + [low, high])
            grouped[path][0].append(band_sql)
            grouped[path][4].append(low_index)
            grouped[path][2] = min(grouped[path][2], low)
            grouped[path][3] = max(grouped[path][3], high)

        # Online route: current manifest only.  Shards published after the view
        # carry orders above its snapshot and are pruned without being opened.
        # A shard whose inode still holds buffered rows keeps participating so
        # its cursor can confirm the end, even when the position passes it.
        live_keys = set(view._pending) | set(view._cursors)
        for shard in self._manifest:
            if shard.lo > snapshot:
                continue
            if shard.hi <= position:
                if not shard.path.exists():
                    continue
                key = view._identity(shard.path)
                if key not in live_keys:
                    continue
            add(shard.path, shard.live, max(shard.floor, 0), _MAX_STOP - 1)

        # Private retention route for rows that expired while this view is open.
        for entry in self._retention:
            if entry.entry_id <= view._ret_after:
                continue
            if view not in entry.dependents:
                continue
            add(entry.path, entry.spans, entry.order_lo, entry.order_hi)

        result = []
        for path in order:
            bands, params, low, high, band_layout = grouped[path]
            result.append((path, tuple(bands), tuple(params),
                           low, high, tuple(band_layout)))
        return result

    def _page_export(self, view, limit):
        sources = self._export_groups(view)
        # Resolve each route entry to its physical inode; several route entries
        # (a public shard and its retention hard link) can be one inode, so
        # merge their statements into a single logical source.  A missing
        # online file is only tolerated when the private retention route still
        # covers every band this view needs; otherwise the missing active file
        # must surface its database error.
        retained_bands = [
            (entry.order_lo, entry.order_hi)
            for entry in self._retention
            if entry.entry_id > view._ret_after and view in entry.dependents
        ]
        by_key = {}
        key_order = []
        for path, bands, params, low, high, band_layout in sources:
            target = Path(path)
            if not target.exists():
                band_lo, band_hi = max(low, view._position), high
                if band_lo < band_hi and not any(
                    r_lo <= band_lo and band_hi <= r_hi
                    for r_lo, r_hi in retained_bands
                ):
                    # No private copy covers this whole band: raise the real
                    # database error instead of silently losing rows.
                    _connect_ro(target)
                continue
            key = view._identity(path)
            view._key_of_path[target] = key
            merged = by_key.get(key)
            if merged is None:
                by_key[key] = {
                    "path": path,
                    "bands": list(bands),
                    "params": list(params),
                    "low": low,
                    "high": high,
                    "band_layout": list(band_layout),
                }
                key_order.append(key)
            else:
                # A public mixed bag and its retention hard link are the same
                # physical source.  Combine their order bands into one SQL
                # statement rather than letting one route hide the other.
                parameter_offset = len(merged["params"])
                merged["bands"].extend(bands)
                merged["params"].extend(params)
                merged["band_layout"].extend(
                    index + parameter_offset for index in band_layout
                )
                merged["low"] = min(merged["low"], low)
                merged["high"] = max(merged["high"], high)
        view._prune_sources({Path(by_key[k]["path"]) for k in key_order})
        # Rows fetched from each physical file during this page.  Initial batch
        # plus every refill never exceeds the page size, so per-file merge
        # staging stays bounded by one page and no unread segment is buffered.
        fetched_this_page = {key: 0 for key in key_order}

        def pull(key):
            source = by_key[key]
            path = source["path"]
            predicate = "(" + " OR ".join(
                f"({band})" for band in source["bands"]
            ) + ")"
            sql = (
                "SELECT rowid, key, value FROM records WHERE "
                + predicate
                + " ORDER BY rowid"
            )
            cursor = view._get_cursor(
                path, sql, source["params"], source["low"],
                source["high"], source["band_layout"],
            )
            try:
                rows = cursor.fetchmany(limit - fetched_this_page[key])
            except BaseException:
                view._drop_source(path, keep_pending=True)
                raise
            fetched_this_page[key] += len(rows)
            view._pending[key] = list(rows)
            if rows:
                view._through[key] = rows[-1][0]
            else:
                view._drained.add(key)
            return rows

        # A merge heap with exactly one head per physical source.  A file is
        # opened at most once per page; refilling a source as soon as its
        # buffered batch empties (within its page budget) keeps the true global
        # minimum in the heap, so publication order is never overtaken.
        heap = []
        for key in key_order:
            rows = view._pending.get(key)
            if not rows and key not in view._drained:
                rows = pull(key)
            if rows:
                heapq.heappush(heap, (rows[0][0], key))

        page = []
        while len(page) < limit and heap:
            _order, key = heapq.heappop(heap)
            row = view._pending[key].pop(0)
            page.append(row)
            if view._pending[key]:
                heapq.heappush(heap, (view._pending[key][0][0], key))
                continue
            if key in view._drained or fetched_this_page[key] >= limit:
                # No rows remain, or this file's per-page budget is spent; its
                # remaining rows join the following page.
                continue
            rows = pull(key)
            if rows:
                heapq.heappush(heap, (rows[0][0], key))

        if not page:
            view._done = True
            return ()
        # The position advances only once the whole page was read successfully.
        view._position = page[-1][0]
        self._sweep(view, closed=False)
        if len(page) < limit:
            view._done = True
        return tuple((key, value) for _order, key, value in page)

    def _sweep(self, view, closed):
        """Release retention copies this view no longer needs.

        ``needed_through`` is the greatest order the view still needs; the
        position only records delivered orders, so the entry stays held until
        the view passes it strictly (or closes).
        """
        for entry in list(view._deps):
            needed_through = entry.dependents.get(view)
            if closed or needed_through is None or view._position > needed_through:
                entry.dependents.pop(view, None)
                view._deps.pop(entry, None)
                if not entry.dependents:
                    self._release_entry(entry)

    def _close_export(self, view):
        self._exports.discard(view)
        self._sweep(view, closed=True)
        view._close_all()

    def _release_entry(self, entry):
        self._retention.remove(entry)
        if entry.kind == "replay":
            self._unlink(entry.path)
            self._rmdir_if_empty(entry.path.parent)
            return
        # A held inode may back several band entries of the same file.
        refs = self._hold_refs.get(entry.path, 0) - 1
        if refs <= 0:
            self._hold_refs.pop(entry.path, None)
            self._unlink(entry.path)
            self._rmdir_if_empty(entry.path.parent)
        else:
            self._hold_refs[entry.path] = refs

    @staticmethod
    def _unlink(path):
        try:
            Path(path).unlink()
        except FileNotFoundError:
            pass

    def _rmdir_if_empty(self, path):
        try:
            Path(path).rmdir()
        except OSError:
            pass

    # -- single-file recovery windows --------------------------------------
    @staticmethod
    def _plain_member_name(name):
        if (type(name) is not str or not name or "\x00" in name
                or name != os.path.basename(name) or name in (".", "..")):
            raise ValueError("member must be a plain file name in this directory")
        return name

    def _resolve_recovery_dir(self, recovery_dir):
        if not isinstance(recovery_dir, (str, os.PathLike)):
            raise ValueError("recovery_dir must be an existing empty directory")
        try:
            root = Path(recovery_dir).resolve()
        except (OSError, ValueError) as exc:
            raise ValueError("recovery_dir path is invalid") from exc
        if not root.is_dir():
            raise ValueError("recovery_dir must be an existing directory")
        try:
            entries = list(root.iterdir())
        except OSError as exc:
            raise RecoveryDataError("recovery_dir is not readable") from exc
        if entries:
            raise ValueError("recovery_dir must be empty")
        try:
            root.relative_to(self._directory)
        except ValueError:
            pass
        else:
            raise ValueError("recovery_dir must not be inside the main directory")
        try:
            self._directory.relative_to(root)
        except ValueError:
            pass
        else:
            raise ValueError("the main directory must not be inside recovery_dir")
        return root

    @staticmethod
    def _hash_file_identity(path):
        """Return ``(logical_length, sha256)`` without loading the whole file."""
        digest = hashlib.sha256()
        length = 0
        with open(path, "rb") as source:
            while True:
                chunk = source.read(_COPY_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                length += len(chunk)
        return length, digest.hexdigest()

    def _verify_recovery_identity(self, path, size, digest):
        try:
            actual_size, actual_digest = self._hash_file_identity(path)
        except Exception as exc:
            if isinstance(exc, RecoveryDataError):
                raise
            raise RecoveryDataError(
                f"recovery input {Path(path).name!r} is unreadable"
            ) from exc
        if actual_size != size or actual_digest != digest:
            raise RecoveryDataError(
                f"recovery input {Path(path).name!r} failed byte-identity check"
            )

    @staticmethod
    def _cleanup_recovery_dir(root):
        try:
            children = list(Path(root).iterdir())
        except FileNotFoundError:
            return
        except OSError as exc:
            raise RecoveryDataError("recovery directory cleanup failed") from exc
        for child in children:
            try:
                if child.is_dir() and not child.is_symlink():
                    shutil.rmtree(child)
                else:
                    child.unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise RecoveryDataError(
                    f"could not remove recovery preparation file {child.name!r}"
                ) from exc

    def _arm_copy_member(self, shard, size, root, reserve_bytes, already_bytes):
        source = shard.path
        final_path = root / shard.name
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{shard.name}.", suffix=".tmp", dir=root
        )
        temporary_path = Path(temporary_name)
        produced = [temporary_path]
        try:
            digest = hashlib.sha256()
            written = 0
            try:
                with os.fdopen(fd, "r+b") as target:
                    with open(source, "rb") as original:
                        while True:
                            chunk = original.read(_COPY_CHUNK)
                            if not chunk:
                                break
                            target.write(chunk)
                            digest.update(chunk)
                            written += len(chunk)
                            # The current temporary file is the only extra
                            # data file, so this bounds its logical bytes too.
                            if already_bytes + written > reserve_bytes:
                                raise RecoveryCapacityError(
                                    "reserve_bytes is smaller than the total "
                                    "byte length of armed member files"
                                )
                    target.flush()
            except RecoveryCapacityError:
                raise
            except OSError as exc:
                raise RecoveryDataError(
                    f"could not copy recovery member {shard.name!r}"
                ) from exc

            if written != size:
                raise RecoveryDataError(
                    f"recovery member {shard.name!r} changed length during arming"
                )
            try:
                staged_size, staged_digest = self._hash_file_identity(temporary_path)
            except OSError as exc:
                raise RecoveryDataError(
                    f"recovery copy of {shard.name!r} is unreadable"
                ) from exc
            if staged_size != size or staged_digest != digest.hexdigest():
                raise RecoveryDataError(
                    f"recovery copy of {shard.name!r} failed verification"
                )
            try:
                source_stat = os.stat(source)
                staged_stat = temporary_path.stat()
            except OSError as exc:
                raise RecoveryDataError(
                    f"could not verify recovery entity for {shard.name!r}"
                ) from exc
            if (source_stat.st_dev, source_stat.st_ino) == (
                staged_stat.st_dev, staged_stat.st_ino
            ):
                raise RecoveryDataError(
                    "recovery material must not be a hard link to the original"
                )
            try:
                os.replace(temporary_path, final_path)
            except OSError as exc:
                raise RecoveryDataError(
                    f"could not publish recovery member {shard.name!r}"
                ) from exc
            produced.append(final_path)
            return _RecoveryMember(
                name=shard.name,
                original_path=source,
                service_path=final_path,
                size=size,
                digest=digest.hexdigest(),
            )
        except BaseException:
            for path in produced:
                self._unlink(path)
            raise

    def arm_recovery(self, names, recovery_dir, *, reserve_bytes):
        """Create independent byte-identical recovery copies for 2..8 shards."""
        if self._recovery is not None:
            raise ValueError("this Shards instance already has a recovery window")
        reserve_bytes = _nonneg_int(reserve_bytes, "reserve_bytes")
        root = self._resolve_recovery_dir(recovery_dir)
        names = _source_names(names)
        if not 2 <= len(names) <= _MAX_RECOVERY_MEMBERS:
            raise ValueError(
                "recovery window requires between 2 and 8 distinct active files"
            )

        active = {shard.name: shard for shard in self._manifest}
        selected = []
        for name in names:
            shard = active.get(name)
            if shard is None:
                raise ValueError(f"unknown active recovery member: {name!r}")
            selected.append(shard)

        sized = []
        total = 0
        for shard in selected:
            try:
                st = os.stat(shard.path)
            except OSError as exc:
                raise RecoveryDataError(
                    f"active member {shard.name!r} is unreadable"
                ) from exc
            if not stat.S_ISREG(st.st_mode):
                raise RecoveryDataError(
                    f"active member {shard.name!r} is not a regular file"
                )
            sized.append((shard, st.st_size))
            total += st.st_size
        if total > reserve_bytes:
            raise RecoveryCapacityError(
                f"recovery material needs {total} logical byte(s), but "
                f"reserve_bytes={reserve_bytes}"
            )

        members = {}
        copied_bytes = 0
        try:
            for shard, size in sized:
                member = self._arm_copy_member(
                    shard, size, root, reserve_bytes, copied_bytes
                )
                members[member.name] = member
                copied_bytes += size
        except BaseException as exc:
            # The directory was verified empty and this call created every
            # entry currently in it, so clear the incomplete preparation.
            self._cleanup_recovery_dir(root)
            if isinstance(exc, (RecoveryCapacityError, RecoveryDataError)):
                raise
            if isinstance(exc, Exception):
                raise RecoveryDataError("recovery preparation failed") from exc
            raise

        self._recovery = _RecoveryWindow(root, reserve_bytes, members)

    def _route_to_recovery_path(self, name, path):
        self._manifest = [
            replace(shard, path=path) if shard.name == name else shard
            for shard in self._manifest
        ]
        # Existing pages must reopen through the new physical path while
        # retaining their committed view position.
        for view in list(self._exports):
            if not view._closed:
                view._reset_sources_to_position()
        # Mirror payload routing follows the same physical move; no replay is
        # needed because the recovery copy serves the identical immutable file.
        if self._mirror is not None:
            self._mirror._route_changed(name, path)

    def takeover(self, name, *, scratch_bytes):
        """Serve one armed member from its independent recovery copy."""
        scratch_bytes = _nonneg_int(scratch_bytes, "scratch_bytes")
        window = self._recovery
        if window is None:
            raise ValueError("recovery window is not armed")
        if window.target is not None:
            raise ValueError("a recovery takeover is already active")
        self._plain_member_name(name)
        member = window.members.get(name)
        if member is None:
            raise ValueError(f"unknown armed recovery member: {name!r}")

        # The direct-copy scheme uses the resident, already-billed copy as the
        # service file.  It therefore needs zero additional scratch bytes.
        if scratch_bytes < window.scratch_used:
            raise RecoveryCapacityError("scratch_bytes is smaller than needed space")
        self._verify_recovery_identity(
            member.service_path, member.size, member.digest
        )
        try:
            service_stat = member.service_path.stat()
        except Exception as exc:
            raise RecoveryDataError("recovery service file is unavailable") from exc
        try:
            original_stat = member.original_path.stat()
        except OSError:
            # The original may already be missing; takeover must not need it.
            original_stat = None
        if original_stat is not None and (
            original_stat.st_dev, original_stat.st_ino
        ) == (service_stat.st_dev, service_stat.st_ino):
            raise RecoveryDataError(
                "recovery service file must not share the original file entity"
            )

        self._route_to_recovery_path(name, member.service_path)
        window.target = name
        window.scratch_limit = scratch_bytes
        window.scratch_used = 0
        return member.service_path.resolve()

    def failback(self):
        """Return the sole taken-over member to an exactly identical original."""
        window = self._recovery
        if window is None or window.target is None:
            raise ValueError("no recovery takeover is active")
        member = window.member(window.target)
        self._verify_recovery_identity(
            member.original_path, member.size, member.digest
        )

        self._route_to_recovery_path(member.name, member.original_path)
        for path in window.extra_paths:
            self._unlink(path)
        window.extra_paths = ()
        window.scratch_used = 0
        window.scratch_limit = 0
        window.target = None

    def disarm_recovery(self):
        """Remove all window-produced material and leave the main route intact."""
        window = self._recovery
        if window is None:
            raise ValueError("recovery window is not armed")
        if window.target is not None:
            raise ValueError("cannot disarm while a recovery takeover is active")
        self._cleanup_recovery_dir(window.directory)
        self._recovery = None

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
        if self._recovery is not None and any(
            name in self._recovery.members for name in names
        ):
            raise ValueError(
                "compaction includes a file fixed by an armed recovery window"
            )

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
        # were already migrated out of an original file are never resurrected,
        # and expired orders never move into a new online bag.
        plan = []
        hot_total = 0
        for shard in selected:
            with closing(_connect_ro(shard.path)) as db:
                hot_spans = _clip(shard.live, start, stop)
                hot_count = _count_live(db, hot_spans, shard.floor)
                # Surviving live spans, with every previously migrated band
                # still subtracted, so stale rows stay unreadable.
                cold_spans = _subtract(shard.live, start, band_high)
                cold_count = _count_live(db, cold_spans, shard.floor)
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

        hot_below_above = []
        cold_below = []
        cold_above = []
        hot_lo = hot_hi = None
        cold_lo = cold_hi = None
        holders = []
        written = 0

        def extend_order(bounds, lo, hi):
            out_lo, out_hi = bounds
            if lo is not None:
                out_lo = lo if out_lo is None else min(out_lo, lo)
                out_hi = hi if out_hi is None else max(out_hi, hi)
            return out_lo, out_hi

        try:
            # Build the hot bag; all of every selected source's live in-band
            # rows land here exactly once, keeping their global row identity.
            holder, staged_hot = self._staging("hot")
            holders.append(holder)
            with closing(sqlite3.connect(staged_hot)) as dst, dst:
                _create_records(dst)
                for shard, hot_spans, _cold_spans, _cold in plan:
                    copied, low, high, o_lo, o_hi = _copy_live(
                        dst, shard.path, hot_spans, shard.floor
                    )
                    written += copied
                    hot_below_above.append((low, high))
                    hot_lo, hot_hi = extend_order((hot_lo, hot_hi), o_lo, o_hi)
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
                            copied, low, high, o_lo, o_hi = _copy_live(
                                dst, _shard.path, group, _shard.floor
                            )
                            written += copied
                            spans_out.append((low, high))
                            cold_lo, cold_hi = extend_order(
                                (cold_lo, cold_hi), o_lo, o_hi
                            )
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
                    rebuilt.append(
                        _Shard(shard.path, retained_live[shard.name],
                               shard.floor, shard.lo, shard.hi)
                    )
            rebuilt.append(
                _Shard(self._directory / hot_name, hot_live,
                       self._boundary, hot_lo, hot_hi)
            )
            if cold_name is not None:
                rebuilt.append(
                    _Shard(self._directory / cold_name, cold_live,
                           self._boundary, cold_lo, cold_hi)
                )

            # A legal compaction can never be blocked by mirror backpressure
            # (it creates no changes), but retiring an original the mirror
            # still owes unacknowledged adds from must not make those adds
            # undeliverable.  Copy exactly those rows into the mirror-private
            # replay database while every original is still readable; if this
            # fails, the whole compaction aborts before any public entry moves.
            mirror = self._mirror
            if mirror is not None:
                for index in sorted(retired):
                    mirror._retire_path(plan[index][0].path)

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

    # -- online expiration --------------------------------------------------
    def expire_through(self, cutoff, *, keep_files, save_rows):
        """Advance the online retention boundary to a published watermark."""
        if type(cutoff) is not int or cutoff not in self._marks:
            raise ValueError(
                "cutoff must be 0 or a watermark reached by a successful seal"
            )
        keep_files = _nonneg_int(keep_files, "keep_files")
        save_rows = _nonneg_int(save_rows, "save_rows")
        if cutoff <= self._boundary:
            # Idempotent monotonic boundary: nothing to do, quotas irrelevant.
            return ExpireResult((), (), 0)
        if self._recovery is not None:
            raise ValueError(
                "cannot advance expiration while a recovery window is armed"
            )

        old_boundary = self._boundary
        plan = self._plan_expiration(cutoff)
        # Exact keys the advancing boundary would remove from the online set.
        # This is read before any mutation; guards are invalidated only once
        # the expiration has actually committed.
        expired_guard_keys = self._expired_guard_keys(cutoff)
        # Exact in-range rows the boundary removes, for the mirror queue.  A
        # whole call that would exceed the mirror's budget must wait rather
        # than drop changes; the check happens before any retention work or
        # route mutation, so a refusal leaves everything untouched.
        mirror = self._mirror
        mirror_removes = self._mirror_expiration_rows(cutoff)
        if mirror is not None:
            mirror._check_capacity(len(mirror_removes))

        # Each affected file is either held wholesale or has its needed rows
        # replayed.  Holding the files with the most needed rows minimises the
        # number of rows that must be copied, so if this greedy allocation does
        # not fit, no allocation within the quotas can fit.
        affected = [item for item in plan if item["needed"] > 0]
        affected.sort(key=lambda item: item["needed"], reverse=True)
        held_items = affected[:keep_files]
        replay_items = affected[keep_files:]
        replay_total = sum(item["needed"] for item in replay_items)
        if replay_total > save_rows:
            raise ReplayCapacityError(
                f"expiring through {cutoff} needs retention for "
                f"{sum(item['needed'] for item in affected)} row(s) in "
                f"{len(affected)} file(s); keep_files={keep_files}, "
                f"save_rows={save_rows}"
            )

        created_paths = []
        created_dirs = set()
        new_entries = []
        try:
            for item in held_items:
                entry = self._hold_file(
                    item, old_boundary, cutoff, created_paths, created_dirs
                )
                new_entries.append(entry)
            if replay_items:
                entry = self._replay_rows(
                    replay_items, old_boundary, cutoff,
                    created_paths, created_dirs,
                )
                new_entries.append(entry)
            # Retiring an online file while the mirror still owes adds from it
            # must not make those adds undeliverable.  Snapshot the needed rows
            # into the mirror-private replay database before the route drops the
            # public file; a failure aborts the whole expiration.
            if mirror is not None:
                for item in plan:
                    if item["retire"]:
                        mirror._retire_path(item["shard"].path)
        except BaseException:
            # Preparation failed: drop every resource produced by this call so
            # the route, exports and directory are exactly as they were.
            parents = {Path(path).parent for path in created_paths}
            for path in created_paths:
                self._unlink(path)
            for path in parents | created_dirs:
                self._rmdir_if_empty(path)
            raise

        retiring = {item["shard"].name for item in plan if item["retire"]}
        rebuilt = []
        for shard in self._manifest:
            if shard.name in retiring:
                continue
            rebuilt.append(
                _Shard(shard.path, shard.live, cutoff, shard.lo, shard.hi)
            )
        self._manifest = rebuilt
        self._boundary = cutoff
        for entry in new_entries:
            self._retention.append(entry)
            self._ret_next_id = max(self._ret_next_id, entry.entry_id + 1)
            for view, through in entry.dependents.items():
                view._deps[entry] = through

        # Committed: rows that were online at guarded-read time and are now
        # expired invalidate every guard that covered them.
        self._invalidate_guards_for_keys(expired_guard_keys)
        # Mirror removes are published only after the boundary commits, so a
        # row added then expired before the next peek still arrives as an add
        # followed by its remove, using the same publication identity.
        if mirror is not None:
            mirror._enqueue_removes(mirror_removes)

        held_names = tuple(item["shard"].name for item in held_items)
        retired_names = tuple(
            item["shard"].name for item in plan if item["retire"]
        )
        return ExpireResult(retired_names, held_names, replay_total)

    def _plan_expiration(self, cutoff):
        """Inspect active shards without mutating anything.

        For every file touching the new expiration band this counts the rows
        that open fixed views still need (union and per view), and decides
        whether the file has any online record left afterwards.
        """
        plan = []
        open_views = [view for view in self._exports if not view._closed]
        for shard in self._manifest:
            if shard.hi <= self._boundary or shard.lo > cutoff:
                plan.append({"shard": shard, "needed": 0, "views": {},
                             "retire": False})
                continue
            with closing(_connect_ro(shard.path)) as db:
                remaining = self._band_count(
                    db, shard.live, cutoff, _MAX_STOP - 1
                )
                per_view = {}
                union_predicates = []
                union_params = []
                for view in open_views:
                    spans = _clip(shard.live, view._start, view._stop)
                    if not spans:
                        continue
                    count, through = self._view_count(
                        db, spans, self._boundary, cutoff, view
                    )
                    if count:
                        per_view[view] = through
                        predicate, params = _view_predicate(
                            spans, self._boundary, cutoff, view
                        )
                        union_predicates.append(predicate)
                        union_params.extend(params)
                if union_predicates:
                    sql = (
                        "SELECT COUNT(*) FROM records WHERE "
                        + " OR ".join(f"({p})" for p in union_predicates)
                    )
                    needed = db.execute(sql, union_params).fetchone()[0]
                else:
                    needed = 0
            plan.append({
                "shard": shard,
                "needed": needed,
                "views": per_view,
                "retire": remaining == 0,
            })
        return plan

    @staticmethod
    def _band_count(db, spans, low_order, high_order):
        fragment, params = _where(spans)
        sql = (
            "SELECT COUNT(*) FROM records WHERE "
            + fragment
            + " AND (rowid > ?) AND (rowid <= ?)"
        )
        return db.execute(sql, params + [low_order, high_order]).fetchone()[0]

    @staticmethod
    def _view_count(db, spans, band_lo, band_hi, view):
        fragment, params = _view_predicate(spans, band_lo, band_hi, view)
        sql = "SELECT COUNT(*), MAX(rowid) FROM records WHERE " + fragment
        count, through = db.execute(sql, params).fetchone()
        return count, through

    def _hold_file(self, item, band_lo, cutoff, created_paths, created_dirs):
        """Keep a retired/mixed file's inode via a separate hard link."""
        shard = item["shard"]
        hold_dir = self._directory / _HOLD_DIR
        hold_dir.mkdir(exist_ok=True)
        created_dirs.add(hold_dir)
        link_path = hold_dir / f"{shard.name}.hold"
        if link_path not in self._hold_refs:
            os.link(shard.path, link_path)
            created_paths.append(link_path)
            self._hold_refs[link_path] = 1
        else:
            # Reusing an existing retention reference still counts against
            # this call's file quota, which the caller already charged.
            self._hold_refs[link_path] += 1
        entry = _RetentionEntry(
            entry_id=self._ret_next_id,
            kind="hold",
            path=link_path,
            spans=shard.live,
            order_lo=band_lo,
            order_hi=cutoff,
            dependents=dict(item["views"]),
        )
        self._ret_next_id += 1
        return entry

    def _replay_rows(self, items, band_lo, cutoff, created_paths, created_dirs):
        """Copy exactly the still-needed expired rows into a replay medium."""
        replay_dir = self._directory / _REPLAY_DIR
        replay_dir.mkdir(exist_ok=True)
        created_dirs.add(replay_dir)
        name = self._fresh_name("replay")
        target = replay_dir / name
        holder = TemporaryDirectory(dir=self._directory, prefix=".replay-part-")
        staged = Path(holder.name) / "replay.sqlite"
        key_lo = key_hi = None
        saved = 0
        try:
            with closing(sqlite3.connect(staged)) as dst, dst:
                _create_records(dst)
                for item in items:
                    shard = item["shard"]
                    predicates = []
                    params = []
                    for view in item["views"]:
                        spans = _clip(shard.live, view._start, view._stop)
                        predicate, view_params = _view_predicate(
                            spans, band_lo, cutoff, view
                        )
                        predicates.append(predicate)
                        params.extend(view_params)
                    sql = (
                        "SELECT rowid, key, value FROM records WHERE "
                        + " OR ".join(f"({p})" for p in predicates)
                        + " ORDER BY rowid"
                    )
                    with closing(_connect_ro(shard.path)) as src:
                        cursor = src.execute(sql, params)
                        while True:
                            chunk = cursor.fetchmany(_CHUNK)
                            if not chunk:
                                break
                            dst.executemany(_INSERT, chunk)
                            saved += len(chunk)
                            for _order, key, _value in chunk:
                                key_lo = key if key_lo is None else min(key_lo, key)
                                key_hi = key if key_hi is None else max(key_hi, key)
                dst.execute("CREATE INDEX records_key ON records(key)")
            self._publish(staged, target)
            created_paths.append(target)
        finally:
            holder.cleanup()

        dependents = {}
        for item in items:
            for view, through in item["views"].items():
                old = dependents.get(view)
                dependents[view] = through if old is None else max(old, through)
        spans = ((key_lo, key_hi),) if key_lo is not None else ()
        entry = _RetentionEntry(
            entry_id=self._ret_next_id,
            kind="replay",
            path=target,
            spans=tuple(spans),
            order_lo=band_lo,
            order_hi=cutoff,
            dependents=dependents,
        )
        self._ret_next_id += 1
        return entry
