"""Write sealed SQLite shards, page out fixed views, and age out old batches."""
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
_MAX_PAGE = 1024

_HOLD_DIR = ".hold"
_REPLAY_DIR = ".replay"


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


class ReplayCapacityError(Exception):
    """The retention quotas cannot cover rows an open export still needs."""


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

    def next_page(self, limit):
        if self._closed:
            raise ValueError("export is closed")
        if type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
            raise ValueError(f"limit must be an integer in 1..{_MAX_PAGE}")
        if self._done:
            return ()
        return self._store._page_export(self, limit)

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._store._close_export(self)

    @property
    def position(self):
        return self._position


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
            first_order = self._next_order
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
            last_order = self._next_order - 1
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
            return target

    @property
    def watermark(self):
        """Publication order of the last row of the latest sealed batch."""
        return self._watermark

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
            sql = (
                "SELECT rowid, key, value FROM records WHERE "
                + "(" + " OR ".join(f"({b})" for b in bands) + ")"
                + " ORDER BY rowid"
            )
            result.append((path, sql, params, low, high, band_layout))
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
        for path, sql, params, low, high, band_layout in sources:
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
            if key not in by_key:
                by_key[key] = (path, sql, params, low, high, band_layout)
                key_order.append(key)
        view._prune_sources({Path(by_key[k][0]) for k in key_order})
        # Rows fetched from each physical file during this page.  Initial batch
        # plus every refill never exceeds the page size, so per-file merge
        # staging stays bounded by one page and no unread segment is buffered.
        fetched_this_page = {key: 0 for key in key_order}

        def pull(key):
            path, sql, params, low, high, band_layout = by_key[key]
            cursor = view._get_cursor(
                path, sql, params, low, high, band_layout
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

        old_boundary = self._boundary
        plan = self._plan_expiration(cutoff)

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
