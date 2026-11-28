"""Runnable walkthrough of the three required mirror acceptance scenarios.

Run with: python3 -I mirror_demo.py
Prints real watermarks, backlog states, changes after files move/delete, and
the read/export/receiver results after a successful expiration.
"""
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import shards
from shards import MirrorBackpressure, Shards


def show(label, value):
    print(f"{label}: {value}")


def scenario_one():
    print("== scenario 1: backpressure waits, then the same ticket publishes ==")
    with TemporaryDirectory() as tmp:
        store = Shards(tmp)
        mirror = store.open_mirror(10, 20, max_pending=4)

        store.seal([(12, "a"), (12, "a")])
        watermark_a = store.watermark
        show("watermark after A", watermark_a)

        ticket_b = store.begin_ingest(3)
        ticket_b.append([(12, "b"), (12, "b"), (12, "b")])
        private_b = ticket_b.finish()
        private_bytes = private_b.read_bytes()

        page = mirror.peek(1)
        show("first page (not acked)", page)
        try:
            ticket_b.publish()
        except MirrorBackpressure as exc:
            show("B publish while full ->", type(exc).__name__)
        show("watermark unchanged", store.watermark)
        show("online read unchanged", store.read(10, 20).rows)
        show("mirror page unchanged", mirror.peek(1))

        mirror.ack(1)
        real_link = shards.os.link

        def failing_link(src, dst):
            if Path(dst).name.startswith("part-"):
                raise OSError("deterministic public-file failure")
            return real_link(src, dst)

        with mock.patch.object(shards.os, "link", failing_link):
            try:
                ticket_b.publish()
            except OSError as exc:
                show("injected publish failure ->", exc)
        show("watermark still", store.watermark)
        show("backlog after failure", mirror.pending_count())

        with mock.patch.object(shards.sqlite3, "connect") as connect:
            public_b = ticket_b.publish()
        show("publish opened sqlite connections", connect.call_count)
        show("public == prepared bytes", public_b.read_bytes() == private_bytes)
        show("watermark after B", store.watermark)
        show("online read [10,20)", store.read(10, 20).rows)
        show("backlog full again", mirror.pending_count())

        outside = store.seal([(40, "out-of-range")])
        show("out-of-range seal published", outside.name)
        show("backlog unchanged by out-of-range seal", mirror.pending_count())
        mirror.close()
        print()


def scenario_two():
    print("== scenario 2: compaction emits nothing; expiration delivers removes ==")
    with TemporaryDirectory() as tmp:
        store = Shards(tmp)
        mirror = store.open_mirror(10, 20, max_pending=4)

        part_a = store.seal([(12, "a"), (12, "a")])
        watermark_a = store.watermark
        mirror.ack(mirror.peek(1)[0][0])  # ack A's first add

        ticket_b = store.begin_ingest(3)
        ticket_b.append([(12, "b"), (12, "b"), (12, "b")])
        ticket_b.finish()
        part_b = ticket_b.publish()

        old_export = store.export(10, 20)
        done = store.compact(
            10, 20, [part_a.name, part_b.name],
            min_retired=2, move_limit=5,
        )
        show("compaction retired", done.retired)
        for name in done.retired:
            os.unlink(Path(tmp) / name)
        show("backlog after compaction (no changes)", mirror.pending_count())

        page = mirror.peek(4)
        show("unacked adds after originals removed",
             [(c[0], c[1], c[2], c[4]) for c in page])

        try:
            store.expire_through(watermark_a, keep_files=1, save_rows=2)
        except MirrorBackpressure as exc:
            show("expire while full ->", type(exc).__name__)
        show("read after refused expiration", store.read(10, 20).rows)

        mirror.ack(3)
        result = store.expire_through(watermark_a, keep_files=1, save_rows=2)
        show("expiration retired/held", (result.retired, result.held))
        show("current read [10,20)", store.read(10, 20).rows)
        show("old fixed export still delivers", old_export.next_page(1024))

        receiver = {}
        removed = []

        def apply(change):
            _seq, op, row_id, _key, value = change
            if op == "add":
                receiver[row_id] = value
            else:
                removed.append(row_id)
                receiver.pop(row_id)

        # Reconstruct from scratch: re-apply the already-acked head prefix,
        # then every still-queued change (applying before acking is allowed).
        for change in ((1, "add", 1, 12, "a"),
                       (2, "add", 2, 12, "a"),
                       (3, "add", 3, 12, "b")):
            apply(change)
        while mirror.pending_count():
            chunk = mirror.peek(1024)
            for change in chunk:
                apply(change)
            mirror.ack(chunk[-1][0])
        show("remove identities (must be A's 1,2 only)", removed)
        show("receiver final", receiver)
        show("matches current read",
             tuple(receiver[k] for k in sorted(receiver))
             == tuple(v for _k, v in store.read(10, 20).rows))
        old_export.close()
        mirror.close()
        print()


def scenario_three():
    print("== scenario 3: add then expire before first peek; fault retry ==")
    with TemporaryDirectory() as tmp:
        store = Shards(tmp)
        mirror = store.open_mirror(10, 20, max_pending=8)
        part = store.seal([(15, "only")])
        watermark = store.watermark

        result = store.expire_through(watermark, keep_files=0, save_rows=0)
        show("retired file", result.retired)
        os.unlink(Path(tmp) / part.name)
        show("original physically exists", part.exists())

        # Deterministic one-shot read failure on the replay payload, injected
        # before the downstream's first peek so nothing has been delivered.
        real_connect = shards.sqlite3.connect
        faults = {"left": 1}

        def faulty_connect(*args, **kwargs):
            if faults["left"] and "replay.sqlite" in str(args[0]):
                faults["left"] -= 1
                raise shards.sqlite3.OperationalError("injected read fault")
            return real_connect(*args, **kwargs)

        with mock.patch.object(shards.sqlite3, "connect", faulty_connect):
            try:
                mirror.peek(10)
            except shards.sqlite3.Error as exc:
                show("first peek read failure ->", type(exc).__name__)
        try:
            mirror.ack(1)
        except ValueError as exc:
            show("ack of undelivered seq rejected ->", str(exc))
        show("backlog intact", mirror.pending_count())

        first_peek = mirror.peek(10)
        show("first peek (add then remove, same identity)", first_peek)
        show("repeat peek returns no capacity",
             (mirror.peek(10) == first_peek, mirror.pending_count()))
        try:
            mirror.ack(99)
        except ValueError as exc:
            show("ahead ack rejected ->", str(exc))
        show("retry peek still complete", mirror.peek(10))

        mirror.ack(2)
        show("mirror-private data released",
             not (Path(tmp) / ".mirror").exists())
        mirror.close()
        print()


if __name__ == "__main__":
    scenario_one()
    scenario_two()
    scenario_three()
