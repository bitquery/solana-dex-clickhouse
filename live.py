"""Keep your ClickHouse table live from the Bitquery stream of Solana DEX trades.

    python3 live.py                                  # the whole market
    python3 live.py --tokens <address>[,<address>]   # a slice that uses far less stream data

Notes go to stderr as JSON lines. Stop it with Ctrl-C; it writes what it holds first.

How it keeps the table whole (each rule was measured, see the README):
- A new subscription replays nothing, and its first seconds are partly delivered. After every
  reconnect and every restart, the time since the last complete second is a "gap". A gap is read
  by query and replaces the table's rows of that time range.
- Gaps are written to a state file before anything else happens, so a kill does not lose them.
- A gap is read one page of at most 60 seconds at a time, each page only when its end is 60 seconds
  old. Before that the API can still be short.
- Rows go to ClickHouse in batches. All ClickHouse and API work runs on one worker thread beside
  the socket, so the socket is always being read and no two writes overlap.
- An insert whose outcome is not known becomes a gap too, so it cannot leave rows doubled.
- It counts the bytes it receives and stops at --max-gb, because stream data is billed."""
import argparse
import asyncio
import concurrent.futures
import fcntl
import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

import websockets

import api
import ch
import fields

MARGIN = timedelta(seconds=5)       # a new subscription: block time can step back by up to 2 seconds between frames
BEFORE_DROP = timedelta(seconds=30) # the last seconds before a drop or a stall can be partly delivered (seen: 7 seconds)
STALL = 5                           # seconds without reading the socket after which frames may have been skipped
SECOND = timedelta(seconds=1)
RETRY_GAP = 60                      # seconds before a failed gap page is tried again; other pages go on meanwhile
EMPTY_TRIES = 3                     # empty API answers for a page that holds stream rows before the answer is accepted
SILENCE_WHOLE_MARKET = 30           # seconds without a frame before the socket is replaced
SILENCE_SLICE = 300                 # a slice can be quiet for a while, and a needless reconnect costs a gap read
API_HOLDS = timedelta(days=29)      # the API keeps 30 days; a gap older than this cannot be read
BAD_FRAMES_LIMIT = 5                # unreadable frames in a row before the consumer stops


def note(event, **more):
    print(json.dumps(dict(time=api.stamp(datetime.now(timezone.utc)), event=event, **more)), file=sys.stderr, flush=True)


def merge(gaps):
    """Time ranges as a sorted list with overlapping and touching ranges joined."""
    out = []
    for since, before in sorted(gaps):
        if out and since <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], before))
        else:
            out.append((since, before))
    return out


class GapLog:
    """Time ranges still to be read by query, kept in a file so they survive a stop or a kill.
    An entry can be open: its end is not known until the next connection has settled."""

    def __init__(self, path, lock=False):
        self.path, self.gaps, self.open_since, self._lock = path, [], None, None
        if lock:
            # One writer per state file. Two consumers on one file would overwrite each other's gaps.
            self._lock = open(path + ".lock", "w")
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self._lock.close()
                raise RuntimeError("another live.py is using the state file %s" % path) from None
        if os.path.exists(path):
            try:
                with open(path) as f:
                    saved = json.load(f)
                self.gaps = merge((fields.block_second(a), fields.block_second(b)) for a, b in saved["gaps"])
                self.open_since = fields.block_second(saved["open_since"]) if saved.get("open_since") else None
            except (OSError, ValueError, TypeError, KeyError) as error:
                raise RuntimeError("the state file %s cannot be read (%s). It may hold gaps that are not filled yet. "
                                   "Move it away only after you have run verify.py over the time it covers." % (path, error))

    def unlock(self):
        if self._lock:
            self._lock.close()      # the lock file stays: removing it would let two processes each lock "it"
            self._lock = None

    def _save(self):
        with open(self.path + ".part", "w") as f:
            json.dump({"gaps": [[api.stamp(a), api.stamp(b)] for a, b in self.gaps],
                       "open_since": api.stamp(self.open_since) if self.open_since else None}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(self.path + ".part", self.path)

    def open(self, since):
        """Rows from `since` on may be missing until a connection settles. Keeps the earliest start."""
        self.open_since = since if self.open_since is None else min(self.open_since, since)
        self._save()

    def forget_open(self):
        self.open_since = None
        self._save()

    def close(self, before):
        """The connection settled: the open entry becomes a gap that ends at `before`."""
        if self.open_since is not None:
            self.gaps = merge(self.gaps + [(self.open_since, max(before, self.open_since + SECOND))])
            self.open_since = None
            self._save()

    def add(self, since, before):
        self.gaps = merge(self.gaps + [(since, before)])
        self._save()

    def filled(self, since, before):
        """[since, before) has been replaced from the API: cut it out of every gap."""
        left = []
        for a, b in self.gaps:
            if a < since:
                left.append((a, min(b, since)))
            if b > before:
                left.append((max(a, before), b))
        self.gaps = merge(g for g in left if g[0] < g[1])
        self._save()

    def drop_before(self, limit):
        """Remove gaps that end before `limit` (the API no longer holds them). Returns what was removed."""
        old = [gap for gap in self.gaps if gap[1] <= limit]
        if old:
            self.gaps = [gap for gap in self.gaps if gap[1] > limit]
            self._save()
        return old

    def next_page(self, now, skip=()):
        """The first page of at most 60 seconds whose end has settled, taking the oldest gap first.
        `skip` holds pages that wait for another try; a gap whose first page waits is passed over."""
        for since, before in self.gaps:
            page = (since, min(before, since + api.PAGE))
            if page[1] <= now - api.SETTLE and page not in skip:
                return page
        return None


class EmptyAnswer(Exception):
    """The API returned no rows for a page in which the table holds rows."""


def resume_point(table_end, now, limit):
    """Where a restart picks up. If the newest block time is recent, the time since then is a gap to
    read by query. If there is none, or it is older than the limit, there is nothing to resume."""
    if table_end is None or now - table_end > limit:
        return None
    return table_end


class Consumer:
    """The rules, with no socket and no thread: it takes frames, hands out one job at a time, and is
    told how each job ended. `gaps` is a GapLog."""

    def __init__(self, gaps, batch_rows=5000, batch_seconds=2.0, buffer_rows=500000):
        self.gaps, self.batch_rows, self.batch_seconds, self.buffer_rows = gaps, batch_rows, batch_seconds, buffer_rows
        self.pending, self.inflight = [], []      # rows waiting, and the batch the worker holds
        self.last_seen = None                     # newest block second seen on a settled connection
        self.keep_from = None                     # on a first connection: rows before this second are not stored
        self.held, self.opened, self.settled = [], None, False
        self.last_batch, self.insert_fails, self.retry_insert_at = 0.0, 0, 0.0
        self.page_retry, self.page_empty = {}, {}  # page -> clock of its next try; page -> empty answers so far
        self.inserted = self.batches = 0

    # -- start and connections -------------------------------------------------
    def start(self, table_end, now, resume_limit):
        """Called once, with the newest block time this slice has in the table. Returns a note for the log."""
        if self.gaps.open_since is not None:               # a run that stopped before its connection settled
            # Rows that waited in memory were never written, so the table can end before the open entry.
            since = self.gaps.open_since if table_end is None else min(self.gaps.open_since, table_end - BEFORE_DROP)
            point = resume_point(since, now, resume_limit)
            if point is None:
                self.gaps.forget_open()
                return dict(event="break_too_long", backfill_since=api.stamp(since),
                            hint="the last run stopped long ago; run backfill.py and load.py from backfill_since")
            self.gaps.open(point)
            self.last_seen = point + BEFORE_DROP
            return dict(event="resuming", after_block_time=api.stamp(point), reason="the last run stopped before it settled")
        point = resume_point(table_end, now, resume_limit)
        if point is not None:
            self.last_seen = point
            self.gaps.open(point - BEFORE_DROP)        # on record now, so a stop before the first subscription keeps it
            return dict(event="resuming", after_block_time=api.stamp(point - BEFORE_DROP), reason="the table's newest row")
        if table_end is not None:
            # The last seconds before a stop can be partly stored, so the backfill starts before them.
            return dict(event="break_too_long", backfill_since=api.stamp(table_end - BEFORE_DROP),
                        hint="the table ends long ago; run backfill.py and load.py from backfill_since")
        return dict(event="empty_table")

    def connected(self, clock):
        """A subscription was accepted. From here until it settles, rows are held, and the gap is on record."""
        self.held, self.opened, self.settled = [], clock, False
        if self.last_seen is not None:
            self.gaps.open(self.last_seen - BEFORE_DROP)

    def disconnected(self):
        """The socket closed. Rows held before settling are dropped: the gap entry covers them."""
        self.held = []

    # -- frames ------------------------------------------------------------------
    def rows(self, mapped, clock):
        """Rows of one frame. Returns a note when the connection settles, else None."""
        if not mapped:
            return None
        if self.settled:
            self._take(mapped)
            return None
        self.held += mapped
        if clock - self.opened < MARGIN.total_seconds():
            return None
        self.settled, held, self.held = True, self.held, []
        # Whole seconds start a margin after the NEWEST block time seen so far. The first rows of a
        # subscription can be several seconds older than the subscription itself, so the lowest
        # block time says nothing about which seconds were in flight when it began.
        complete_from = max(row["Block_Time"] for row in held) + MARGIN
        if self.last_seen is None:
            # A first connection on an empty table: the table starts at a whole second, and history is
            # loaded up to a time after it.
            self.keep_from = complete_from
            self.last_seen = complete_from
            self._take(held)
            return dict(event="complete_from", block_time=api.stamp(complete_from),
                        hint="rows before this time are not stored; backfill history up to at least a minute after it")
        since = self.gaps.open_since
        self.gaps.close(complete_from + SECOND)
        self._take(held)
        return dict(event="gap_found", since=api.stamp(since), before=api.stamp(complete_from + SECOND))

    def _take(self, mapped):
        if self.keep_from is not None:
            mapped = [row for row in mapped if row["Block_Time"] >= self.keep_from]
        if not mapped:
            return
        self.pending += mapped
        newest = max(row["Block_Time"] for row in mapped)
        self.last_seen = newest if self.last_seen is None else max(self.last_seen, newest)
        if len(self.pending) + len(self.inflight) > self.buffer_rows:
            raise RuntimeError("%d rows are waiting and ClickHouse does not take them" % (len(self.pending) + len(self.inflight)))

    # -- jobs --------------------------------------------------------------------
    def next_job(self, clock, now, force=False, inserts_only=False):
        """One job for the worker, or None. Inserts go first, so a gap is never replaced while older
        rows of its range still wait."""
        if self.inflight:
            return None
        if self.pending and clock >= self.retry_insert_at and (
                force or len(self.pending) >= self.batch_rows or clock - self.last_batch >= self.batch_seconds):
            self.inflight, self.pending, self.last_batch = self.pending[:self.batch_rows], self.pending[self.batch_rows:], clock
            return ("insert", self.inflight)
        if inserts_only:
            return None
        waiting = {page for page, at in self.page_retry.items() if clock < at}
        page = self.gaps.next_page(now, waiting)
        # A page is replaced only when no waiting row belongs to it: those rows must be in the table first.
        if page and all(row["Block_Time"] >= page[1] for row in self.pending):
            return ("gap", page, self.page_empty.get(page, 0) >= EMPTY_TRIES)
        return None

    def job_done(self, job, error, clock, result=None):
        """How a job ended. Returns a note for the log, or None."""
        if job[0] == "insert":
            batch, self.inflight = self.inflight, []
            if error is None:
                self.inserted, self.batches, self.insert_fails = self.inserted + len(batch), self.batches + 1, 0
                return None
            # The batch may or may not be in the table. Send it again, and put its time range on the
            # gap list: the read by query then replaces whatever is there, doubled or not.
            self.pending = batch + self.pending
            times = [row["Block_Time"] for row in batch]
            self.gaps.add(min(times), max(times) + SECOND)
            self.insert_fails += 1
            self.retry_insert_at = clock + min(30, 2 ** self.insert_fails)
            return dict(event="insert_failed", waiting=len(self.pending), retry_in=min(30, 2 ** self.insert_fails), error=str(error)[:200])
        page = job[1]
        if error is None:
            self.gaps.filled(*page)
            self.page_retry.pop(page, None)
            self.page_empty.pop(page, None)
            if isinstance(result, tuple):       # the API's empty answer was taken and stream rows were removed
                return dict(event="empty_answer_accepted", since=api.stamp(page[0]), before=api.stamp(page[1]), rows_removed=result[1])
            return dict(event="gap_filled", since=api.stamp(page[0]), before=api.stamp(page[1]), rows=result)
        if isinstance(error, EmptyAnswer):
            self.page_empty[page] = self.page_empty.get(page, 0) + 1
        self.page_retry[page] = clock + RETRY_GAP
        return dict(event="gap_read_failed", since=api.stamp(page[0]), retry_in=RETRY_GAP, error=str(error)[:200])

    def idle(self):
        return not self.pending and not self.inflight and not self.gaps.gaps


def do_job(job, slice_):
    """Runs on the worker thread: the only place that talks to ClickHouse and the API after the start."""
    if job[0] == "insert":
        ch.insert(job[1], "stream")
        return None
    (since, before), accept_empty = job[1], job[2]
    mapped = [fields.map_row(row) for row in api.read_window(since, before, fields.selection(), **slice_)]
    if not mapped and not accept_empty and ch.count_range(since, before, slice_):
        # The table has stream rows for this page and the API says there are none. Ask again later;
        # after EMPTY_TRIES such answers, at least a minute apart, the API's answer is taken.
        raise EmptyAnswer("the API returned no rows for a page the stream delivered rows in")
    removed = ch.count_range(since, before, slice_) if not mapped else 0
    ch.replace_range(since, before, mapped, "gap", slice_)
    return ("removed", removed) if removed else len(mapped)


async def run(args, slice_):
    sliced = bool(slice_["family"] or slice_["tokens"])
    silence = args.silence or (SILENCE_SLICE if sliced else SILENCE_WHOLE_MARKET)
    selection = fields.selection()
    probe_before = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=5)
    api.post("{ Trading { Trades(limit:{count:1} where:{%s}) { %s } } }"
             % (api.where(probe_before - timedelta(seconds=5), probe_before, **slice_), selection))   # stops here if a field is gone
    ch.create_table()
    consumer = Consumer(GapLog(args.state, lock=True), args.batch_rows, args.batch_seconds, args.buffer_rows)
    note(**consumer.start(ch.max_block_time(slice_), datetime.now(timezone.utc), timedelta(hours=args.resume_hours)))
    old = consumer.gaps.drop_before(datetime.now(timezone.utc) - API_HOLDS)
    if old:
        # The API no longer has these seconds, so they cannot be read again. The stream rows stay as they are.
        note("gaps_too_old", dropped=[[api.stamp(a), api.stamp(b)] for a, b in old],
             hint="these time ranges may be incomplete and can no longer be checked against the API")
    if consumer.gaps.gaps:
        note("gaps_from_last_run", count=len(consumer.gaps.gaps))

    loop, stop, signals = asyncio.get_running_loop(), asyncio.Event(), []

    def on_signal():
        signals.append(time.monotonic())
        stop.set()
    for name in ("SIGINT", "SIGTERM"):
        loop.add_signal_handler(getattr(signal, name), on_signal)
    worker = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    budget, received, frames, started = args.max_gb * 1e9, 0, 0, time.monotonic()
    running = None                                   # (job, future) while the worker is busy

    def turn(force=False, hand_out=True, inserts_only=False):
        """Collect a finished job and hand out the next one. Returns the note of the finished job, if any."""
        nonlocal running
        message = None
        if running and running[1].done():
            job, future = running
            running = None
            error = future.exception()
            if isinstance(error, api.AccessRefused):
                raise error
            message = consumer.job_done(job, error, time.monotonic(), None if error else future.result())
            if message:
                note(**message)
        if running is None and hand_out:
            job = consumer.next_job(time.monotonic(), datetime.now(timezone.utc), force, inserts_only)
            if job:
                running = (job, loop.run_in_executor(worker, do_job, job, slice_))
        return message

    def planned_stop():
        return stop.is_set() or (args.seconds and time.monotonic() - started >= args.seconds) or received > budget

    failures, bad_frames, dropped = 0, 0, False        # failures: connections in a row with no usable frame
    while not planned_stop():
        try:
            async with websockets.connect(api.WS_URL, subprotocols=["graphql-transport-ws"], max_size=None,
                                          additional_headers={"Authorization": "Bearer " + api.token()}) as ws:
                await ws.send(json.dumps({"type": "connection_init"}))
                ack = json.loads(await asyncio.wait_for(ws.recv(), 20))
                if ack.get("type") != "connection_ack":
                    raise RuntimeError("the stream did not accept the connection: " + json.dumps(ack)[:300])
                await ws.send(json.dumps({"id": "trades", "type": "subscribe",
                                          "payload": {"query": api.subscription(selection, **slice_)}}))
                consumer.connected(time.monotonic())
                note("subscribed")
                last_frame, last_read = time.monotonic(), time.time()
                while not planned_stop():
                    if args.drop_after and not dropped and time.monotonic() - started >= args.drop_after:
                        dropped = True
                        raise ConnectionError("socket closed on purpose (--drop-after)")
                    try:
                        raw = await asyncio.wait_for(ws.recv(), 1)
                    except asyncio.TimeoutError:
                        raw = None
                        if time.monotonic() - last_frame > silence:
                            raise ConnectionError("no frame for %d seconds" % silence)
                    paused, last_read = time.time() - last_read, time.time()
                    if paused > STALL:
                        # The process did not read for a while (a sleeping laptop, a frozen process). The
                        # server may have skipped frames meanwhile, so what follows cannot be trusted.
                        raise ConnectionError("the socket was not read for %d seconds" % paused)
                    if raw is not None:
                        try:
                            frame = json.loads(raw)
                            kind = frame.get("type")
                            mapped = None
                            if kind == "next" and not frame["payload"].get("errors"):
                                mapped = [fields.map_row(row) for row in frame["payload"]["data"]["Trading"]["Trades"]]
                        except (ValueError, KeyError, TypeError, AttributeError) as error:
                            bad_frames += 1
                            if bad_frames >= BAD_FRAMES_LIMIT:
                                raise RuntimeError("%d frames in a row could not be read; the last problem was %s" % (bad_frames, error))
                            raise ConnectionError("a frame could not be read: %s" % error)
                        if kind == "ping":
                            await ws.send(json.dumps({"type": "pong"}))
                            if sliced:                  # on a quiet slice a ping is the only sign of life
                                last_frame = time.monotonic()
                        elif mapped is not None:
                            last_frame, bad_frames, failures = time.monotonic(), 0, 0
                            received, frames = received + len(raw.encode() if isinstance(raw, str) else raw), frames + 1
                            message = consumer.rows(mapped, time.monotonic())
                            if message:
                                note(**message)
                        elif kind in ("error", "complete", "next"):
                            # The server refused or ended the subscription. A new socket would get the same answer.
                            raise RuntimeError("the stream stopped the subscription: " + json.dumps(frame)[:300])
                    turn(inserts_only=stop.is_set())    # after a signal no new gap page is started
        except (api.AccessRefused, RuntimeError):
            raise
        except websockets.InvalidStatus as error:
            if error.response.status_code in (401, 403):
                raise api.AccessRefused("Bitquery refused the access token on the stream (HTTP %d)." % error.response.status_code)
            note("reconnecting", reason="HTTP %d" % error.response.status_code)
        except Exception as error:          # boundary: a closed socket or one unreadable frame must not end the consumer
            note("reconnecting", reason="%s: %s" % (type(error).__name__, str(error)[:200]))
        consumer.disconnected()
        if not planned_stop():
            # Keep trying for as long as it takes: a network break must not end the consumer. The pause
            # grows to 30 seconds while connections keep failing, and a signal ends it at once.
            failures += 1
            try:
                await asyncio.wait_for(stop.wait(), min(30, 2 ** (failures - 1)))
            except asyncio.TimeoutError:
                pass

    # A planned stop. The socket is closed. Write what is held, then read the gaps that can be read.
    note("stopping", reason="signal" if stop.is_set() else ("byte budget" if received > budget else "time"), bytes=received)
    # After a signal only the rows are written; gaps stay in the state file for the next start. A second
    # signal ends the wait for a job that is still running.
    waited, give_up = False, time.monotonic() + 300
    while (not consumer.idle() or running) and time.monotonic() < give_up and len(signals) < 2:
        message = turn(force=True, inserts_only=stop.is_set())
        if message and message["event"] == "insert_failed":
            break                            # ClickHouse does not take the rows; they are counted below
        if running:
            await asyncio.wait([running[1]], timeout=1)
            continue
        if stop.is_set():
            break
        if not waited:
            waited = True
            note("waiting_for_gaps", count=len(consumer.gaps.gaps))
        await asyncio.sleep(1)
    while running and not running[1].done() and time.monotonic() < give_up and len(signals) < 2:
        await asyncio.wait([running[1]], timeout=1)
    abandoned = False
    if running and running[1].done():
        turn(hand_out=False)
    elif running:
        # The job did not end in time. Its outcome is not known: an insert goes back to the waiting rows
        # and its seconds go on the gap list, so the next start reads them from the API.
        abandoned = True
        message = consumer.job_done(running[0], RuntimeError("stopped before the job ended"), time.monotonic())
        if message:
            note(**message)
    worker.shutdown(wait=False, cancel_futures=True)
    consumer.gaps.unlock()
    note("done", inserted=consumer.inserted, batches=consumer.batches, frames=frames, bytes=received,
         rows_not_written=len(consumer.pending), gaps_left_in_state_file=len(consumer.gaps.gaps) + (consumer.gaps.open_since is not None))
    code = 1 if consumer.pending or abandoned else 0
    if abandoned:
        hard_exit(code)                  # the worker thread is still inside a call; do not wait for it
    return code


def hard_exit(code):
    sys.stderr.flush()
    os._exit(code)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--family", help="one DEX protocol family, e.g. Pumpswap")
    parser.add_argument("--tokens", help="comma-separated token addresses")
    parser.add_argument("--max-gb", type=float, default=1.0, help="stop after this many GB received (default 1)")
    parser.add_argument("--batch-rows", type=int, default=5000)
    parser.add_argument("--batch-seconds", type=float, default=2.0)
    parser.add_argument("--buffer-rows", type=int, default=500000, help="rows held while ClickHouse is down, then stop")
    parser.add_argument("--resume-hours", type=float, default=1,
                        help="on start, read by query the time since the table's newest row if it is at most this old (default 1). "
                             "For a longer break run backfill.py")
    parser.add_argument("--silence", type=float, help="seconds without a frame before reconnecting (default 30, or 300 for a slice)")
    parser.add_argument("--state", help="file that remembers gaps not yet read (default gaps-<table>-<slice>.json)")
    parser.add_argument("--seconds", type=float, help=argparse.SUPPRESS)       # test hook: stop after this many seconds
    parser.add_argument("--drop-after", type=float, help=argparse.SUPPRESS)    # test hook: close the socket once
    args = parser.parse_args()
    try:
        slice_ = fields.parse_slice(args.family, args.tokens)
    except ValueError as error:
        parser.error(str(error))
    args.state = args.state or "gaps-%s-%s.json" % (ch.TABLE, fields.slice_name(slice_))
    try:
        sys.exit(asyncio.run(run(args, slice_)))
    except api.AccessRefused as error:
        sys.exit(str(error))
    except (RuntimeError, ch.Unreachable) as error:
        sys.exit("stopped: %s" % error)
    except KeyboardInterrupt:
        sys.exit("stopped before the stream started")


if __name__ == "__main__":
    main()
