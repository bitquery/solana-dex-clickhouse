"""Tests of the live consumer's rules. No socket, no ClickHouse: `Consumer` takes rows and a clock,
and `Harness` plays the worker and the table."""
import os
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone

import api
import ch
import fields
import live
import verify

T0 = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)


def at(seconds):
    return T0 + timedelta(seconds=seconds)


def row(second, n=1, index=0):
    return {"Block_Time": at(second), "TransactionHeader_Hash": "h%d" % n, "TradeIndex": index}


def state_file(case):
    folder = tempfile.mkdtemp()
    case.addCleanup(lambda: [os.remove(os.path.join(folder, f)) for f in os.listdir(folder)] and os.rmdir(folder))
    return os.path.join(folder, "gaps.json")


class Harness:
    """A table as a list of rows, an API as a list of rows, and the worker's two jobs."""

    def __init__(self, case, chain=()):
        self.path = state_file(case)
        self.table, self.chain, self.fail_inserts, self.insert_lands = [], list(chain), 0, True
        self.new_consumer()

    def new_consumer(self, **settings):
        self.consumer = live.Consumer(live.GapLog(self.path), **settings)
        return self.consumer

    def work(self, clock, now, force=False, inserts_only=False):
        """Run jobs until none is handed out. Returns the notes."""
        notes = []
        while True:
            job = self.consumer.next_job(clock, now, force, inserts_only)
            if job is None:
                return notes
            error = result = None
            if job[0] == "insert":
                if self.fail_inserts:
                    self.fail_inserts -= 1
                    if self.insert_lands:
                        self.table += job[1]          # it went in, and the reply was lost
                    error = RuntimeError("no reply")
                else:
                    self.table += job[1]
            else:
                (since, before), accept_empty = job[1], job[2]
                fresh = [r for r in self.chain if since <= r["Block_Time"] < before]
                local = [r for r in self.table if since <= r["Block_Time"] < before]
                if not fresh and local and not accept_empty:
                    error = live.EmptyAnswer("empty")
                else:
                    self.table = [r for r in self.table if not since <= r["Block_Time"] < before] + fresh
                    result = len(fresh)
            note = self.consumer.job_done(job, error, clock, result)
            if note:
                notes.append(note)
            if error and job[0] == "insert":
                return notes

    def keys(self):
        return Counter(fields.key_of(r) for r in self.table)


class MergeTest(unittest.TestCase):
    def test_overlapping_and_touching_ranges_join(self):
        got = live.merge([(at(50), at(60)), (at(0), at(10)), (at(10), at(20)), (at(15), at(30))])
        self.assertEqual(got, [(at(0), at(30)), (at(50), at(60))])


class GapLogTest(unittest.TestCase):
    def test_gaps_and_the_open_entry_survive_a_new_process(self):
        path = state_file(self)
        log = live.GapLog(path)
        log.add(at(0), at(30))
        log.open(at(100))
        again = live.GapLog(path)
        self.assertEqual((again.gaps, again.open_since), ([(at(0), at(30))], at(100)))

    def test_the_open_entry_keeps_its_earliest_start_and_closes_into_a_gap(self):
        log = live.GapLog(state_file(self))
        log.open(at(100)); log.open(at(90)); log.open(at(120))
        log.close(at(130))
        self.assertEqual((log.gaps, log.open_since), ([(at(90), at(130))], None))

    def test_a_filled_page_is_cut_out_of_its_gap(self):
        log = live.GapLog(state_file(self))
        log.add(at(0), at(200))
        log.filled(at(0), at(60))
        self.assertEqual(log.gaps, [(at(60), at(200))])
        log.filled(at(100), at(120))
        self.assertEqual(log.gaps, [(at(60), at(100)), (at(120), at(200))])

    def test_pages_are_at_most_sixty_seconds_and_wait_until_they_settle(self):
        log = live.GapLog(state_file(self))
        log.add(at(0), at(200))
        self.assertIsNone(log.next_page(at(119)))                       # the page ends at 60 s and needs 60 s more
        self.assertEqual(log.next_page(at(120)), (at(0), at(60)))

    def test_a_broken_state_file_stops_the_start(self):
        path = state_file(self)
        with open(path, "w") as f:
            f.write("not json")
        with self.assertRaises(RuntimeError):
            live.GapLog(path)

    def test_two_processes_cannot_share_one_state_file(self):
        path = state_file(self)
        first = live.GapLog(path, lock=True)
        with self.assertRaises(RuntimeError):
            live.GapLog(path, lock=True)
        first.unlock()
        live.GapLog(path, lock=True).unlock()

    def test_no_state_file_means_no_gaps(self):
        log = live.GapLog(state_file(self))
        self.assertEqual((log.gaps, log.open_since), ([], None))


class StartTest(unittest.TestCase):
    HOUR = timedelta(hours=1)

    def test_resume_point(self):
        self.assertEqual(live.resume_point(at(0), at(3000), self.HOUR), at(0))
        self.assertIsNone(live.resume_point(None, at(0), self.HOUR))
        self.assertIsNone(live.resume_point(at(0), at(3601), self.HOUR))

    def test_an_empty_table_starts_fresh(self):
        c = Harness(self).consumer
        self.assertEqual(c.start(None, at(0), self.HOUR), {"event": "empty_table"})
        self.assertIsNone(c.last_seen)

    def test_a_recent_table_end_is_resumed_thirty_seconds_back(self):
        c = Harness(self).consumer
        note = c.start(at(100), at(200), self.HOUR)
        self.assertEqual((note["event"], note["after_block_time"]), ("resuming", api.stamp(at(70))))
        c.connected(0.0)
        self.assertEqual(c.gaps.open_since, at(70))

    def test_an_old_table_end_names_where_the_backfill_must_start(self):
        c = Harness(self).consumer
        note = c.start(at(100), at(100) + timedelta(hours=2), self.HOUR)
        self.assertEqual((note["event"], note["backfill_since"]), ("break_too_long", api.stamp(at(70))))   # before the partly stored seconds
        self.assertIsNone(c.last_seen)

    def test_an_old_open_entry_is_not_resumed_and_names_the_backfill_start(self):
        h = Harness(self)
        h.consumer.gaps.open(at(50))
        c = h.new_consumer()
        note = c.start(at(60), at(50) + timedelta(days=14), self.HOUR)
        self.assertEqual((note["event"], note["backfill_since"]), ("break_too_long", api.stamp(at(30))))   # 30 s before the table end
        self.assertIsNone(c.gaps.open_since)
        self.assertIsNone(live.GapLog(h.path).open_since)                 # and it is gone from the file


class RestartAfterUnwrittenRowsTest(unittest.TestCase):
    """ClickHouse is down and rows wait in memory; the socket drops and a new subscription is accepted;
    the process dies before it settles. The table ends long before the open entry of the state file."""

    def crashed_state(self):
        path = state_file(self)
        c = live.Consumer(live.GapLog(path))
        c.start(None, at(0), timedelta(hours=1))
        c.connected(0.0)
        c.rows([row(1)], 1.0)
        c.rows([row(5, 2)], 5.0)
        c.rows([row(20, 3)], 6.0)
        c.job_done(c.next_job(8.0, at(21)), None, 8.0)                      # the table ends at 20 s
        clock = 9.0
        for second in range(21, 200):                                       # ClickHouse is down
            c.rows([row(second, 1000 * second + i) for i in range(400)], clock)
            job = c.next_job(clock, at(second))
            if job:
                c.job_done(job, ch.Unreachable("down"), clock)
            clock += 1.0
        c.disconnected()
        c.connected(clock)                                                  # open entry: newest row seen - 30 s
        return path

    def test_the_restart_reads_from_the_table_end_when_it_is_earlier_than_the_open_entry(self):
        path = self.crashed_state()
        c = live.Consumer(live.GapLog(path))
        note = c.start(at(20), at(205), timedelta(hours=1))
        self.assertEqual(note["event"], "resuming")
        c.connected(0.0)
        c.rows([row(210, 5)], 1.0)
        c.rows([row(214, 6)], 5.0)
        every = live.merge(c.gaps.gaps)
        lost = [s for s in range(21, 200) if not any(a <= at(s) < b for a, b in every)]
        self.assertEqual(lost, [])

    def test_a_long_break_names_a_backfill_start_before_the_table_end(self):
        path = self.crashed_state()
        c = live.Consumer(live.GapLog(path))
        note = c.start(at(20), at(205) + timedelta(hours=2), timedelta(hours=1))
        self.assertEqual(note["event"], "break_too_long")
        self.assertLessEqual(fields.block_second(note["backfill_since"]), at(20))


class OldGapTest(unittest.TestCase):
    def test_an_accepted_empty_answer_says_how_many_rows_it_removed(self):
        c = live.Consumer(live.GapLog(state_file(self)))
        c.gaps.add(at(0), at(60))
        note = c.job_done(("gap", (at(0), at(60)), True), None, 0.0, ("removed", 7))
        self.assertEqual((note["event"], note["rows_removed"]), ("empty_answer_accepted", 7))
        self.assertEqual(c.gaps.gaps, [])

    def test_gaps_the_api_no_longer_holds_are_dropped_and_returned(self):
        log = live.GapLog(state_file(self))
        log.add(at(0), at(60))
        log.add(at(86400 * 40), at(86400 * 40 + 60))
        dropped = log.drop_before(at(86400 * 30))
        self.assertEqual(dropped, [(at(0), at(60))])
        self.assertEqual(log.gaps, [(at(86400 * 40), at(86400 * 40 + 60))])


class FirstConnectionTest(unittest.TestCase):
    def test_whole_seconds_start_a_margin_after_the_newest_row_held(self):
        h = Harness(self)
        c = h.consumer
        c.start(None, at(0), timedelta(hours=1))
        c.connected(clock=100.0)
        self.assertIsNone(c.rows([row(6, 1), row(12, 2)], clock=101.0))      # the first row is 6 s older than the rest
        note = c.rows([row(14, 3)], clock=105.0)
        self.assertEqual((note["event"], note["block_time"]), ("complete_from", api.stamp(at(19))))   # 14 s + 5 s, not 6 s + 5 s
        c.rows([row(18, 4), row(19, 5), row(25, 6)], clock=106.0)            # 18 s arrives after settling and is still not stored
        h.work(clock=110.0, now=at(30), force=True)
        self.assertEqual(sorted(r["Block_Time"] for r in h.table), [at(19), at(25)])
        self.assertEqual((c.gaps.gaps, c.gaps.open_since), ([], None))

    def test_settling_with_only_partial_seconds_stores_nothing_and_does_not_fail(self):
        h = Harness(self)
        c = h.consumer
        c.start(None, at(0), timedelta(hours=1))
        c.connected(100.0)
        c.rows([row(10)], 101.0)
        self.assertEqual(c.rows([row(12, 2)], 105.0)["event"], "complete_from")
        self.assertEqual(c.pending, [])
        self.assertEqual(c.last_seen, at(17))

    def test_a_stop_before_settling_stores_nothing_and_leaves_no_hole(self):
        h = Harness(self)
        c = h.consumer
        c.start(None, at(0), timedelta(hours=1))
        c.connected(100.0)
        c.rows([row(10)], 101.0)
        c.disconnected()
        h.work(110.0, at(30), force=True)
        self.assertEqual(h.table, [])
        self.assertEqual(h.new_consumer().start(None, at(40), timedelta(hours=1))["event"], "empty_table")


def settled(h, clock=100.0):
    """A consumer whose first connection settled at 15 s (rows at 4 s and 10 s held, complete from 15 s)."""
    c = h.consumer
    c.start(None, at(0), timedelta(hours=1))
    c.connected(clock)
    c.rows([row(4)], clock + 1)
    c.rows([row(10, 2)], clock + 5)
    return c


class ReconnectTest(unittest.TestCase):
    def test_a_reconnect_records_a_gap_from_thirty_seconds_back_to_past_the_new_whole_second(self):
        h = Harness(self)
        c = settled(h)
        c.rows([row(100, 3)], 190.0)
        c.disconnected()
        c.connected(200.0)
        self.assertEqual(c.gaps.open_since, at(70))                      # on record before any new frame
        c.rows([row(126, 4), row(130, 5)], 201.0)
        note = c.rows([row(133, 6)], 205.0)
        self.assertEqual((note["event"], note["since"], note["before"]), ("gap_found", api.stamp(at(70)), api.stamp(at(139))))
        self.assertEqual((c.gaps.gaps, c.gaps.open_since), ([(at(70), at(139))], None))

    def test_a_kill_before_the_new_connection_settles_is_resumed_from_the_state_file(self):
        h = Harness(self)
        c = settled(h)
        c.rows([row(100, 3)], 190.0)
        h.work(191.0, at(101), force=True)
        c.disconnected()
        c.connected(200.0)
        c.rows([row(130, 4)], 201.0)                                     # killed here: nothing more is written
        c2 = h.new_consumer()
        self.assertEqual(c2.start(table_end=at(100), now=at(140), resume_limit=timedelta(hours=1))["event"], "resuming")
        c2.connected(300.0)
        c2.rows([row(150, 5)], 301.0)
        c2.rows([row(153, 6)], 305.0)
        self.assertEqual(c2.gaps.gaps, [(at(70), at(159))])              # from before the first drop to past the new whole second

    def test_the_gap_is_replaced_from_the_api_and_a_key_returned_twice_stays_twice(self):
        chain = [row(96, 3), row(110, 7), row(129, 7), row(131, 4), row(133, 5)]      # key h7 at two block times, 19 s apart
        h = Harness(self, chain)
        c = settled(h)
        c.rows([row(96, 3), row(100, 3)], 190.0)                          # h3 at 100 s is not on the chain: a partial row
        c.disconnected()
        c.connected(200.0)
        c.rows([row(131, 4)], 201.0)
        c.rows([row(133, 5)], 205.0)
        h.work(206.0, at(140), force=True)                                # rows are written; the gap has not settled
        self.assertEqual(c.gaps.gaps, [(at(70), at(139))])
        self.assertEqual(h.work(300.0, at(130 + 59)), [])                  # the first page ends at 130 s: not yet 60 seconds old
        notes = h.work(300.0, at(139 + 60))
        self.assertEqual([n["event"] for n in notes], ["gap_filled", "gap_filled"])
        in_gap = Counter(fields.key_of(r) for r in h.table if at(70) <= r["Block_Time"] < at(139))
        self.assertEqual(in_gap, Counter({("h3", 0): 1, ("h7", 0): 2, ("h4", 0): 1, ("h5", 0): 1}))
        self.assertEqual(c.gaps.gaps, [])

    def test_a_long_gap_is_read_one_page_at_a_time(self):
        h = Harness(self, [row(s, 1000 + s) for s in range(0, 400, 7)])
        c = h.consumer
        c.gaps.add(at(0), at(400))
        notes = h.work(10.0, at(1000))
        self.assertEqual([(n["since"], n["before"]) for n in notes][:2],
                         [(api.stamp(at(0)), api.stamp(at(60))), (api.stamp(at(60)), api.stamp(at(120)))])
        self.assertEqual(len(notes), 7)
        self.assertEqual(c.gaps.gaps, [])


class JobOrderTest(unittest.TestCase):
    def consumer(self, **settings):
        h = Harness(self)
        h.new_consumer(**settings)
        c = settled(h, clock=0.0)
        c.rows([row(20, 9)], 6.0)                                         # one stored row waits
        return h, c

    def test_rows_wait_for_a_batch_and_a_batch_has_a_size_limit(self):
        h, c = self.consumer(batch_rows=3, batch_seconds=999)
        self.assertIsNone(c.next_job(6.0, at(30)))
        c.rows([row(21, n) for n in range(10, 15)], 6.0)                  # six rows wait now
        kind, batch = c.next_job(6.0, at(30))
        self.assertEqual((kind, len(batch), len(c.pending)), ("insert", 3, 3))
        self.assertIsNone(c.next_job(6.0, at(30)))                        # one job at a time

    def test_a_gap_page_is_not_replaced_while_a_waiting_row_belongs_to_it(self):
        h, c = self.consumer(batch_rows=999, batch_seconds=999)
        c.gaps.add(at(0), at(30))
        self.assertIsNone(c.next_job(6.0, at(200)))                       # the row of 20 s still waits
        job = c.next_job(6.0, at(200), force=True)
        self.assertEqual(job[0], "insert")
        c.job_done(job, None, 6.0)
        self.assertEqual(c.next_job(6.0, at(200)), ("gap", (at(0), at(30)), False))

    def test_newer_waiting_rows_do_not_hold_back_an_old_gap(self):
        h, c = self.consumer(batch_rows=999, batch_seconds=999)
        c.job_done(c.next_job(6.0, at(200), force=True), None, 6.0)
        c.gaps.add(at(0), at(30))
        c.rows([row(500, 9)], 7.0)
        self.assertEqual(c.next_job(7.0, at(600))[:2], ("gap", (at(0), at(30))))

    def test_after_a_signal_only_rows_are_written(self):
        h, c = self.consumer(batch_rows=999, batch_seconds=999)
        c.gaps.add(at(0), at(30))
        job = c.next_job(6.0, at(200), force=True, inserts_only=True)
        self.assertEqual(job[0], "insert")
        c.job_done(job, None, 6.0)
        self.assertIsNone(c.next_job(6.0, at(200), force=True, inserts_only=True))
        self.assertEqual(c.gaps.gaps, [(at(0), at(30))])                  # still in the file for the next start

    def test_a_failed_gap_page_waits_while_other_pages_go_on(self):
        h, c = self.consumer()
        c.job_done(c.next_job(6.0, at(200), force=True), None, 6.0)
        c.gaps.add(at(0), at(30))
        c.gaps.add(at(100), at(120))
        job = c.next_job(10.0, at(500))
        self.assertEqual(job[1], (at(0), at(30)))
        self.assertEqual(c.job_done(job, RuntimeError("HTTP 500"), 10.0)["event"], "gap_read_failed")
        self.assertEqual(c.next_job(11.0, at(500))[1], (at(100), at(120)))          # the later gap is not blocked
        c.job_done(("gap", (at(100), at(120)), False), None, 11.0, 0)
        self.assertIsNone(c.next_job(10.0 + live.RETRY_GAP - 1, at(500)))
        self.assertEqual(c.next_job(10.0 + live.RETRY_GAP, at(500))[1], (at(0), at(30)))
        self.assertEqual(c.gaps.gaps, [(at(0), at(30))])                  # still on record

    def test_it_stops_when_too_many_rows_wait(self):
        h, c = self.consumer(buffer_rows=3)
        with self.assertRaises(RuntimeError):
            c.rows([row(30, n) for n in range(10, 14)], 7.0)


class EmptyAnswerTest(unittest.TestCase):
    def test_an_empty_answer_is_taken_only_after_three_tries_a_minute_apart(self):
        h = Harness(self, chain=[])                                       # the API holds nothing for this slice
        c = settled(h, clock=0.0)
        h.table.append(row(20, 9))                                        # a stream row the API does not list
        c.gaps.add(at(0), at(30))
        clock, events = 10.0, []
        for attempt in range(5):
            events += [n["event"] for n in h.work(clock, at(500))]
            clock += live.RETRY_GAP
        self.assertEqual(events, ["gap_read_failed"] * live.EMPTY_TRIES + ["gap_filled"])
        self.assertEqual(h.table, [])
        self.assertEqual(c.gaps.gaps, [])


class InsertFailureTest(unittest.TestCase):
    def run_case(self, lands):
        chain = [row(20, 1), row(21, 2), row(40, 3)]
        h = Harness(self, chain)
        h.insert_lands, h.fail_inserts = lands, 1
        c = settled(h, clock=0.0)                                         # complete from 15 s
        c.rows([row(20, 1), row(21, 2)], 5.5)
        notes = h.work(6.0, at(22), force=True)
        self.assertEqual((notes[0]["event"], notes[0]["retry_in"]), ("insert_failed", 2))
        self.assertEqual(c.gaps.gaps, [(at(20), at(22))])                 # the batch's seconds go on the gap list
        self.assertEqual(h.work(7.0, at(23), force=True), [])             # too early: the insert waits 2 s
        h.work(8.5, at(24), force=True)                                   # the batch is sent again
        c.rows([row(40, 3)], 9.0)
        h.work(200.0, at(300), force=True)
        return h

    def test_an_insert_that_went_in_but_lost_its_reply_does_not_leave_rows_doubled(self):
        self.assertEqual(self.run_case(lands=True).keys(), Counter({("h1", 0): 1, ("h2", 0): 1, ("h3", 0): 1}))

    def test_an_insert_that_never_went_in_is_sent_again(self):
        self.assertEqual(self.run_case(lands=False).keys(), Counter({("h1", 0): 1, ("h2", 0): 1, ("h3", 0): 1}))


class DoJobTest(unittest.TestCase):
    def patch(self, **names):
        for name, value in names.items():
            module, attribute = name.split("__")
            target = {"api": api, "ch": ch}[module]
            self.addCleanup(setattr, target, attribute, getattr(target, attribute))
            setattr(target, attribute, value)

    def setUp(self):
        self.calls = []
        self.patch(api__read_window=lambda since, before, selection, **slice_: [],
                   ch__replace_range=lambda since, before, mapped, source, slice_=None: self.calls.append((since, before, mapped, source, slice_)))

    def test_an_empty_api_answer_does_not_delete_rows_the_stream_delivered(self):
        self.patch(ch__count_range=lambda since, before, slice_=None: 7)
        with self.assertRaises(live.EmptyAnswer):
            live.do_job(("gap", (at(0), at(60)), False), fields.parse_slice())
        self.assertEqual(self.calls, [])

    def test_the_empty_answer_is_taken_when_the_consumer_says_so(self):
        self.patch(ch__count_range=lambda since, before, slice_=None: 7)
        self.assertEqual(live.do_job(("gap", (at(0), at(60)), True), fields.parse_slice()), ("removed", 7))
        self.assertEqual(len(self.calls), 1)

    def test_a_quiet_slice_page_is_filled_with_nothing(self):
        self.patch(ch__count_range=lambda since, before, slice_=None: 0)
        slice_ = fields.parse_slice(tokens="JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN")
        self.assertEqual(live.do_job(("gap", (at(0), at(60)), False), slice_), 0)
        self.assertEqual(self.calls, [(at(0), at(60), [], "gap", slice_)])


class ClickHouseSqlTest(unittest.TestCase):
    def setUp(self):
        self.sent = []
        self.addCleanup(setattr, ch, "run", ch.run)
        ch.run = lambda sql, **params: self.sent.append((sql, params)) or "0\n"

    def test_a_range_is_half_open_and_limited_to_its_slice(self):
        slice_ = fields.parse_slice(tokens="JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN")
        ch.delete_range(at(0), at(60), slice_)
        sql, params = self.sent[0]
        self.assertIn("Block_Time >= toDateTime('2026-12-04 08:00:00', 'UTC') AND Block_Time < toDateTime('2026-12-04 08:01:00', 'UTC')", sql)
        self.assertIn("(Pair_Token_Address IN {tokens:Array(String)} OR Pair_QuoteToken_Address IN {tokens:Array(String)})", sql)
        self.assertEqual(params, {"param_tokens": "['JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN']"})

    def test_the_whole_market_has_no_slice_condition(self):
        ch.delete_range(at(0), at(60), fields.parse_slice())
        self.assertNotIn("Pair_", self.sent[0][0])
        self.assertTrue(self.sent[0][0].startswith("DELETE FROM"))

    def test_the_newest_block_time_is_read_for_the_slice_only(self):
        ch.run = lambda sql, **params: self.sent.append((sql, params)) or "1796371200\t5\n"
        slice_ = fields.parse_slice(tokens="JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN")
        self.assertEqual(ch.max_block_time(slice_), datetime.fromtimestamp(1796371200, timezone.utc))
        self.assertIn("Pair_QuoteToken_Address IN {tokens:Array(String)}", self.sent[0][0])
        ch.run = lambda sql, **params: "0\t0\n"
        self.assertIsNone(ch.max_block_time(slice_))

    def test_replace_deletes_before_it_inserts(self):
        order = []
        self.addCleanup(setattr, ch, "insert", ch.insert)
        ch.run = lambda sql, **params: order.append("delete") or ""
        ch.insert = lambda mapped, source: order.append("insert %s %d" % (source, len(mapped)))
        ch.replace_range(at(0), at(60), [row(1), row(2, 2)], "gap")
        self.assertEqual(order, ["delete", "insert gap 2"])


class FileRoundTripTest(unittest.TestCase):
    def test_a_file_carries_its_window_and_its_slice(self):
        import backfill
        import load
        folder = tempfile.mkdtemp()
        self.addCleanup(lambda: [os.remove(os.path.join(folder, f)) for f in os.listdir(folder)] and os.rmdir(folder))
        slice_ = fields.parse_slice(tokens="JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN")
        api_row = {"Block": {"Time": "2026-12-04T08:00:10Z"}, "TransactionHeader": {"Hash": "x", "Index": 1}, "TradeIndex": 0}
        path = os.path.join(folder, backfill.file_name(at(0), at(600), slice_))
        backfill.write_file(path, [fields.map_row(api_row)], at(0), at(600), slice_)
        self.assertEqual(load.window_of(path), (at(0), at(600), slice_, 1))
        self.assertNotEqual(backfill.file_name(at(0), at(600), slice_), backfill.file_name(at(0), at(600), fields.parse_slice()))


class CompareTest(unittest.TestCase):
    def test_copies_are_counted_per_key(self):
        mine = Counter({("a", 0): 1, ("b", 0): 2})
        theirs = Counter({("a", 0): 2, ("c", 0): 1})
        self.assertEqual(verify.compare(mine, theirs), (2, 2))      # missing: one copy of a, and c; extra: both copies of b
        self.assertEqual(verify.compare(theirs, theirs), (0, 0))


if __name__ == "__main__":
    unittest.main()
