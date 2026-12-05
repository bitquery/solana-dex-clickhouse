"""Tests of `live.run`, the socket loop, with a fake socket, a fake worker job and no network.
They use real time (the settle rule waits 5 seconds), so they take about half a minute."""
import asyncio
import json
import os
import signal
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import api
import ch
import fields
import live

JUP = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN"


class FakeSocket:
    """Plays a plan of (seconds after opening, frame or exception)."""

    def __init__(self, plan):
        self.plan, self.acked, self.opened = list(plan), False, None

    async def __aenter__(self):
        self.opened = time.monotonic()
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, text):
        pass

    async def recv(self):
        if not self.acked:
            self.acked = True
            return json.dumps({"type": "connection_ack"})
        if not self.plan:
            await asyncio.sleep(3600)
        offset, what = self.plan[0]
        wait = self.opened + offset - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        self.plan.pop(0)
        if isinstance(what, Exception):
            raise what
        return what if isinstance(what, str) else json.dumps(what)


def frame(rows):
    return {"type": "next", "payload": {"data": {"Trading": {"Trades": rows}}}}


def api_row(moment, n):
    return {"Block": {"Time": api.stamp(moment)}, "TransactionHeader": {"Hash": "h%d" % n, "Index": 1}, "TradeIndex": 0}


class RunCase(unittest.TestCase):
    def patch(self, target, name, value):
        self.addCleanup(setattr, target, name, getattr(target, name))
        setattr(target, name, value)

    def setUp(self):
        self.notes, self.jobs, self.sockets, self.exits, self.slices = [], [], [], [], []
        self.job_seconds, self.fail_inserts = 0.0, False
        self.patch(live, "note", lambda event, **more: self.notes.append(dict(event=event, clock=time.monotonic(), **more)))
        self.patch(live, "hard_exit", self.exits.append)
        self.patch(api, "post", lambda query, tries=5: ({"Trades": []}, 0))
        self.patch(api, "token", lambda: "test-token")
        self.patch(ch, "create_table", lambda: None)
        self.patch(ch, "max_block_time", lambda slice_=None: self.slices.append(slice_))

        def do_job(job, slice_):
            self.jobs.append((time.monotonic(), job[0]))
            time.sleep(self.job_seconds)
            if job[0] == "insert" and self.fail_inserts:
                raise ch.Unreachable("down")
            return 0
        self.patch(live, "do_job", do_job)

        def connect(*a, **k):
            if not self.sockets:
                raise OSError("no more sockets in the plan")
            return self.sockets.pop(0)
        self.patch(live.websockets, "connect", connect)
        folder = tempfile.mkdtemp()
        self.addCleanup(lambda: [os.remove(os.path.join(folder, f)) for f in os.listdir(folder)] and os.rmdir(folder))
        self.state = os.path.join(folder, "gaps.json")
        self.now = datetime.now(timezone.utc).replace(microsecond=0)

    def args(self, **more):
        base = dict(max_gb=1.0, batch_rows=5000, batch_seconds=0.2, buffer_rows=500000, resume_hours=1, silence=None,
                    state=self.state, seconds=None, drop_after=None)
        base.update(more)
        return SimpleNamespace(**base)

    def run_live(self, args, signals=()):
        async def main():
            loop = asyncio.get_running_loop()
            for delay in signals:
                loop.call_later(delay, os.kill, os.getpid(), signal.SIGTERM)
            return await live.run(args, fields.parse_slice(tokens=JUP))
        return asyncio.run(main())

    def events(self):
        return [n["event"] for n in self.notes]

    def settled(self, extra=()):
        """A plan that settles after 5 seconds and then delivers one more row."""
        return [(0.1, frame([api_row(self.now - timedelta(seconds=20), 1)])),
                (5.2, frame([api_row(self.now - timedelta(seconds=8), 2)])),
                (5.3, frame([api_row(self.now - timedelta(seconds=1), 3)]))] + list(extra)


class StartTest(RunCase):
    def test_the_resume_point_is_read_for_the_slice(self):
        self.run_live(self.args(seconds=0.2))
        self.assertEqual(self.slices, [fields.parse_slice(tokens=JUP)])

    def test_failed_connections_are_tried_again(self):
        code = self.run_live(self.args(seconds=3.5))
        self.assertEqual(code, 0)
        self.assertGreaterEqual(self.events().count("reconnecting"), 2)

    def test_the_fifth_unreadable_frame_in_a_row_stops_it(self):
        self.sockets = [FakeSocket([(0.0, "not json")]) for _ in range(live.BAD_FRAMES_LIMIT)]
        self.patch(live, "STALL", 60)
        real = asyncio.wait_for

        async def wait_for(aw, timeout):          # shorten the pause between connections
            return await real(aw, 0.05 if "Event.wait" in repr(aw) else timeout)
        self.patch(asyncio, "wait_for", wait_for)
        with self.assertRaises(RuntimeError):
            self.run_live(self.args())
        self.assertEqual(self.events().count("reconnecting"), live.BAD_FRAMES_LIMIT - 1)


class StopTest(RunCase):
    def test_after_a_signal_rows_are_written_and_no_gap_page_is_read(self):
        live.GapLog(self.state).add(self.now - timedelta(minutes=30), self.now - timedelta(minutes=10))
        self.sockets = [FakeSocket(self.settled())]
        code = self.run_live(self.args(), signals=(5.8,))
        stopping = next(n for n in self.notes if n["event"] == "stopping")
        after = [kind for clock, kind in self.jobs if clock > stopping["clock"]]
        self.assertEqual((code, self.notes[-1]["inserted"]), (0, 1))
        self.assertNotIn("gap", after)
        self.assertGreaterEqual(self.notes[-1]["gaps_left_in_state_file"], 1)

    def test_rows_that_cannot_be_written_give_exit_code_1(self):
        self.fail_inserts = True
        self.sockets = [FakeSocket(self.settled())]
        code = self.run_live(self.args(), signals=(6.2,))
        self.assertEqual((code, self.notes[-1]["rows_not_written"]), (1, 1))

    def test_a_second_signal_with_an_insert_in_flight_counts_the_batch_as_not_written(self):
        self.job_seconds = 4.0
        self.sockets = [FakeSocket(self.settled())]
        self.run_live(self.args(), signals=(5.8, 6.3))
        done = self.notes[-1]
        self.assertEqual((done["event"], done["rows_not_written"], self.exits), ("done", 1, [1]))
        self.assertEqual(len(live.GapLog(self.state).gaps), 1)             # the batch's seconds are on the gap list

    def test_the_byte_budget_stops_it(self):
        self.sockets = [FakeSocket(self.settled())]
        self.run_live(self.args(max_gb=1e-9))
        self.assertEqual(next(n for n in self.notes if n["event"] == "stopping")["reason"], "byte budget")


class StallTest(RunCase):
    def test_a_reader_that_paused_treats_the_socket_as_dropped(self):
        self.patch(live, "STALL", -1)             # every read counts as a pause
        self.sockets = [FakeSocket([(0.1, frame([api_row(self.now, 1)]))])]
        self.run_live(self.args(seconds=1.5))
        reasons = [n.get("reason", "") for n in self.notes if n["event"] == "reconnecting"]
        self.assertTrue(any("was not read" in reason for reason in reasons), reasons)


if __name__ == "__main__":
    unittest.main()
