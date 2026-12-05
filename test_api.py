import http.client
import io
import json
import os
import unittest
from datetime import datetime, timedelta, timezone

import api

T0 = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)


def minutes(n):
    return T0 + timedelta(minutes=n)


class FakeApi:
    """Answers count and row queries from a list of (block second offset) rows, like the real API:
    `since` includes its second, `before` does not, and rows are cut at the limit with no error."""

    def __init__(self, seconds, cut_at=None):
        self.seconds, self.cut_at, self.queries = seconds, cut_at, []

    def post(self, query):
        self.queries.append(query)
        since = datetime.strptime(query.split('since:"')[1][:20], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        before = datetime.strptime(query.split('before:"')[1][:20], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        inside = [s for s in self.seconds if since <= T0 + timedelta(seconds=s) < before]
        if "{ count }" in query:
            return {"Trades": [{"count": str(len(inside))}]}, 100
        limit = int(query.split("limit:{count:")[1].split("}")[0])
        if self.cut_at is not None:
            limit = min(limit, self.cut_at)
        return {"Trades": [{"s": s} for s in inside[:limit]]}, 1000


class Patched(unittest.TestCase):
    def use(self, fake):
        saved_post, saved_check = api.post, api.check_settled
        api.post, api.check_settled = fake.post, lambda before, now=None: None
        self.addCleanup(setattr, api, "post", saved_post)
        self.addCleanup(setattr, api, "check_settled", saved_check)
        return fake


class WhereTest(unittest.TestCase):
    def test_windows_are_half_open(self):
        text = api.where(T0, minutes(1))
        self.assertIn('since:"2026-12-04T08:00:00Z" before:"2026-12-04T08:01:00Z"', text)
        self.assertNotIn("till", text)          # `till` includes its second: two pages would repeat the boundary

    def test_a_slice_filters_the_market(self):
        self.assertIn('ProtocolFamily:{is:"Pumpswap"}', api.where(family="Pumpswap"))
        self.assertIn('ProtocolFamily:{is:"a\\"b"}', api.where(family='a"b'))        # quoted, never pasted raw
        text = api.where(tokens=["a", "b"])
        self.assertIn('any:[{Pair:{Token:{Address:{in:["a", "b"]}}}} {Pair:{QuoteToken:{Address:{in:["a", "b"]}}}}]', text)   # either side
        self.assertIn('NetworkBid:{is:"bid:solana"}', api.where())


class WindowsTest(unittest.TestCase):
    def test_windows_tile_the_range_with_no_overlap(self):
        got = list(api.windows(T0, T0 + timedelta(seconds=150)))
        self.assertEqual(got, [(T0, minutes(1)), (minutes(1), minutes(2)), (minutes(2), T0 + timedelta(seconds=150))])


class ReadWindowTest(Patched):
    def test_rows_on_a_boundary_second_land_in_one_page_only(self):
        self.use(FakeApi([59, 60, 60, 61]))
        first = api.read_window(T0, minutes(1), "s")
        second = api.read_window(minutes(1), minutes(2), "s")
        self.assertEqual([r["s"] for r in first], [59])
        self.assertEqual([r["s"] for r in second], [60, 60, 61])

    def test_every_row_query_sends_a_limit_above_the_count(self):
        fake = self.use(FakeApi(list(range(30))))
        api.read_window(T0, minutes(1), "s")
        self.assertIn("limit:{count:43}", fake.queries[1])      # 30 * 1.1 + 10

    def test_a_cut_page_is_read_again_in_halves(self):
        self.use(FakeApi(list(range(60)), cut_at=40))
        stats = {}
        rows = api.read_window(T0, minutes(1), "s", stats)
        self.assertEqual(sorted(r["s"] for r in rows), list(range(60)))
        self.assertEqual(stats["halved"], 1)

    def test_a_second_that_cannot_pass_raises(self):
        self.use(FakeApi([5] * 50, cut_at=10))
        with self.assertRaises(RuntimeError):
            api.read_window(T0, minutes(1), "s")

    def test_an_empty_window_makes_one_call(self):
        fake = self.use(FakeApi([]))
        self.assertEqual(api.read_window(T0, minutes(1), "s"), [])
        self.assertEqual(len(fake.queries), 1)


class RetryTest(unittest.TestCase):
    """A large reply can be cut while it is read. The call is made again."""

    def setUp(self):
        self.saved = (api.urllib.request.urlopen, api.time.sleep, os.environ.get("BITQUERY_TOKEN"))
        os.environ["BITQUERY_TOKEN"] = "test-token"
        api.time.sleep = lambda seconds: None

    def tearDown(self):
        api.urllib.request.urlopen, api.time.sleep = self.saved[0], self.saved[1]
        if self.saved[2] is None:
            del os.environ["BITQUERY_TOKEN"]
        else:
            os.environ["BITQUERY_TOKEN"] = self.saved[2]

    def answers(self, *steps):
        steps, calls = list(steps), []

        class Reply(io.BytesIO):
            def __enter__(self): return self
            def __exit__(self, *a): return False

        def urlopen(request, timeout=None):
            calls.append(request)
            step = steps.pop(0)
            if isinstance(step, Exception):
                raise step
            return Reply(step)
        api.urllib.request.urlopen = urlopen
        return calls

    def test_a_reply_cut_mid_read_is_asked_again(self):
        good = json.dumps({"data": {"Trading": {"Trades": [{"count": "7"}]}}}).encode()
        calls = self.answers(http.client.IncompleteRead(b"x" * 10), good)
        data, size = api.post("{ q }")
        self.assertEqual((data["Trades"][0]["count"], len(calls), size), ("7", 2, len(good)))

    def test_a_reply_that_is_not_whole_json_is_asked_again(self):
        good = json.dumps({"data": {"Trading": {"Trades": []}}}).encode()
        calls = self.answers(b'{"data": {"Trading": {"Tra', good)
        api.post("{ q }")
        self.assertEqual(len(calls), 2)

    def test_it_gives_up_after_the_tries_and_names_the_last_problem(self):
        self.answers(*[http.client.IncompleteRead(b"x")] * 3)
        with self.assertRaises(RuntimeError) as caught:
            api.post("{ q }", tries=3)
        self.assertIn("IncompleteRead", str(caught.exception))

    def http_error(self, code, body=b"oops"):
        return api.urllib.error.HTTPError("u", code, "x", {}, io.BytesIO(body))

    def test_too_many_requests_is_tried_again_and_named_when_it_never_passes(self):
        good = json.dumps({"data": {"Trading": {"Trades": []}}}).encode()
        calls = self.answers(self.http_error(429), self.http_error(503), good)
        api.post("{ q }")
        self.assertEqual(len(calls), 3)
        self.answers(*[self.http_error(429)] * 2)
        with self.assertRaises(RuntimeError) as caught:
            api.post("{ q }", tries=2)
        self.assertIn("HTTP 429", str(caught.exception))

    def test_a_refused_token_stops_at_once(self):
        calls = self.answers(self.http_error(401), b"never read")
        with self.assertRaises(api.AccessRefused):
            api.post("{ q }")
        self.assertEqual(len(calls), 1)

    def test_other_http_errors_say_their_code_and_are_not_retried(self):
        calls = self.answers(self.http_error(402, b"payment required"), b"never read")
        with self.assertRaises(RuntimeError) as caught:
            api.post("{ q }")
        self.assertIn("HTTP 402", str(caught.exception))
        self.assertIn("payment required", str(caught.exception))
        self.assertEqual(len(calls), 1)

    def test_a_graphql_error_arrives_with_http_200_and_is_an_error(self):
        self.answers(json.dumps({"errors": [{"message": "bad field"}], "data": None}).encode())
        with self.assertRaises(RuntimeError) as caught:
            api.post("{ q }")
        self.assertIn("bad field", str(caught.exception))


class SettleTest(unittest.TestCase):
    def test_a_window_that_ends_near_now_is_refused(self):
        now = minutes(10)
        with self.assertRaises(api.NotSettled):
            api.check_settled(now - timedelta(seconds=59), now)
        api.check_settled(now - timedelta(seconds=60), now)

    def test_read_window_makes_no_call_for_a_window_that_ends_near_now(self):
        calls, saved = [], api.post
        api.post = lambda query: calls.append(query)
        self.addCleanup(setattr, api, "post", saved)
        now = datetime.now(timezone.utc)
        with self.assertRaises(api.NotSettled):
            api.read_window(now - timedelta(seconds=90), now - timedelta(seconds=30), "s")
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
