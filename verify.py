"""Check your table against the Bitquery API, minute by minute, by key.

    python3 verify.py --since 2026-12-04T06:00:00Z --before 2026-12-04T13:00:00Z

For each minute it compares how many times each key (transaction hash, trade index) is in your
table with how many times the API returns it, for the same slice. It prints the minutes that
differ. Exit code 0: equal. 1: a difference. 2: nothing to compare, or a wrong command line.
USD, supply and ranking values are not compared: the API computes them per node and per call."""
import argparse
import sys
from collections import Counter
from datetime import timedelta

import api
import ch
import fields

KEY_SELECTION = "TransactionHeader{Hash} TradeIndex"


def local_keys(since, before, slice_, table=None):
    condition, params = ch.slice_condition(slice_)
    sql = ("SELECT TransactionHeader_Hash, TradeIndex, count() FROM %s WHERE Block_Time >= toDateTime('%s', 'UTC') "
           "AND Block_Time < toDateTime('%s', 'UTC')%s GROUP BY TransactionHeader_Hash, TradeIndex"
           % (table or ch.TABLE, ch.moment(since), ch.moment(before), condition))
    return Counter({(h, int(i)): int(n) for h, i, n in ch.rows(sql, **params)})


def api_keys(since, before, slice_, stats=None):
    rows = api.read_window(since, before, KEY_SELECTION, stats, **slice_)
    return Counter((row["TransactionHeader"]["Hash"], int(row["TradeIndex"])) for row in rows)


def compare(mine, theirs):
    """(missing, extra): copies the API has and the table lacks, and copies only the table has."""
    return sum((theirs - mine).values()), sum((mine - theirs).values())


def self_test(since, slice_):
    """Prove the check can fail: copy one minute, compare, then remove one row and double another and
    compare again. The second result must be exactly one more missing and one more extra.
    It uses a scratch table named <table>_selftest, which it drops before and after."""
    before, table = since + timedelta(minutes=1), ch.TABLE + "_selftest"
    span = "Block_Time >= toDateTime('%s', 'UTC') AND Block_Time < toDateTime('%s', 'UTC')" % (ch.moment(since), ch.moment(before))
    ch.run("DROP TABLE IF EXISTS %s" % table)
    try:
        ch.run("CREATE TABLE %s AS %s" % (table, ch.TABLE))
        ch.run("INSERT INTO %s SELECT * FROM %s WHERE %s" % (table, ch.TABLE, span))
        theirs = api_keys(since, before, slice_)
        clean = compare(local_keys(since, before, slice_, table), theirs)
        once = [key for key, n in sorted(local_keys(since, before, slice_, table).items()) if n == 1][:2]
        if len(once) < 2:
            return None                       # this minute holds too few rows; the caller tries the next one
        (h1, i1), (h2, i2) = once
        ch.run("DELETE FROM %s WHERE TransactionHeader_Hash = {h:String} AND TradeIndex = {i:UInt32}" % table, param_h=h1, param_i=i1)
        ch.run("INSERT INTO %s SELECT * FROM %s WHERE TransactionHeader_Hash = {h:String} AND TradeIndex = {i:UInt32} LIMIT 1" % (table, table),
               param_h=h2, param_i=i2)
        edited = compare(local_keys(since, before, slice_, table), theirs)
    finally:
        ch.run("DROP TABLE IF EXISTS %s" % table)
    ok = edited == (clean[0] + 1, clean[1] + 1)
    print("self-test: removed 1 row and doubled 1 row in a copy; missing went %d -> %d, extra %d -> %d: %s"
          % (clean[0], edited[0], clean[1], edited[1], "PASS" if ok else "FAIL"))
    return ok


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--since", required=True)
    parser.add_argument("--before", required=True, help="end (not included), at least 60 seconds before now")
    parser.add_argument("--family")
    parser.add_argument("--tokens")
    parser.add_argument("--self-test", action="store_true", help="first show that the check reports a removed and a doubled row")
    args = parser.parse_args()
    try:
        since, before = fields.block_second(args.since), fields.block_second(args.before)
        slice_ = fields.parse_slice(args.family, args.tokens)
        if since >= before:
            raise ValueError("--since must be earlier than --before")
        api.check_settled(before)
    except (ValueError, api.NotSettled) as error:
        parser.error(str(error))
    if args.self_test:
        # The self-test needs a minute with two rows in the table. Try the first ten minutes of the range.
        outcome = None
        for minute, end in list(api.windows(since, before, timedelta(minutes=1)))[:10]:
            outcome = self_test(minute, slice_)
            if outcome is not None:
                break
        if outcome is None:
            print("self-test: could not run. The first minutes of the range hold fewer than two rows in the table.", file=sys.stderr)
            sys.exit(2)
        if outcome is False:
            sys.exit(1)
    totals, bad, stats = Counter(), 0, {}
    for minute, end in api.windows(since, before, timedelta(minutes=1)):
        mine, theirs = local_keys(minute, end, slice_), api_keys(minute, end, slice_, stats)
        missing, extra = compare(mine, theirs)
        totals.update(minutes=1, local_rows=sum(mine.values()), api_rows=sum(theirs.values()), missing=missing, extra=extra,
                      repeated_keys=sum(1 for n in theirs.values() if n > 1))
        if missing or extra:
            bad += 1
            print("%s local=%d api=%d missing=%d extra=%d" % (api.stamp(minute), sum(mine.values()), sum(theirs.values()), missing, extra), flush=True)
    print("slice=%s minutes=%d local_rows=%d api_rows=%d missing=%d extra=%d keys_the_api_returns_more_than_once=%d minutes_that_differ=%d api_calls=%d"
          % (fields.slice_name(slice_), totals["minutes"], totals["local_rows"], totals["api_rows"], totals["missing"], totals["extra"],
             totals["repeated_keys"], bad, stats.get("calls", 0)))
    if bad:
        sys.exit(1)
    if totals["api_rows"] == 0:
        print("nothing to compare: the API returned no rows for this range and slice. Check the dates and the slice.", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    try:
        main()
    except (api.AccessRefused, RuntimeError, ch.Unreachable) as error:
        print("stopped: %s" % error, file=sys.stderr)
        sys.exit(2)
