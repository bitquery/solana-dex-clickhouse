"""Check the Kafka table against the Bitquery API for a time range.

    python3 kafka/verify_kafka.py --since 2026-12-07T12:00:00Z --before 2026-12-07T12:04:00Z --family Pumpswap

Kafka rows have no trade index, so `verify.py` cannot match them. This check counts trades per
(transaction hash, pool, side) in your table and in the API for the same slice, minute by minute.
Without --family or --tokens it compares the whole Solana market: about 26,000 rows per minute from
the API. Exit code 0: equal. 1: a difference. 2: nothing to compare, or a wrong command line."""
import argparse
import os
import sys
from collections import Counter
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import api
import ch
import fields
import rows

SELECTION = "TransactionHeader{Hash} Pair{Pool{Address}} Side"


def local_counts(table, since, before, slice_):
    condition, params = ch.slice_condition(slice_)
    sql = ("SELECT TransactionHeader_Hash, Pair_Pool_Address, Side, count() FROM %s WHERE Block_Time >= toDateTime('%s', 'UTC') "
           "AND Block_Time < toDateTime('%s', 'UTC')%s GROUP BY 1, 2, 3" % (table, ch.moment(since), ch.moment(before), condition))
    return Counter({(h, pool, side): int(n) for h, pool, side, n in ch.rows(sql, **params)})


def api_counts(since, before, slice_):
    got = api.read_window(since, before, SELECTION, None, **slice_)
    return Counter((r["TransactionHeader"]["Hash"], ((r.get("Pair") or {}).get("Pool") or {}).get("Address") or "", r["Side"]) for r in got)


def compare(mine, theirs):
    """(missing, extra): trades the API has and the table lacks, and trades only the table has."""
    return sum((theirs - mine).values()), sum((mine - theirs).values())


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--since", required=True)
    parser.add_argument("--before", required=True, help="end (not included), at least 60 seconds before now")
    parser.add_argument("--family")
    parser.add_argument("--tokens")
    args = parser.parse_args()
    table = os.environ.get("KAFKA_TABLE", rows.TOPICS["trading.trades"][3])
    try:
        since, before = fields.block_second(args.since), fields.block_second(args.before)
        slice_ = fields.parse_slice(args.family, args.tokens)
        api.check_settled(before)
    except (ValueError, api.NotSettled) as error:
        print(error)
        return 2
    if since >= before:
        print("--since must be earlier than --before")
        return 2
    total = [0, 0, 0, 0]
    moment = since
    while moment < before:
        end = min(moment + timedelta(minutes=1), before)
        mine, theirs = local_counts(table, moment, end, slice_), api_counts(moment, end, slice_)
        missing, extra = compare(mine, theirs)
        for i, n in enumerate((sum(mine.values()), sum(theirs.values()), missing, extra)):
            total[i] += n
        if missing or extra:
            print("%s  table %d  api %d  missing %d  extra %d" % (ch.moment(moment), sum(mine.values()), sum(theirs.values()), missing, extra))
        moment = end
    print("table %d  api %d  missing %d  extra %d" % tuple(total))
    if not total[0] and not total[1]:
        return 2
    return 1 if total[2] or total[3] else 0


if __name__ == "__main__":
    sys.exit(main())
