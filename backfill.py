"""Pull Solana DEX trades history from the Bitquery API into Parquet files.

    python3 backfill.py --since 2026-12-04T06:00:00Z --before 2026-12-04T12:00:00Z --out files/

One file per 10 minutes. Each file records its time window and its slice, so `load.py` can replace
exactly that part of the table. Use --family or --tokens for a slice of the market. The API holds
30 days. A file that exists is skipped, so a stopped run can be started again."""
import argparse
import json
import os
import sys
import time
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq

import api
import fields

FILE_SPAN = timedelta(minutes=10)
ARROW = {"String": pa.string(), "LowCardinality(String)": pa.string(), "UInt32": pa.uint32(), "Float64": pa.float64(),
         "DateTime('UTC')": pa.timestamp("s", tz="UTC")}


def schema(field_list=fields.CORE):
    return pa.schema([(column, ARROW[kind]) for column, _, kind in field_list])


def write_file(path, mapped, since, before, slice_, field_list=fields.CORE):
    table = pa.Table.from_pylist(mapped, schema=schema(field_list))
    table = table.replace_schema_metadata({"since": api.stamp(since), "before": api.stamp(before), "rows": str(len(mapped)),
                                           "slice": json.dumps(slice_, sort_keys=True)})
    pq.write_table(table, path + ".part", compression="zstd")
    os.replace(path + ".part", path)        # a file that exists is complete


def file_name(since, before, slice_):
    return "trades_%s_%s_%s.parquet" % (fields.slice_name(slice_), since.strftime("%Y%m%dT%H%M%SZ"), before.strftime("%Y%m%dT%H%M%SZ"))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--since", required=True, help="start, UTC, e.g. 2026-12-04T06:00:00Z")
    parser.add_argument("--before", required=True, help="end (not included), at least 60 seconds before now")
    parser.add_argument("--out", default="files", help="folder for the Parquet files")
    parser.add_argument("--family", help="one DEX protocol family, e.g. Pumpswap")
    parser.add_argument("--tokens", help="comma-separated token addresses")
    args = parser.parse_args()
    try:
        since, before = fields.block_second(args.since), fields.block_second(args.before)
        slice_ = fields.parse_slice(args.family, args.tokens)
        if since >= before:
            raise ValueError("--since must be earlier than --before")
        api.check_settled(before)
    except (ValueError, api.NotSettled) as error:
        parser.error(str(error))
    selection = fields.selection()
    os.makedirs(args.out, exist_ok=True)
    total, stats, started = 0, {}, time.monotonic()
    for file_since, file_before in api.windows(since, before, FILE_SPAN):
        path = os.path.join(args.out, file_name(file_since, file_before, slice_))
        if os.path.exists(path):
            print("skip %s (exists)" % os.path.basename(path), file=sys.stderr)
            continue
        mapped = []
        for page_since, page_before in api.windows(file_since, file_before):
            mapped += [fields.map_row(row) for row in api.read_window(page_since, page_before, selection, stats, **slice_)]
        write_file(path, mapped, file_since, file_before, slice_)
        total += len(mapped)
        took = time.monotonic() - started
        print("%s rows=%d total=%d calls=%d json_mb=%.1f seconds=%.0f rows_per_second=%.0f"
              % (os.path.basename(path), len(mapped), total, stats.get("calls", 0), stats.get("bytes", 0) / 1e6, took, total / took if took else 0),
              file=sys.stderr, flush=True)
    print("done rows=%d calls=%d halved=%d json_bytes=%d seconds=%.1f" % (total, stats.get("calls", 0), stats.get("halved", 0), stats.get("bytes", 0), time.monotonic() - started))
    if total == 0 and stats.get("calls"):
        print("warning: the API returned no rows for this range and slice. Check the dates (the API holds 30 days) and the slice.", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except api.AccessRefused as error:
        sys.exit(str(error))
    except (RuntimeError, ValueError) as error:
        sys.exit("stopped: %s. Run the same command again: finished files are skipped." % error)
    except KeyboardInterrupt:
        sys.exit("stopped by Ctrl-C. Run the same command again: finished files are skipped.")
