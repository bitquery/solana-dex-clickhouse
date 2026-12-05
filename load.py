"""Load backfill Parquet files into your ClickHouse.

    python3 load.py files/*.parquet

Each file replaces its own time window (and its own slice) in the table, so loading a file twice
changes nothing. If a load stops between the delete and the insert of a file, run it again.
Do not load a time range while live.py still has a gap open in it: let live.py finish the gap first."""
import argparse
import json
import sys
import time

import pyarrow.parquet as pq

import ch
import fields


def window_of(path):
    """(since, before, slice, rows) from the metadata backfill.py wrote."""
    meta = pq.read_metadata(path)
    extra = {k.decode(): v.decode() for k, v in (meta.metadata or {}).items()}
    if "since" not in extra or "before" not in extra or "slice" not in extra:
        raise ValueError("%s lacks the window or the slice in its metadata; write it again with this repo's backfill.py" % path)
    return fields.block_second(extra["since"]), fields.block_second(extra["before"]), json.loads(extra["slice"]), meta.num_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    try:
        windows = [(path,) + window_of(path) for path in sorted(args.files)]
    except (ValueError, OSError) as error:
        sys.exit(str(error))
    ch.create_table()
    total, started = 0, time.monotonic()
    for path, since, before, slice_, rows in windows:
        ch.delete_range(since, before, slice_)
        ch.insert_parquet(path, "history")
        total += rows
        print("%s rows=%d" % (path, rows), file=sys.stderr, flush=True)
    took = time.monotonic() - started
    print("loaded rows=%d files=%d seconds=%.1f rows_per_second=%.0f" % (total, len(windows), took, total / took if took else 0))


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ch.Unreachable) as error:
        sys.exit("stopped: %s. Run the same command again." % error)
