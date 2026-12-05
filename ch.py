"""A small HTTP client for your own ClickHouse, and the table this repo writes to.

Settings come from the environment: CLICKHOUSE_URL (default http://127.0.0.1:8123), CLICKHOUSE_USER,
CLICKHOUSE_PASSWORD, CLICKHOUSE_TABLE (default dex.trades).

    python3 ch.py        # print the CREATE statements (this is how schema.sql is made)"""
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import fields

URL = os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123")
TABLE = os.environ.get("CLICKHOUSE_TABLE", "dex.trades")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", TABLE):
    raise SystemExit("CLICKHOUSE_TABLE must look like database.table, for example dex.trades; got %r" % TABLE)


class Unreachable(Exception):
    """ClickHouse did not answer. The statement may or may not have run."""


def _request(sql, data=None, **params):
    query = urllib.parse.urlencode(dict(params, query=sql))
    headers = {}
    if os.environ.get("CLICKHOUSE_USER"):
        headers["X-ClickHouse-User"] = os.environ["CLICKHOUSE_USER"]
        headers["X-ClickHouse-Key"] = os.environ.get("CLICKHOUSE_PASSWORD", "")
    request = urllib.request.Request(URL + "/?" + query, data=data if data is not None else b"", headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=600) as reply:
            return reply.read()
    except urllib.error.HTTPError as error:
        raise RuntimeError("ClickHouse: " + error.read().decode(errors="replace")[:500]) from None
    except (urllib.error.URLError, OSError) as error:
        raise Unreachable("ClickHouse at %s did not answer: %s" % (URL, error)) from None


def run(sql, **params):
    """Run a statement. Values go in as `param_name=value` and are written `{name:Type}` in the SQL."""
    return _request(sql, **params).decode()


def rows(sql, **params):
    """Rows of a SELECT as lists of strings."""
    text = run(sql + " FORMAT TabSeparated", **params)
    return [line.split("\t") for line in text.split("\n") if line]


def moment(value):
    return value.strftime("%Y-%m-%d %H:%M:%S")


def create_statements(order_by="Block_Time, TransactionHeader_Hash, TradeIndex"):
    database = TABLE.split(".")[0]
    columns = ",\n    ".join("%s %s" % (column, kind) for column, _, kind in fields.CORE)
    return ["CREATE DATABASE IF NOT EXISTS %s" % database,
            "CREATE TABLE IF NOT EXISTS %s (\n    %s,\n    source LowCardinality(String)\n) ENGINE = MergeTree\n"
            "PARTITION BY toDate(Block_Time)\nORDER BY (%s)" % (TABLE, columns, order_by)]


def create_table():
    for statement in create_statements():
        run(statement)


def slice_condition(slice_):
    """The SQL test for the rows of a slice, with its parameters. A range of a slice is replaced
    without touching the other rows of the same seconds."""
    parts, params = [], {}
    if slice_ and slice_.get("family"):
        parts.append("Pair_Market_ProtocolFamily = {family:String}")
        params["param_family"] = slice_["family"]
    if slice_ and slice_.get("tokens"):          # either side of the pair, as in api.where
        parts.append("(Pair_Token_Address IN {tokens:Array(String)} OR Pair_QuoteToken_Address IN {tokens:Array(String)})")
        params["param_tokens"] = "[" + ",".join("'%s'" % token for token in slice_["tokens"]) + "]"
    return "".join(" AND " + part for part in parts), params


def _range(since, before):
    return "Block_Time >= toDateTime('%s', 'UTC') AND Block_Time < toDateTime('%s', 'UTC')" % (moment(since), moment(before))


def count_range(since, before, slice_=None):
    condition, params = slice_condition(slice_)
    return int(run("SELECT count() FROM %s WHERE %s%s" % (TABLE, _range(since, before), condition), **params))


def delete_range(since, before, slice_=None):
    condition, params = slice_condition(slice_)
    run("DELETE FROM %s WHERE %s%s" % (TABLE, _range(since, before), condition), **params)


def replace_range(since, before, mapped, source, slice_=None):
    """Make [since, before) hold exactly `mapped` for this slice: delete what is there, then insert.
    Ownership is by block-time range, never by key, so a key the API returns twice stays twice.
    The two steps are not one transaction. A caller that fails between them must run it again:
    the range is then empty or half-filled, never doubled."""
    delete_range(since, before, slice_)
    insert(mapped, source)


def insert(mapped, source):
    if not mapped:
        return
    lines = []
    for row in mapped:
        record = dict(row, source=source)
        record["Block_Time"] = moment(row["Block_Time"])
        lines.append(json.dumps(record))
    _request("INSERT INTO %s FORMAT JSONEachRow" % TABLE, data="\n".join(lines).encode())


def insert_parquet(path, source):
    """Send one Parquet file as it is; ClickHouse reads it. `source` is stamped on every row."""
    columns = ", ".join(column for column, _, _ in fields.CORE)
    structure = ", ".join("%s %s" % (column, kind) for column, _, kind in fields.CORE)
    with open(path, "rb") as f:
        _request("INSERT INTO %s (%s, source) SELECT %s, {source:String} FROM input({structure:String}) FORMAT Parquet"
                 % (TABLE, columns, columns), data=f.read(), param_source=source, param_structure=structure)


def max_block_time(slice_=None):
    """The newest block time this slice has in the table, or None when it has no row. Errors are not
    hidden: a caller that cannot read this must not guess."""
    condition, params = slice_condition(slice_)
    stamp, count = run("SELECT toUnixTimestamp(max(Block_Time)), count() FROM %s WHERE 1%s" % (TABLE, condition), **params).strip().split("\t")
    return datetime.fromtimestamp(int(stamp), timezone.utc) if int(count) else None


if __name__ == "__main__":
    print("-- Solana DEX trades from Bitquery `Trading { Trades }`, core fields. Made by `python3 ch.py`.\n"
          "-- `source` says where a row came from: 'history' (a backfill file), 'stream' or 'gap' (a read by query\n"
          "-- after a reconnect or restart). No TTL: your copy keeps what you load. The pair (TransactionHeader_Hash,\n"
          "-- TradeIndex) identifies a trade, but the API can return one pair more than once, so the table does not\n"
          "-- enforce it.")
    print(";\n\n".join(create_statements()) + ";")
