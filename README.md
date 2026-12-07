# Solana DEX trades in your own ClickHouse: API backfill plus a live stream

Four Python scripts that put Solana DEX trades from the [Bitquery Solana DEX API](https://bitquery.io/blockchains/solana-blockchain-api) into a ClickHouse table of your own, keep the table live from a WebSocket stream, and check it against the API so you know no trade is missing or doubled.

- `backfill.py` pulls history from the API into Parquet files. The API holds 30 days of trades.
- `load.py` loads those files into ClickHouse.
- `live.py` keeps the table current from the stream.
- `verify.py` compares your table with the API, minute by minute, by key.

Guide with the measurements: [Solana DEX Trades in Your Own ClickHouse](https://bitquery.io/blog/solana-dex-trades-clickhouse)

## Quick start

You need Linux or macOS, Python 3.10 or newer, Docker, and a Bitquery access token. [Sign up for Bitquery](https://account.bitquery.io/auth/signup) and create a token in your account. `live.py` needs a plan with streams.

```bash
git clone https://github.com/bitquery/solana-dex-clickhouse && cd solana-dex-clickhouse
```

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
```

```bash
docker run -d --name trades-ch -p 127.0.0.1:8123:8123 -e CLICKHOUSE_USER=trades -e CLICKHOUSE_PASSWORD=change-me -e CLICKHOUSE_DB=dex clickhouse/clickhouse-server:25.8
```

```bash
export BITQUERY_TOKEN=your_access_token CLICKHOUSE_USER=trades CLICKHOUSE_PASSWORD=change-me
```

Start with a slice: one token. A slice is small enough to try on any paid plan. The example token is JUP.

```bash
python3 live.py --tokens JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN
```

After a few seconds `live.py` prints a line with `"event": "complete_from"` and a block time. In a second terminal, pull the history before that time and load it. Use times of your own: set `--before` at least one minute after the `complete_from` time and at least 60 seconds in the past.

```bash
python3 backfill.py --since 2026-12-04T14:00:00Z --before 2026-12-04T15:06:00Z --tokens JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN --out files
```

```bash
python3 load.py files/*.parquet
```

```bash
python3 verify.py --since 2026-12-04T14:00:00Z --before 2026-12-04T15:30:00Z --tokens JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN --self-test
```

`verify.py` ends with one line. `missing=0 extra=0` and exit code 0 mean your table holds each key as many times as the API returns it.

For the whole market, leave out `--tokens`. Read the cost section first.

## Kafka instead of the WebSocket stream

With Bitquery Kafka credentials you can load the whole market without a subscription: see [kafka/README.md](kafka/README.md). It holds a consumer for `trading.trades` and `solana.dextrades.proto`, a check against the API, and the SQL for the ClickHouse Kafka engine.

## What each script does

### backfill.py

Reads `Trading { Trades }` one minute at a time and writes one Parquet file per 10 minutes. A file that exists is skipped, so you can stop the script and start the same command again.

It follows a paging rule that we measured on 4 December 2026:

- **Windows are half-open.** The query uses `since` and `before`. `till` includes its second, so two pages written with `till` both return the boundary second.
- **Count first, then rows with a limit above the count.** A query with no `limit` returns at most 25,000 rows and no error. A page passes only when the rows equal the count.
- **No window ends less than 60 seconds before now.** One second after a 10-second window ended, the API's count was short in 29 of 30 samples. It stopped changing within about 4 seconds.

### load.py

Each file replaces its own time window in the table: delete, then insert. Loading a file twice changes nothing. If a load stops between the two steps, run it again.

### live.py

Subscribes to the stream and writes batches to ClickHouse. The rules it follows:

- **A new subscription replays nothing**, and its first seconds are partly delivered. After every reconnect and every restart, the time around the break is a gap. A gap is read by query and replaces the table's rows of that time range.
- **A gap starts 30 seconds before the newest row seen and ends 6 seconds after the newest row held when the new connection has run for 5 seconds.** In one run, six trades were missing in two seconds shortly before a drop, and the first rows of a new subscription were a few seconds older than the subscription.
- **A reader that did not read the socket for more than 5 seconds treats it as a drop.** A sleeping laptop or a frozen process falls behind, and frames can be skipped meanwhile.
- **Gaps are saved to a state file first**, so a kill does not lose them. The next start reads the file. The default name is `gaps-<table>-<slice>.json` in the working folder (`--state`). A lock stops a second `live.py` from using the same file. Run one `live.py` per table and slice.
- **A gap is read one page of at most 60 seconds at a time, each page only when its end is 60 seconds old.** A page that fails waits 60 seconds. Other gaps go on meanwhile; the later pages of the same gap wait.
- **A gap older than 29 days is dropped with a `gaps_too_old` note.** The API no longer holds those seconds.
- **An empty answer from the API for a page that holds stream rows is asked again three times, a minute apart.** Then the answer is taken, and an `empty_answer_accepted` note gives the number of rows removed.
- **Rows are written in batches**, by 5,000 rows or 2 seconds. Inserting as fast as rows arrive made 1,601 parts in 75 seconds against 36 with batches.
- **The socket is always read.** ClickHouse and API work runs on one worker thread beside it, one job at a time. In an earlier version a slow gap read stopped the reading, and the socket closed with a keepalive ping timeout.
- **An insert with an unknown outcome is not trusted.** Its seconds go on the gap list and are replaced from the API.
- **Rows wait in memory while ClickHouse is down**, up to `--buffer-rows`, then the script stops. Inserts are tried again after 2, 4, 8 and up to 30 seconds.
- **A lost connection is tried again for as long as it takes**, with a pause that grows to 30 seconds. The script stops by itself only when the server refuses the token or the subscription, or when five frames in a row cannot be read.
- **It counts bytes and stops at `--max-gb`** (default 1). Stream data is billed.

On a first start with an empty table, rows before the `complete_from` time are not stored. Load history up to at least one minute after it.

On a restart after a break of more than one hour, `live.py` does not read the missing time by itself (`--resume-hours`). It prints `break_too_long` with a `backfill_since` time. Run `backfill.py` and `load.py` from that time up to at least one minute after the new `complete_from` time. `backfill_since` lies 30 seconds before the table's last row, because the last seconds before a stop can be partly stored. The limit applies to restarts only: a break inside one run, and a gap saved in the state file, are read by query whatever their length.

Stop it with Ctrl-C or SIGTERM. It writes the rows it holds, starts no new gap read, and leaves open gaps in the state file for the next start. If ClickHouse has just refused an insert, the script does not try again and exits with code 1. A second signal ends the wait for a call that is still running; the batch of that call counts as not written and its seconds go on the gap list. A stop by `--max-gb` first reads the gaps that can be read, for up to 300 seconds. The exit code is 1 when rows could not be written.

### verify.py

For each minute it counts, per key, the copies in your table and the copies the API returns. The key is the transaction hash plus `TradeIndex`.

- Exit code 0: equal. 1: at least one minute differs, or the self-test failed. 2: nothing to compare, a wrong command line, a refused token, or a self-test that could not run.
- `--self-test` copies one minute into a scratch table named `<table>_selftest`, removes one row and doubles another, and shows that the check reports both. It drops the scratch table before and after.
- It does not compare USD amounts, supply or ranking fields. See the next section.

## What to know about the data

- **Ownership is by time range, never by key.** The API can return one key more than once. On 10 November 2026 the source table held 5,925 extra copies in 9 of 144 ten-minute windows; in a five-minute sample from the API, some were two versions of one trade at different block times. On 20 November there was 1 extra copy, on 3 December none. A table that removes duplicates by key would drop rows the source holds. This table keeps what the API returns.
- **USD, supply and ranking values change between calls.** Two identical queries one second apart returned the same keys, and at least one of seven USD, supply and ranking fields differed on 97% of rows (`PriceInUsd` alone on 64%). Amounts, `Price`, the fee and the block time were equal. Treat the USD fields as estimates made at read time.
- **The stream's block time has a fraction** (`2026-12-04T10:34:03.4Z`); a query returns whole seconds. The table stores whole seconds.
- **`Trading { Trades }` is not every DEX transaction on Solana.** For three DEX programs and two minutes, `Solana { DEXTrades }` held 0.2% to 3.7% more transactions, and it lists aggregators that this API does not list as markets. Every transaction in our table was also in `Solana { DEXTrades }`.
- **A null number is stored as 0.** A missing USD price and a price of zero look the same in the table.
- **A token filter matches the token on either side of the pair.** The API lists one token of a swap as `Pair.Token` and the other as `Pair.QuoteToken`, and two API nodes can disagree on which is which. For one minute, a filter on `Pair.Token.Address` returned 803, 803, 801 and 801 rows on four identical calls; a filter on either side returned 981 on all four.

## The table

`python3 ch.py` prints the `CREATE` statements; `schema.sql` is that output. 22 columns from the API plus `source` (`history`, `stream` or `gap`). `MergeTree`, partitioned by day, ordered by `(Block_Time, TransactionHeader_Hash, TradeIndex)`, no TTL.

Measured on 8.7 million rows on a laptop: 213 bytes per row with the default LZ4, 139 with `CODEC(ZSTD(3))` on every column. To add columns, add them to `CORE` in `fields.py`; the selection, the Parquet schema and the table all come from that list. All 59 fields of the API are about 2,000 bytes per row on the wire against about 850 to 900 for these 22.

Settings: `CLICKHOUSE_URL` (default `http://127.0.0.1:8123`), `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_TABLE` (default `dex.trades`).

## Cost

Read the [Bitquery pricing page](https://bitquery.io/pricing) for current figures. What we measured on 4 and 5 December 2026:

| | Whole market | One token (JUP, either side) |
| --- | --- | --- |
| Trades | 31.7 to 37.7 million per day on five sampled days | 68,261 to 154,105 per day on 2 to 4 December |
| Stream data, 22 fields | 1.30 GB in one hour | 5.7 MB in 31 minutes |
| Backfill | 720 API calls and 6.2 GB of replies for six hours | two calls per minute of history; one for an empty minute |

Stream data was about 900 to 950 bytes per trade with these 22 fields. A whole-market stream is far more data than a self-service plan includes, so start with a slice and set `--max-gb`.

## Tests

```bash
python3 -m unittest test_fields test_api test_live test_run
```

79 tests. None needs a network or a database. The rules of `live.py` are in a class that takes rows and a clock. `test_run.py` runs the socket loop against a fake socket in real time, so it takes about 30 seconds.

## Limits

- Measured on one laptop, on two days, on six hours of history and one hour of whole-market stream. Larger figures in the guide are scaled and marked as estimates.
- Billed points and stream data were not read from a bill.
- Laptop sleep was not planned as a test. It happened during two long runs; the table still matched the API for every minute it covered (99 minutes, 7,837 rows).
- The scripts trust the local clock. A clock that runs minutes fast would read a page before the API has settled it.
- A state file belongs to one table and one slice. Do not reuse a `--state` file for another slice.
- Linux and macOS only: the state-file lock and the signal handling do not exist on Windows.
- One table can hold several slices only if no trade belongs to two of them. One slice per table is the safe choice.
- `load.py` and `live.py` should not write the same time range at the same moment. Let `live.py` finish an open gap before you load files for that range.
- The delete and the insert of a range are two statements, not one transaction. A failure between them leaves the range empty until the step runs again; `verify.py` shows it.
- Known and not fixed: no job runs while the socket is down, so a waiting batch and saved gaps wait for the next connection; a second whose count and rows never agree is tried again every 60 seconds for as long as the script runs.
- Tests ran on Python 3.10, 3.12, 3.13 and 3.14.
- This is example code. Review it before you depend on it.

## Related

- [Solana DEX Trades in Your Own ClickHouse](https://bitquery.io/blog/solana-dex-trades-clickhouse)
- [Bitquery Solana API](https://bitquery.io/blockchains/solana-blockchain-api)
- [Solana DEX Trades and Pools in the Data Store](https://bitquery.io/datastore/datasets/solana-dex-all): history beyond 30 days, as Parquet files in a different column layout
- [Trades API docs](https://docs.bitquery.io/docs/trading/crypto-trades-api/trades-api/): the `Trading { Trades }` fields
- [WebSocket subscription docs](https://docs.bitquery.io/docs/subscriptions/websockets/)

## License

MIT
