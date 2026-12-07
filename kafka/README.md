# Bitquery Kafka streams into ClickHouse

A Python consumer that writes Bitquery Kafka topics into a ClickHouse table of your own, a check against the API, and the SQL for the ClickHouse Kafka engine.

Kafka streams need separate credentials from the Bitquery sales team. They are not part of the self-service plans. [Contact Bitquery](https://bitquery.io/forms/api) to get a user name and a password.

- `consume.py` reads a topic and inserts rows. It stores the partition and the offset of every row, and a restart resumes from the highest stored offset of each partition.
- `verify_kafka.py` compares your table with the API, minute by minute, per transaction, pool and side.
- `kafka_engine.sql` does the same load inside ClickHouse, with no Python.
- `rows.py` maps a message to rows. `store.py` creates the tables and reads the stored offsets.

## Topics

| Topic | Message | Table | What a row is |
|---|---|---|---|
| `trading.trades` | `TradesMessage` (`market/trades.proto`) | `dex.trades_kafka` | One DEX trade, priced in USD, with the same columns as `dex.trades` of the main guide. The topic carries every chain; the consumer keeps Solana unless you pass `--all-networks`. |
| `solana.dextrades.proto` | `DexParsedBlockMessage` (`solana/dex_block_message.proto`) | `dex.solana_dextrades_kafka` | One trade of a Solana transaction, with the buy side and the sell side, raw integer amounts and decimals. Failed transactions are included (`Tx_Success`). |

Messages are plain protobuf. The `.proto` files are public in [bitquery/streaming_protobuf](https://github.com/bitquery/streaming_protobuf), and the Python classes come from the `bitquery-pb2-kafka-package` package.

## Quick start

Set up the repository and the ClickHouse container as the main README shows. Then:

```bash
pip install -r kafka/requirements.txt
```

```bash
export KAFKA_USERNAME=your_user KAFKA_PASSWORD=your_password CLICKHOUSE_USER=trades CLICKHOUSE_PASSWORD=change-me
```

```bash
python3 kafka/consume.py --topic trading.trades
```

The consumer creates the table, prints a line of totals every 10 seconds, and runs until you stop it. Stop it with Ctrl-C: it writes the rows it holds and exits.

Check a finished time range against the API. This needs `BITQUERY_TOKEN`, and `--before` must be at least 60 seconds in the past.

```bash
python3 kafka/verify_kafka.py --since 2026-12-07T14:42:00Z --before 2026-12-07T14:47:00Z --family Raydium
```

The second topic:

```bash
python3 kafka/consume.py --topic solana.dextrades.proto
```

## How the consumer keeps the table exact

- **The key of a row is (partition, offset, position in the message).** The three values are columns: `kafka_partition`, `kafka_offset`, `kafka_pos`.
- **The table is the only record of progress.** The consumer assigns the partitions itself and never commits an offset to the broker. At start it reads the highest stored offset of each partition from the table and continues one message later.
- **A message becomes one insert batch at most.** Rows of one message are never split across two inserts, so the highest stored offset is always a complete message.
- **Trades the topic sends twice stay in the table.** The Bitquery documentation says a topic can repeat a message. A repeated message has a new offset, so it is stored as new rows. Count them with the transaction hash if they matter to you.
- **Run one consumer per table.** Two consumers that write the same table store every message twice.
- `TradeIndex` is 0 on Kafka rows. The message has no such field.
- `--start earliest` begins a new table at the oldest message the topic holds. The default is `latest`.

## What we measured

One run per topic on 7 December 2026, on a 4-core cloud server in Germany, 34 ms from the brokers, with ClickHouse 25.8 on the same server.

| | `trading.trades` (Solana rows) | `solana.dextrades.proto` |
|---|---|---|
| Time of the run (UTC) | 14:41:34 to 14:47:46 | 14:59:13 to 15:04:19 |
| Rows stored | 170,969 | 288,013 |
| Rows per second | 458 | 935 |
| Messages per second on the topic | 69 | 46 |
| Rows stored twice | 0 | 0 |
| Block time to stored row, median | 0.3 s | 0.4 s |
| Block time to stored row, 99th percentile | 4.3 s | 2.8 s |
| Bytes per row on disk, after merge | 209 | 186 |
| Oldest message on the topic | 72 hours | 12 hours |

- The `trading.trades` run had a `kill -9` after 2 minutes and a clean stop after 4. For the five full minutes inside the run, the table held 132,100 trades and the API returned 132,100.
- Per transaction, pool and side, two DEX families were equal: Raydium 13,931 trades and Meteora 19,104, with none missing and none extra. A first pass over the whole market showed one trade under a different key in one minute; a second read of that minute showed no difference.
- Block time is in whole seconds, so a delay figure is exact to about one second.
- The rates are those five to six minutes. For a daily figure, the main guide measured 31.7 to 37.7 million Solana trades per day.

## The ClickHouse Kafka engine

`kafka_engine.sql` holds three statements: a Kafka table that decodes `TradesMessage` with the `ProtobufSingle` format, a target table, and a materialized view that turns each message into rows. Run `consume.py` once first: the target table copies the layout of `dex.trades_kafka`. ClickHouse logs in with SCRAM-SHA-512 and keeps its own consumer group.

In our test, a new group started 72 hours back and stored 1,692,177 Solana trades in 90 seconds, about 18,800 rows per second. No row was stored twice. Two full minutes of that range, checked against the API, held 26,758 and 31,002 trades on both sides. A third minute, 15:00, was incomplete in the table, because two partitions began after 15:00.

Use the engine when you want the load inside ClickHouse. Use `consume.py` when you want to change rows in Python or control where a restart begins.

## Connection

- Brokers: `rpk0.bitquery.io:9092,rpk1.bitquery.io:9092,rpk2.bitquery.io:9092`. Override with `KAFKA_BROKERS`.
- Login: SASL with SCRAM-SHA-512 on port 9092. The Bitquery documentation also lists port 9093 for SSL with certificates; we did not test it.
- The consumer group ID must start with your user name. `consume.py` uses `<user>-clickhouse`.
- `KAFKA_TABLE` sets another table name.

## Tests

```bash
python3 -m unittest discover -s kafka -p "test_*.py"
```
