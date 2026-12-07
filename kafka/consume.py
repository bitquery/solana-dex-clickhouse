"""Copy a Bitquery Kafka topic into your ClickHouse.

    export KAFKA_USERNAME=... KAFKA_PASSWORD=...
    python3 kafka/consume.py --topic trading.trades            # Solana trades, the table layout of this repo
    python3 kafka/consume.py --topic solana.dextrades.proto    # Solana DEX trades as the chain parser emits them

It reads every partition, turns each message into rows and inserts them in batches. Each row keeps
its partition and offset. After a stop, the next start reads the highest stored offset of each
partition and continues one message later. It does not commit offsets to Kafka: your table is the
record of what was read. Stop it with Ctrl-C; it stores the rows it holds and exits.

Settings: KAFKA_BROKERS (default the three Bitquery brokers), KAFKA_TABLE, and the CLICKHOUSE_*
settings of ch.py."""
import argparse
import json
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, KafkaException, TopicPartition

import rows
import store

BROKERS = "rpk0.bitquery.io:9092,rpk1.bitquery.io:9092,rpk2.bitquery.io:9092"
FLUSH_SECONDS, FLUSH_ROWS = 1.0, 20000


def settings():
    user, password = os.environ.get("KAFKA_USERNAME"), os.environ.get("KAFKA_PASSWORD")
    if not user or not password:
        raise SystemExit("Set KAFKA_USERNAME and KAFKA_PASSWORD to your Bitquery Kafka credentials.")
    return {
        "bootstrap.servers": os.environ.get("KAFKA_BROKERS", BROKERS),
        "security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": user, "sasl.password": password,
        "group.id": user + "-clickhouse",            # Bitquery wants the group id to start with the user name
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        # Small fetches keep every partition moving on a slow link. A message larger than this (a Solana
        # block message can pass 1 MB) still arrives: the client raises the limit for that fetch.
        "fetch.message.max.bytes": 2_000_000, "fetch.max.bytes": 8_000_000,
    }


def assignment(consumer, topic, table, start):
    meta = consumer.list_topics(topic, timeout=20).topics[topic]
    if meta.error:
        raise SystemExit("Kafka: topic %s: %s" % (topic, meta.error))
    chosen = store.start_offsets(sorted(meta.partitions), store.stored_offsets(table), start)
    special = {"latest": OFFSET_END, "earliest": OFFSET_BEGINNING}
    return [TopicPartition(topic, p, special.get(o, o)) for p, o in chosen.items()], chosen


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--topic", required=True, choices=sorted(rows.TOPICS))
    parser.add_argument("--start", choices=["latest", "earliest"], default="latest",
                        help="where a partition with no stored offset starts (default latest)")
    parser.add_argument("--seconds", type=float, help="stop after this long (default: run until stopped)")
    parser.add_argument("--all-networks", action="store_true", help="trading.trades only: keep every chain, not only Solana")
    args = parser.parse_args()
    to_rows, _, _, default_table = rows.TOPICS[args.topic]
    table = os.environ.get("KAFKA_TABLE", default_table)
    extra = {"network": None} if args.all_networks and args.topic == "trading.trades" else {}

    store.create_table(args.topic, table)
    consumer = Consumer(settings())
    partitions, chosen = assignment(consumer, args.topic, table, args.start)
    consumer.assign(partitions)
    print("reading %s into %s; start per partition: %s" % (args.topic, table, json.dumps(chosen)), flush=True)

    stop = []
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stop.append(1))
    total = {"messages": 0, "rows": 0, "bytes": 0, "inserts": 0}
    batch, last_flush, last_report, began = [], time.time(), time.time(), time.time()
    try:
        while not stop and not (args.seconds and time.time() - began >= args.seconds):
            message = consumer.poll(0.2)
            if message is not None:
                if message.error():
                    raise KafkaException(message.error())
                value = message.value() or b""
                batch.extend(to_rows(value, message.partition(), message.offset(), message.timestamp()[1], **extra))
                total["messages"] += 1
                total["bytes"] += len(value)
            now = time.time()
            if batch and (now - last_flush >= FLUSH_SECONDS or len(batch) >= FLUSH_ROWS):
                store.insert(table, batch)
                total["rows"] += len(batch)
                total["inserts"] += 1
                batch, last_flush = [], now
            if now - last_report >= 10:
                print("%ds: %s" % (now - began, json.dumps(total)), flush=True)
                last_report = now
    finally:
        store.insert(table, batch)                   # whole messages only, so the stored offsets stay true
        total["rows"] += len(batch)
        consumer.close()
    total["seconds"] = round(time.time() - began, 1)
    print("stopped: %s" % json.dumps(total), flush=True)


if __name__ == "__main__":
    main()
