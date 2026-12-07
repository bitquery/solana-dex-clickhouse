"""The two Kafka tables in your ClickHouse, and where to resume after a stop.

A batch is one INSERT of whole messages, in offset order per partition. So the highest stored
offset of a partition tells which message to read next, and a replay never stores a message twice."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ch
import rows


def _checked(table):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", table):
        raise SystemExit("the table must look like database.table, for example dex.trades_kafka; got %r" % table)
    return table


def create_statements(topic, table):
    _, columns, second_key, _ = rows.TOPICS[topic]
    body = ",\n    ".join("%s %s" % pair for pair in columns + rows.KAFKA_COLUMNS)
    return ["CREATE DATABASE IF NOT EXISTS %s" % _checked(table).split(".")[0],
            "CREATE TABLE IF NOT EXISTS %s (\n    %s,\n    inserted_at DateTime64(3, 'UTC') DEFAULT now64(3)\n) ENGINE = MergeTree\n"
            "PARTITION BY toDate(Block_Time)\nORDER BY (Block_Time, %s, kafka_partition, kafka_offset, kafka_pos)"
            % (table, body, second_key)]


def create_table(topic, table):
    for statement in create_statements(topic, table):
        ch.run(statement)


def insert(table, batch):
    if batch:
        ch._request("INSERT INTO %s FORMAT JSONEachRow" % _checked(table), data="\n".join(json.dumps(row) for row in batch).encode())


def stored_offsets(table):
    """{partition: highest stored offset}. Errors are not hidden: a consumer that cannot read this must not guess."""
    return {int(p): int(o) for p, o in ch.rows("SELECT kafka_partition, max(kafka_offset) FROM %s GROUP BY kafka_partition" % _checked(table))}


def start_offsets(partitions, stored, default):
    """Where each partition starts: one after its last stored offset, or `default` ('latest' or 'earliest')."""
    return {p: stored[p] + 1 if p in stored else default for p in partitions}
