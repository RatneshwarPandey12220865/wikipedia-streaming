"""Prove that nothing was lost or double counted.

Recounts the whole Kafka topic in plain Python, removes repeated event_ids, and compares
every finished one-minute window with what Spark wrote to Postgres.
"""

import json
import os
import sys
from collections import Counter
from datetime import UTC, datetime

import psycopg
from confluent_kafka import Consumer, TopicPartition

from wikistream import config


def read_topic() -> tuple[int, Counter]:
    """Return the number of messages, and unique edits per (minute, wiki, title, is_bot)."""
    consumer = Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP,
            "group.id": "reconcile",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
        }
    )
    partitions, remaining = [], 0
    for p in consumer.list_topics(config.TOPIC, timeout=10).topics[config.TOPIC].partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(config.TOPIC, p), timeout=10)
        partitions.append(TopicPartition(config.TOPIC, p, low))
        remaining += high - low
    consumer.assign(partitions)

    seen, counts, total = set(), Counter(), 0
    while remaining > 0:
        batch = consumer.consume(5000, timeout=10)
        if not batch:
            raise RuntimeError(f"timed out with {remaining} messages left to read")
        for message in batch:
            if message.error():
                raise RuntimeError(message.error())
            remaining -= 1
            total += 1  # counted here, as new messages can arrive while this runs
            edit = json.loads(message.value())
            if edit["event_id"] in seen:
                continue
            seen.add(edit["event_id"])
            minute = datetime.fromisoformat(edit["event_time"]).replace(second=0, microsecond=0)
            counts[(minute, edit["wiki"], edit["title"], edit["is_bot"])] += 1
    consumer.close()
    return total, counts


def main() -> int:
    total, expected = read_topic()
    with psycopg.connect(os.environ.get("DATABASE_URL", "")) as conn:
        conn.execute("set timezone = 'UTC'")
        actual = {
            (r[0].astimezone(UTC), *r[1:4]): r[4]
            for r in conn.execute("select window_start, wiki, title, is_bot, edits from page_edits")
        }
    if not actual:
        print("page_edits is empty")
        return 1

    # The newest window is still filling. The oldest may be cut by retention.
    first, last = min(k[0] for k in actual), max(k[0] for k in actual)
    if first == min(k[0] for k in expected):
        in_scope = lambda k: k[0] < last  # noqa: E731
    else:
        in_scope = lambda k: first < k[0] < last  # noqa: E731
    expected_scope = {k: v for k, v in expected.items() if in_scope(k)}
    actual_scope = {k: v for k, v in actual.items() if in_scope(k)}

    keys = expected_scope.keys() | actual_scope.keys()
    diffs = [actual_scope.get(k, 0) - expected_scope.get(k, 0) for k in keys]
    lost, extra = -sum(d for d in diffs if d < 0), sum(d for d in diffs if d > 0)
    print(f"messages in Kafka:        {total}")
    print(f"repeated event_ids:       {total - sum(expected.values())}")
    print(f"finished windows checked: {len({k[0] for k in keys})}")
    print(f"unique edits expected:    {sum(expected_scope.values())}")
    print(f"edits in Postgres:        {sum(actual_scope.values())}")
    print(f"lost:                     {lost}")
    print(f"double counted:           {extra}")
    return 1 if lost or extra else 0


if __name__ == "__main__":
    sys.exit(main())
