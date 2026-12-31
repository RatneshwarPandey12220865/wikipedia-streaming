"""Runs the real streaming query on files, so late and repeated events take the real path."""

import json
import shutil

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from wikistream.spark_job import EDIT_SCHEMA, count_edits

pytestmark = pytest.mark.skipif(shutil.which("java") is None, reason="Spark needs Java")


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def edit(event_id, at, title="A", is_bot=False):
    return {
        "event_id": event_id,
        "event_time": f"2026-01-01T{at}Z",
        "wiki": "enwiki",
        "project": "wikipedia",
        "language": "en",
        "title": title,
        "is_bot": is_bot,
    }


def test_repeats_and_late_events(spark, tmp_path):
    source, checkpoint, totals = tmp_path / "in", tmp_path / "checkpoint", {}
    source.mkdir()

    def collect(batch, _batch_id):
        # Format inside Spark, in UTC. collect() would convert to this machine's timezone.
        minute = F.date_format("window_start", "HH:mm").alias("minute")
        for r in batch.select(minute, "title", "is_bot", "edits").collect():
            totals[(r.minute, r.title, r.is_bot)] = r.edits

    def run(number, events):
        """Add one file and restart the query from its checkpoint, as after a crash."""
        path = source / f"{number}.json"
        path.write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
        edits = spark.readStream.schema(EDIT_SCHEMA).json(source.as_uri())
        query = (
            count_edits(edits, "10 minutes")
            .writeStream.outputMode("update")
            .foreachBatch(collect)
            .option("checkpointLocation", checkpoint.as_uri())
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

    run(1, [edit("1", "10:00:10"), edit("1", "10:00:10"), edit("2", "10:00:20", is_bot=True)])
    assert totals == {("10:00", "A", False): 1, ("10:00", "A", True): 1}

    # A repeat after a restart is ignored. A new event 5 minutes late is still counted.
    run(2, [edit("1", "10:00:10"), edit("3", "10:05:00"), edit("4", "10:00:30")])
    assert totals[("10:00", "A", False)] == 2

    # Push the watermark to 10:50, after which an event from 10:00 is too late.
    run(3, [edit("5", "11:00:00")])
    run(4, [edit("6", "10:00:40"), edit("1", "10:00:10")])
    assert totals[("10:00", "A", False)] == 2
