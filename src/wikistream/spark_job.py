"""Count edits per minute, page and bot flag, and keep the counts in Postgres."""

import logging
import os
from datetime import UTC, datetime, timedelta

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from wikistream import config

log = logging.getLogger("spark_job")

EDIT_SCHEMA = (
    "event_id string, event_time timestamp, wiki string, project string, "
    "language string, title string, is_bot boolean"
)
COLUMNS = ("window_start", "wiki", "project", "language", "title", "is_bot", "edits")


def parse_kafka(messages: DataFrame) -> DataFrame:
    return messages.select(
        F.from_json(F.col("value").cast("string"), EDIT_SCHEMA).alias("edit")
    ).select("edit.*")


def count_edits(edits: DataFrame, watermark: str = config.WATERMARK) -> DataFrame:
    """Drop repeated event_ids, then count per one-minute window.

    Both steps share the watermark. A repeat is either still in the deduplication state or
    old enough to be dropped as late, so it can never be counted twice.
    """
    return (
        edits.withWatermark("event_time", watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(
            F.window("event_time", "1 minute").alias("w"),
            "wiki",
            "project",
            "language",
            "title",
            "is_bot",
        )
        .agg(F.count("*").alias("edits"))
        .select(F.col("w.start").alias("window_start"), *COLUMNS[1:])
    )


def upsert(batch: DataFrame, batch_id: int) -> None:
    """Write the new totals in one transaction.

    Each row holds the full count for its window, not an increment. If Spark repeats a batch
    after a crash, the same totals overwrite themselves.
    """
    rows = batch.withColumn("window_start", F.col("window_start").cast("long")).collect()
    columns = ", ".join(COLUMNS)
    with psycopg.connect(os.environ.get("DATABASE_URL", "")) as conn, conn.cursor() as cur:
        cur.execute("create temp table incoming (like page_edits) on commit drop")
        with cur.copy(f"copy incoming ({columns}) from stdin") as copy:
            for r in rows:
                copy.write_row((datetime.fromtimestamp(r[0], UTC), *r[1:]))
        cur.execute(
            f"insert into page_edits ({columns}) select {columns} from incoming "
            "on conflict (window_start, wiki, title, is_bot) do update set edits = excluded.edits"
        )
        cur.execute(
            "delete from page_edits where window_start < %s",
            (datetime.now(UTC) - timedelta(hours=config.RETENTION_HOURS),),
        )
    log.info("batch %d: %d rows upserted", batch_id, len(rows))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    spark = (
        SparkSession.builder.appName("wikistream")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1")
        # The number of state partitions. It is fixed once a checkpoint exists.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.BOOTSTRAP)
        .option("subscribe", config.TOPIC)
        .option("startingOffsets", "earliest")  # first run only, then the checkpoint decides
        .option("maxOffsetsPerTrigger", 50_000)  # a backlog is worked off in steps
        .load()
    )
    (
        count_edits(parse_kafka(messages))
        .writeStream.outputMode("update")
        .foreachBatch(upsert)
        .option("checkpointLocation", f"{config.STATE_DIR}/checkpoint")
        .trigger(processingTime=config.TRIGGER)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
