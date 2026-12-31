# Live Wikipedia edits: a streaming pipeline

**Which pages and languages are being edited most right now?**

This pipeline reads every public edit to Wikipedia and its sister sites, counts edits per minute, and shows them on a live dashboard. Bots and people are counted separately. If any part is stopped and restarted, no edit is lost or counted twice, and there is a script that proves it.

![Dashboard](docs/dashboard.png)

## How it works

```mermaid
flowchart LR
    wiki[Wikimedia EventStreams] --> producer[Producer<br/>validates each event]
    producer -->|good| topic[[Kafka: wiki.edits<br/>4 partitions]]
    producer -->|bad| dlq[[Kafka: wiki.edits.dlq]]
    topic --> spark[Spark Structured Streaming<br/>remove repeats, count per minute]
    spark -->|upsert totals| pg[(Postgres)]
    pg --> grafana[Grafana, refreshed every 5 s]
```

| Part | Where |
| --- | --- |
| Producer | [src/wikistream/producer.py](src/wikistream/producer.py) |
| Validation rules | [src/wikistream/events.py](src/wikistream/events.py) |
| Spark job | [src/wikistream/spark_job.py](src/wikistream/spark_job.py) |
| Proof that nothing is lost | [src/wikistream/reconcile.py](src/wikistream/reconcile.py) |
| Dashboard | [grafana/dashboards/wikipedia.json](grafana/dashboards/wikipedia.json) |

## Run it

You need Docker with about 4 GB of memory.

```sh
docker compose up -d --build
```

Open the dashboard at http://localhost:3001. The first numbers appear after about a minute.

Wikimedia asks clients to identify themselves. Set `WIKI_USER_AGENT` in a `.env` file to your project's address, for example `WIKI_USER_AGENT=wikistream (https://github.com/you/repo)`.

To read rejected events:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic wiki.edits.dlq --from-beginning
```

## Crash it and check

```sh
docker compose kill spark        # stop without warning
docker compose up -d spark       # it continues from its checkpoint
docker compose stop producer     # let the counts settle
docker compose run --rm spark python -m wikistream.reconcile
```

`reconcile` reads the whole Kafka topic again, counts unique edits in plain Python, and compares every finished minute with Postgres. The same test runs in CI on every push.

Result of a 30-minute run in which the producer was killed three times and Spark once. The 262 repeats come from the producer's restarts. The last minutes are left out because they were still being counted:

```text
messages in Kafka:        60560
repeated event_ids:       262
finished windows checked: 29
unique edits expected:    60007
edits in Postgres:        60007
lost:                     0
double counted:           0
```

## How each edit is counted exactly once

| Step | What can go wrong | What protects the count |
| --- | --- | --- |
| Wikimedia to Kafka | The producer dies | It saves its position only after Kafka confirms. A restart repeats up to 5 seconds of events and skips none |
| Kafka to Spark | The same event arrives twice | Repeats are removed by `event_id`, within a 10-minute watermark |
| Inside Spark | Spark dies in the middle of a batch | Kafka offsets and counts are saved together in the checkpoint, and the batch runs again |
| Spark to Postgres | A batch is written twice | Each row holds the total for its minute, not an increment, so writing it again changes nothing |

Kafka and Spark each deliver **at least once**. Removing repeats and overwriting totals is what makes the final count correct.

Events more than 10 minutes behind the newest one are dropped. That limit is what keeps Spark's memory bounded.

## Kafka terms, in this project

- **Partitions:** `wiki.edits` has four. The key is the wiki and page title, so one page's edits stay in order on one partition.
- **Consumer groups:** consumers in one group share the partitions, so at most four can work at once here. Spark handles the assignment itself and creates its own group for each run.
- **Offsets:** an event's position in its partition. Spark stores offsets in its own checkpoint, not in Kafka, so they always match the counts.
- **Delivery guarantees:** at most once can lose events, at least once can repeat them. Exactly once needs a sink that ignores repeats, or a transaction across the whole path.

## Decisions

| Choice | Why | Instead of |
| --- | --- | --- |
| Key by page | Spreads the load and keeps each page in order | Keying by wiki, which would overload the partitions of Wikidata and Commons |
| Validate in the producer | Everything in `wiki.edits` can be trusted, and rejected events keep the reason and the original text | Validating in Spark, and again in every future consumer |
| One table of counts per page | Languages, bots and top pages are all sums of the same rows, so they always agree | One streaming query per chart |
| Upsert from the Spark driver | Simple, and one transaction per batch. Fine for about a thousand rows per batch | JDBC writes from every executor, which need a staging table |
| Leave out user names | The dashboard does not need them, and those of logged-out editors can be IP addresses | Storing the full event |
| Grafana | Refreshes itself and is configured from files | A custom web page |

## What broke, and the fix

- **A test passed in UTC only.** Spark's `collect()` converts timestamps to the machine's timezone, so a 10:00 window came back as 15:30 in India. The job writes epoch seconds to Postgres to avoid this. The test had missed it, and now formats times inside Spark.
- **The check reported "-28 repeats".** It noted the topic size first and then read a few messages that arrived later. It now counts what it actually reads.
- **The delay grew to two minutes after a restart.** Spark was keeping up, but the newest event in Kafka was already old. The raw stream needs about 210 KB/s, Wikimedia does not compress it, and the test connection had no spare capacity to catch up.

## Numbers

Measured on a Windows laptop (8 threads, 14 GB RAM), running Kafka, Spark and Postgres directly, without Docker.

| Measure | Result |
| --- | --- |
| Edits counted | 60,007 in about 30 minutes |
| Average rate | About 2,000 edits per minute, 58% of them by bots |
| Languages with at least one edit | 116 |
| Incoming stream, all event types | About 155 events per second, 210 KB/s |
| Rows written per batch | Mostly 200 to 600, with a batch every 10 seconds. The first batch cleared a backlog with 43,206 rows |
| Cost | Nothing. The stream is public |

## Limits

- The Docker Compose stack has only run in CI, for a few minutes at a time. The longer runs above were without Docker.
- Kafka has one broker and no replication, so this setup does not survive losing its disk.
- After an outage, catching up needs more bandwidth than the live stream's 210 KB/s.
- Counts are kept for 48 hours. Change `RETENTION_HOURS` to keep more.
