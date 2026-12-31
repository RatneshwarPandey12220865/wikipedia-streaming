"""Read Wikimedia EventStreams and publish to Kafka.

Delivery is at least once. The stream position is saved only after Kafka has confirmed
everything before it, so a crash resends a few seconds of events and never skips any.
The Spark job removes the resent events by event_id.
"""

import json
import logging
import signal
import time
from datetime import UTC, datetime
from pathlib import Path

import requests
from confluent_kafka import Producer

from wikistream import config, sse
from wikistream.events import InvalidEvent, parse_edit

log = logging.getLogger("producer")

CHECKPOINT_SECONDS = 5


class EditPublisher:
    def __init__(self, producer: Producer, position_file: Path):
        self.producer = producer
        self.position_file = position_file
        self.position = (
            position_file.read_text(encoding="utf-8") if position_file.exists() else None
        )
        self.counts = {"published": 0, "skipped": 0, "dead_letter": 0}
        self.failed_deliveries = 0
        self.last_checkpoint = time.monotonic()

    def handle(self, message: sse.Message) -> None:
        try:
            edit = parse_edit(message.data)
        except InvalidEvent as exc:
            self._send_dead_letter(message.data, str(exc))
        else:
            if edit is None:
                self.counts["skipped"] += 1
            else:
                # Keying by page keeps one page's edits in order on one partition. Keying by
                # wiki would push most traffic onto the Wikidata and Commons partitions.
                self._send(config.TOPIC, f"{edit['wiki']}:{edit['title']}", edit)
                self.counts["published"] += 1
        if message.id:
            self.position = message.id
        if time.monotonic() - self.last_checkpoint >= CHECKPOINT_SECONDS:
            self.checkpoint()

    def _send_dead_letter(self, raw: str, reason: str) -> None:
        body = {"reason": reason, "received_at": datetime.now(UTC).isoformat(), "raw": raw}
        self._send(config.DEAD_LETTER_TOPIC, None, body)
        self.counts["dead_letter"] += 1

    def _send(self, topic: str, key: str | None, body: dict) -> None:
        value = json.dumps(body, ensure_ascii=False).encode()
        while True:
            try:
                self.producer.produce(topic, value, key, on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue is full: let Kafka catch up
                self.producer.poll(0.5)
        self.producer.poll(0)

    def _on_delivery(self, error, _message) -> None:
        if error:
            self.failed_deliveries += 1
            log.error("delivery failed: %s", error)

    def checkpoint(self) -> None:
        """Wait for Kafka to confirm everything sent so far, then save the position."""
        unsent = self.producer.flush(30)
        if unsent or self.failed_deliveries:
            # Exit without saving, so a restart resends from the last good position.
            raise RuntimeError(f"{unsent} unsent, {self.failed_deliveries} failed deliveries")
        if self.position:
            self.position_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.position_file.with_suffix(".tmp")
            tmp.write_text(self.position, encoding="utf-8")
            tmp.replace(self.position_file)
        self.last_checkpoint = time.monotonic()
        log.info("%s", self.counts)


def stream(publisher: EditPublisher) -> None:
    headers = {"Accept": "text/event-stream", "User-Agent": config.USER_AGENT}
    if publisher.position:
        headers["Last-Event-ID"] = publisher.position
    with requests.get(config.STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as resp:
        resp.raise_for_status()
        log.info("connected, %s", "resuming" if publisher.position else "starting from now")
        for message in sse.parse(resp.iter_lines(chunk_size=8192)):
            publisher.handle(message)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, signal.default_int_handler)  # docker stop
    publisher = EditPublisher(
        Producer(
            {
                "bootstrap.servers": config.BOOTSTRAP,
                "enable.idempotence": True,  # no duplicates from the client's own retries
                "compression.type": "zstd",
                "linger.ms": 50,
            }
        ),
        Path(config.STATE_DIR) / "last-event-id.txt",
    )
    delay = 1
    try:
        while True:
            started = time.monotonic()
            try:
                stream(publisher)
                log.warning("stream closed by the server")
            except requests.RequestException as exc:
                log.warning("stream dropped: %s", exc)
            # Wikimedia closes connections about every 15 minutes, so reconnecting is normal.
            delay = 1 if time.monotonic() - started > 60 else min(delay * 2, 60)
            time.sleep(delay)
    except KeyboardInterrupt:
        publisher.checkpoint()
        log.info("stopped cleanly")


if __name__ == "__main__":
    main()
