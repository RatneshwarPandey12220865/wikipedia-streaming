"""Settings, read from the environment."""

import os

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "wiki.edits")
DEAD_LETTER_TOPIC = os.environ.get("KAFKA_DLQ_TOPIC", "wiki.edits.dlq")
STATE_DIR = os.environ.get("STATE_DIR", "./state")

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks clients to identify themselves. Put your repo URL or a contact address here.
USER_AGENT = os.environ.get("WIKI_USER_AGENT", "wikistream-demo/0.1")

# An event is still counted if it is at most this much older than the newest one seen.
WATERMARK = os.environ.get("WATERMARK", "10 minutes")
TRIGGER = os.environ.get("TRIGGER", "10 seconds")
RETENTION_HOURS = int(os.environ.get("RETENTION_HOURS", "48"))
