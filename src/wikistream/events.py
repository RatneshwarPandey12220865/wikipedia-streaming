"""Validate recentchange events and reduce them to the fields the pipeline needs."""

import json
from datetime import datetime

EDIT_TYPES = {"edit", "new"}


class InvalidEvent(ValueError):
    """The event should have been an edit, but cannot be trusted."""


def parse_edit(raw: str) -> dict | None:
    """Return a clean edit, None for events that are not edits, or raise InvalidEvent.

    User names are left out on purpose: the dashboard does not need them, and for
    logged-out editors they can be IP addresses.
    """
    try:
        event = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise InvalidEvent(f"not JSON: {exc.msg}") from exc
    if not isinstance(event, dict):
        raise InvalidEvent("not a JSON object")

    meta = event.get("meta")
    if not isinstance(meta, dict):
        raise InvalidEvent("meta is missing")
    if meta.get("domain") == "canary":  # Wikimedia's own monitoring events
        return None
    if "type" not in event:
        raise InvalidEvent("type is missing")
    if event["type"] not in EDIT_TYPES:  # log entries, category changes and so on
        return None

    server = _text(event, "server_name")
    project, language = split_server_name(server)
    return {
        "event_id": _text(meta, "id"),
        "event_time": _timestamp(meta),
        "wiki": _text(event, "wiki"),
        "project": project,
        "language": language,
        "title": _text(event, "title"),
        "is_bot": _boolean(event, "bot"),
    }


def split_server_name(server: str) -> tuple[str, str | None]:
    """en.wikipedia.org -> (wikipedia, en). Shared sites such as Commons have no language."""
    parts = server.removeprefix("www.").split(".")
    if len(parts) == 3 and parts[1] != "wikimedia":
        return parts[1], parts[0]
    return parts[0], None


def _text(source: dict, field: str) -> str:
    value = source.get(field)
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"{field} is missing or not text")
    return value


def _boolean(source: dict, field: str) -> bool:
    value = source.get(field)
    if not isinstance(value, bool):
        raise InvalidEvent(f"{field} is missing or not a boolean")
    return value


def _timestamp(meta: dict) -> str:
    value = _text(meta, "dt")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise InvalidEvent(f"dt is not a timestamp: {value[:40]}") from exc
    if parsed.tzinfo is None:
        raise InvalidEvent("dt has no timezone")
    return value
