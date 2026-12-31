"""A small Server-Sent Events parser."""

from collections.abc import Iterable, Iterator
from typing import NamedTuple


class Message(NamedTuple):
    id: str | None
    data: str


def parse(lines: Iterable[bytes]) -> Iterator[Message]:
    """Yield one Message per blank-line-terminated block that carries data."""
    event_id, data = None, []
    for raw in lines:
        line = raw.decode("utf-8", errors="replace")
        if not line:
            if data:
                yield Message(event_id, "\n".join(data))
            event_id, data = None, []
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "data":
            data.append(value)
        elif field == "id":
            event_id = value
        # "event", "retry" and comment lines (empty field) are not needed here.
