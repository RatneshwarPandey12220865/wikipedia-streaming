import json

import pytest

from wikistream import sse
from wikistream.events import InvalidEvent, parse_edit, split_server_name


def event(**changes) -> dict:
    base = {
        "meta": {"id": "id-1", "domain": "en.wikipedia.org", "dt": "2026-12-30T20:36:20.966Z"},
        "type": "edit",
        "title": "Kafka",
        "wiki": "enwiki",
        "server_name": "en.wikipedia.org",
        "bot": False,
        "user": "Someone",
    }
    return {**base, **changes}


def test_edit_is_reduced_to_the_needed_fields():
    assert parse_edit(json.dumps(event())) == {
        "event_id": "id-1",
        "event_time": "2026-12-30T20:36:20.966Z",
        "wiki": "enwiki",
        "project": "wikipedia",
        "language": "en",
        "title": "Kafka",
        "is_bot": False,
    }


@pytest.mark.parametrize(
    "other", [event(type="log"), event(type="categorize"), event(meta={"domain": "canary"})]
)
def test_non_edits_are_skipped_without_error(other):
    assert parse_edit(json.dumps(other)) is None


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        ("{broken", "not JSON"),
        ("[1]", "not a JSON object"),
        (json.dumps({"type": "edit"}), "meta"),
        (json.dumps(event(title="")), "title"),
        (json.dumps(event(bot="no")), "bot"),
        (json.dumps(event(meta={"id": "x", "dt": "yesterday"})), "not a timestamp"),
        (json.dumps(event(meta={"id": "x", "dt": "2026-12-30T20:36:20"})), "timezone"),
        (json.dumps(event(meta={"dt": "2026-12-30T20:36:20Z"})), "id is missing"),
    ],
)
def test_bad_events_are_rejected_with_a_reason(raw, reason):
    with pytest.raises(InvalidEvent, match=reason):
        parse_edit(raw)


@pytest.mark.parametrize(
    ("server", "expected"),
    [
        ("en.wikipedia.org", ("wikipedia", "en")),
        ("fr.wiktionary.org", ("wiktionary", "fr")),
        ("commons.wikimedia.org", ("commons", None)),
        ("www.wikidata.org", ("wikidata", None)),
    ],
)
def test_split_server_name(server, expected):
    assert split_server_name(server) == expected


def test_sse_parser_handles_comments_ids_and_multiline_data():
    lines = [
        b":ok",
        b"",
        b"event: message",
        b"id: 7",
        b"data: a",
        b"data: b",
        b"",
        b"data: cut off",
    ]
    assert list(sse.parse(lines)) == [sse.Message("7", "a\nb")]
