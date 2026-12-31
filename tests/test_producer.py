import pytest
from test_events import event

from wikistream import config
from wikistream.producer import EditPublisher
from wikistream.sse import Message


class FakeProducer:
    def __init__(self, unsent=0):
        self.sent, self.unsent = [], unsent

    def produce(self, topic, value, key, on_delivery):
        self.sent.append((topic, key))

    def poll(self, _timeout):
        pass

    def flush(self, _timeout):
        return self.unsent


def edit(event_id: str) -> Message:
    import json

    return Message(event_id, json.dumps(event()))


def test_good_and_bad_events_go_to_their_own_topics(tmp_path):
    publisher = EditPublisher(producer := FakeProducer(), tmp_path / "pos")
    publisher.handle(edit("1"))
    publisher.handle(Message("2", "{broken"))
    assert producer.sent == [(config.TOPIC, "enwiki:Kafka"), (config.DEAD_LETTER_TOPIC, None)]


def test_position_survives_a_restart(tmp_path):
    publisher = EditPublisher(FakeProducer(), tmp_path / "pos")
    publisher.handle(edit("41"))
    publisher.checkpoint()
    assert EditPublisher(FakeProducer(), tmp_path / "pos").position == "41"


def test_position_is_not_saved_when_kafka_has_not_confirmed(tmp_path):
    publisher = EditPublisher(FakeProducer(unsent=3), tmp_path / "pos")
    publisher.handle(edit("41"))
    with pytest.raises(RuntimeError, match="3 unsent"):
        publisher.checkpoint()
    assert not (tmp_path / "pos").exists()
