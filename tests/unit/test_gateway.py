"""Gateway mode: score with the API first, then publish to Kafka, whatever the API says."""

from datetime import UTC, datetime

import httpx

from ingestion.generator.__main__ import GatewaySink


class FakeKafka:
    def __init__(self):
        self.sent = []

    def transaction(self, key, record, at):
        self.sent.append(record["transaction_id"])

    def label(self, key, record, at):
        pass

    def close(self):
        pass


def gateway(handler) -> tuple[GatewaySink, FakeKafka]:
    kafka = FakeKafka()
    sink = GatewaySink("http://api", kafka)
    sink._http = httpx.Client(base_url="http://api", transport=httpx.MockTransport(handler))
    return sink, kafka


def test_scores_then_publishes():
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json={"decision": "review", "replayed": False})

    sink, kafka = gateway(handler)
    sink.transaction("card", {"transaction_id": "t1"}, datetime.now(UTC))
    assert calls == ["/v1/score"]
    assert kafka.sent == ["t1"]
    assert (sink.scored, sink.alerts, sink.failed) == (1, 1, 0)


def test_publishes_even_when_scoring_fails():
    sink, kafka = gateway(lambda request: httpx.Response(503, json={"detail": "redis down"}))
    sink.transaction("card", {"transaction_id": "t2"}, datetime.now(UTC))
    assert kafka.sent == ["t2"]
    assert (sink.scored, sink.failed) == (0, 1)
