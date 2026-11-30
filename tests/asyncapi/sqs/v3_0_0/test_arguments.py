from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.sqs import RedrivePolicy, SQSBroker, SQSQueue
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v3_0_0.arguments import ArgumentsTestcase


@pytest.mark.sqs()
class TestArguments(BodyBindingTestcase, ArgumentsTestcase):
    broker_class = SQSBroker

    def test_subscriber_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json

    def test_queue_declaration_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber(
            SQSQueue(
                "test.fifo",
                delay_seconds=5,
                visibility_timeout=60,
                message_retention_period=3600,
                tags={"team": "orders"},
                redrive_policy=RedrivePolicy(
                    dead_letter_queue="test-dlq.fifo",
                    max_receive_count=3,
                ),
            ),
        )
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema["channels"] == snapshot_json

    def test_queue_url_is_documented_by_its_name(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("https://sqs.us-east-1.amazonaws.com/123456789012/test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        (channel,) = schema["channels"].values()
        assert channel["bindings"]["sqs"]["queue"]["name"] == "test"
