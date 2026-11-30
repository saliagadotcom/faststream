from typing import Any

import anyio
import pytest
from dirty_equals import IsPartialDict

from faststream.exceptions import SubscriberNotFound
from faststream.sqs import (
    SQSBatchMessage,
    SQSBroker,
    SQSMessage,
    SQSResponse,
    TestSQSBroker,
)
from faststream.sqs.annotations import Client
from faststream.sqs.testing import InMemoryProducer
from tests.brokers.base.testclient import BrokerTestclientTestcase

from .basic import SQSMemoryTestcaseConfig, declare_queues


@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestTestclient(SQSMemoryTestcaseConfig, BrokerTestclientTestcase):
    def get_fake_producer_class(self) -> type:
        return InMemoryProducer

    @pytest.mark.connected()
    async def test_broker_gets_patched_attrs_within_cm(self) -> None:
        await super().test_broker_gets_patched_attrs_within_cm(InMemoryProducer)

    @pytest.mark.connected()
    async def test_broker_with_real_doesnt_get_patched(self) -> None:
        await super().test_broker_with_real_doesnt_get_patched()

    @pytest.mark.connected()
    async def test_broker_with_real_patches_publishers_and_subscribers(
        self,
        queue: str,
    ) -> None:
        # The handler publishes to a queue nobody declares.
        await declare_queues(f"{queue}1")
        await super().test_broker_with_real_patches_publishers_and_subscribers(queue)

    @pytest.mark.connected()
    async def test_broker_with_real_stops_fake_subscribers(self, queue: str) -> None:
        # The fake subscriber reads the publisher's queue, which nobody declares.
        await declare_queues(queue)
        await super().test_broker_with_real_stops_fake_subscribers(queue)


@pytest.mark.sqs()
class TestInMemoryQueues:
    @pytest.mark.asyncio()
    async def test_each_message_goes_to_one_subscriber_of_its_queue(
        self,
    ) -> None:
        broker = SQSBroker()
        calls: list[str] = []

        @broker.subscriber("orders")
        async def first(msg: str) -> None:
            calls.append(f"first {msg}")

        @broker.subscriber("orders")
        async def second(msg: str) -> None:
            calls.append(f"second {msg}")

        async with TestSQSBroker(broker) as br:
            await br.publish_batch("1", "2", "3", queue="orders")

        # FastStream keeps subscribers in a WeakSet, so either one may take the first
        # turn.
        assert calls in (
            ["first 1", "second 2", "first 3"],
            ["second 1", "first 2", "second 3"],
        )

    @pytest.mark.asyncio()
    async def test_publish_returns_what_sqs_answers(self) -> None:
        broker = SQSBroker()
        ids: list[str] = []

        @broker.subscriber("orders")
        async def handle(msg: SQSMessage) -> None:
            ids.append(msg.raw_message.message_id)

        async with TestSQSBroker(broker) as br:
            single = await br.publish("a", "orders")
            batch = await br.publish_batch("b", "c", queue="orders")

        # the MD5 digest of "a"
        digest = "0cc175b9c0f1b6a831c399e269772661"  # pragma: allowlist secret
        answers: Any = (single, batch)
        assert answers == (
            IsPartialDict(MessageId=ids[0], MD5OfMessageBody=digest),
            [
                IsPartialDict(Id="0", MessageId=ids[1]),
                IsPartialDict(Id="1", MessageId=ids[2]),
            ],
        )

    @pytest.mark.asyncio()
    async def test_batch_subscriber_gets_at_most_max_messages(
        self,
    ) -> None:
        broker = SQSBroker()
        batches: list[list[Any]] = []

        @broker.subscriber("orders", batch=True, max_messages=2)
        async def handle(body: list[int], msg: SQSBatchMessage) -> None:
            batches.append(body)

        async with TestSQSBroker(broker) as br:
            await br.publish_batch(1, 2, 3, queue="orders")
            await br.publish(4, "orders")

        assert batches == [[1, 2], [3], [4]]

    @pytest.mark.asyncio()
    async def test_unhandled_queue_keeps_messages_for_get_one(
        self,
    ) -> None:
        broker = SQSBroker()
        subscriber = broker.subscriber("inbox")

        async with TestSQSBroker(broker) as br:
            await br.publish({"id": 1}, "inbox", headers={"kind": "test"})
            await subscriber.start()
            msg = await subscriber.get_one(timeout=1)
            assert msg is not None
            assert await msg.decode() == {"id": 1}
            assert msg.headers["kind"] == "test"
            assert await subscriber.get_one(timeout=0.1) is None

    @pytest.mark.asyncio()
    async def test_request_returns_the_reply(
        self,
    ) -> None:
        broker = SQSBroker()

        @broker.subscriber("rpc")
        async def handle(msg: str) -> SQSResponse:
            return SQSResponse(f"re: {msg}", headers={"reply": "yes"})

        async with TestSQSBroker(broker) as br:
            response = await br.request("hi", "rpc", correlation_id="cid")

        assert await response.decode() == "re: hi"
        assert (response.correlation_id, response.headers["reply"]) == ("cid", "yes")

    @pytest.mark.asyncio()
    async def test_attribute_limit_applies_as_on_sqs(
        self,
    ) -> None:
        broker = SQSBroker()

        @broker.subscriber("orders")
        async def handle(msg: str) -> None: ...

        async with TestSQSBroker(broker) as br:
            with pytest.raises(ValueError, match="at most 10 attributes"):
                await br.publish("x", "orders", headers={f"h{i}": "v" for i in range(9)})

    @pytest.mark.asyncio()
    async def test_handler_can_take_the_in_memory_client(
        self,
    ) -> None:
        broker = SQSBroker()
        clients: list[Any] = []

        @broker.subscriber("orders")
        async def handle(msg: str, client: Client) -> None:
            clients.append(client)

        async with TestSQSBroker(broker) as br:
            await br.publish("x", "orders")

        (client,) = clients
        assert await client.receive_message(
            QueueUrl="orders", MaxNumberOfMessages=1, WaitTimeSeconds=0
        ) == {"Messages": []}

    @pytest.mark.asyncio()
    async def test_message_no_handler_accepts_is_reported_without_its_content(
        self,
    ) -> None:
        # FastStream puts the raw message in this error, and logs it.
        broker = SQSBroker()

        subscriber = broker.subscriber("orders")

        @subscriber(filter=lambda m: m.content_type == "application/json")
        async def handle(msg: str) -> None: ...

        async with TestSQSBroker(broker) as br:
            with pytest.raises(SubscriberNotFound) as raised:
                await br.publish("card 4111", "orders", headers={"token": "secret"})

        assert "SQSRawMessage(message_id=" in str(raised.value)
        for content in ("4111", "secret", "ReceiptHandle"):
            assert content not in str(raised.value)

    @pytest.mark.asyncio()
    async def test_subscriber_with_a_handler_cannot_be_iterated(
        self,
    ) -> None:
        # Iteration would take messages from the handler.
        broker = SQSBroker()

        subscriber = broker.subscriber("orders")

        @subscriber
        async def handle(msg: str) -> None: ...

        async with TestSQSBroker(broker):
            with pytest.raises(AssertionError, match="iterator"), anyio.fail_after(5):
                async for _ in subscriber:
                    pass
