import asyncio
from typing import TYPE_CHECKING

import pytest

from faststream import AckPolicy
from faststream.sqs import SQSBroker, SQSMessage, SQSQueue, TestSQSBroker

from .basic import counts, emulator_broker, wait_until

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient


@pytest.fixture()
def fifo(queue: str) -> str:
    return f"{queue}.fifo"


@pytest.mark.sqs()
class TestFifo:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_order_is_kept_within_each_group(self, fifo: str) -> None:
        broker = emulator_broker()
        handled: list[tuple[str, str]] = []

        @broker.subscriber(SQSQueue(fifo, declare=True), wait_time_seconds=1)
        async def handle(body: str, msg: SQSMessage) -> None:
            assert msg.message_group_id is not None
            handled.append((msg.message_group_id, body))

        async with broker:
            await broker.declare_queue(SQSQueue(fifo))
            for n in range(4):
                for group in ("a", "b"):
                    await broker.publish(
                        f"{group}{n}",
                        fifo,
                        message_group_id=group,
                        message_deduplication_id=f"{group}{n}",
                    )
            await broker.start()

            async def all_handled() -> bool:
                return len(handled) == 8

            await wait_until(all_handled)

        for group in ("a", "b"):
            assert [body for g, body in handled if g == group] == [
                f"{group}{n}" for n in range(4)
            ]

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_duplicates_are_dropped(self, fifo: str, sqs: "SQSClient") -> None:
        broker = emulator_broker()
        async with broker:
            url = await broker.declare_queue(SQSQueue(fifo, declare=True))
            await broker.publish(
                "once", fifo, message_group_id="g", message_deduplication_id="same"
            )
            await broker.publish(
                "twice", fifo, message_group_id="g", message_deduplication_id="same"
            )

        (message,) = (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10))[
            "Messages"
        ]
        assert message.get("Body") == "once"

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_content_based_deduplication(self, fifo: str, sqs: "SQSClient") -> None:
        broker = emulator_broker()
        async with broker:
            url = await broker.declare_queue(
                SQSQueue(fifo, declare=True, content_based_deduplication=True)
            )
            await broker.publish("same body", fifo, message_group_id="g")
            await broker.publish("same body", fifo, message_group_id="g")
            await broker.publish("other body", fifo, message_group_id="g")

        assert await counts(sqs, url) == (2, 0)

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_nack_in_the_middle_of_a_group_holds_the_rest_back(
        self, fifo: str
    ) -> None:
        broker = emulator_broker()
        handled: list[str] = []

        @broker.subscriber(
            SQSQueue(fifo, declare=True), wait_time_seconds=1, ack_policy=AckPolicy.MANUAL
        )
        async def handle(body: str, msg: SQSMessage) -> None:
            handled.append(body)
            if body == "2" and handled.count("2") == 1:
                await msg.nack(delay=1)
            else:
                await msg.ack()

        async with broker:
            await broker.declare_queue(SQSQueue(fifo))
            for n in range(1, 4):
                await broker.publish(
                    str(n), fifo, message_group_id="g", message_deduplication_id=str(n)
                )
            await broker.start()

            async def all_handled() -> bool:
                return handled.count("3") == 1

            await wait_until(all_handled)

        # While the nacked message waits, its group is locked: 3 never overtakes 2.
        assert handled == ["1", "2", "2", "3"]

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_publisher_default_message_group(self, fifo: str) -> None:
        broker = emulator_broker()
        received: asyncio.Future[str | None] = asyncio.get_running_loop().create_future()
        publisher = broker.publisher(
            SQSQueue(fifo, declare=True, content_based_deduplication=True),
            message_group_id="g",
        )

        @broker.subscriber(SQSQueue(fifo), wait_time_seconds=1)
        async def handle(msg: SQSMessage) -> None:
            received.set_result(msg.message_group_id)

        async with broker:
            await broker.declare_queue(
                SQSQueue(fifo, declare=True, content_based_deduplication=True)
            )
            await broker.start()
            await publisher.publish("grouped")
            assert await asyncio.wait_for(received, 5) == "g"

    @pytest.mark.asyncio()
    async def test_fifo_attributes_reach_the_handler_under_the_test_broker(
        self,
    ) -> None:
        broker = SQSBroker()
        seen: list[tuple[str | None, str | None]] = []

        @broker.subscriber("orders.fifo")
        async def handle(msg: SQSMessage) -> None:
            seen.append((msg.message_group_id, msg.message_deduplication_id))

        async with TestSQSBroker(broker) as br:
            await br.publish(
                "x", "orders.fifo", message_group_id="g", message_deduplication_id="d"
            )

        assert seen == [("g", "d")]
