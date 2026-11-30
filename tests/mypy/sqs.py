from types_aiobotocore_sqs.type_defs import (
    SendMessageBatchResultEntryTypeDef,
    SendMessageResultTypeDef,
)
from typing_extensions import assert_type

from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper
from faststream.sqs import (
    RedrivePolicy,
    SQSBroker,
    SQSQueue,
    SQSRouter,
    TestSQSBroker,
)
from faststream.sqs.message import SQSBatchMessage, SQSMessage
from faststream.sqs.subscriber import BatchSubscriber, DefaultSubscriber

SQSBroker()
SQSBroker(region_name="us-east-1", endpoint_url="http://localhost:4566")
SQSBroker(graceful_timeout=5.0, poll_stop_timeout=0.5)


async def check_multiple_test_brokers() -> None:
    async with TestSQSBroker(SQSBroker()) as br1:
        await br1.publish(None, "test")

    async with TestSQSBroker(
        SQSBroker(),
        SQSBroker(),
    ) as (br1, br2):
        await br1.publish(None, "test")
        await br2.publish(None, "test")


async def check_publish_result_type(broker: SQSBroker) -> None:
    assert_type(await broker.publish(None, "test"), SendMessageResultTypeDef)
    assert_type(
        await broker.publish_batch(1, 2, queue="test"),
        list[SendMessageBatchResultEntryTypeDef],
    )
    assert_type(
        await broker.publisher("test").publish(None),
        SendMessageResultTypeDef,
    )
    assert_type(await broker.declare_queue("test"), str)


async def check_subscriber_message_type(broker: SQSBroker | SQSRouter) -> None:
    subscriber = broker.subscriber("test")
    assert_type(subscriber, DefaultSubscriber)

    message = await subscriber.get_one()
    assert_type(message, SQSMessage | None)

    batch_subscriber = broker.subscriber("test", batch=True)
    assert_type(batch_subscriber, BatchSubscriber)

    batch = await batch_subscriber.get_one()
    assert_type(batch, SQSBatchMessage | None)


def check_queue_declaration(broker: SQSBroker | SQSRouter) -> None:
    queue = SQSQueue(
        "test.fifo",
        declare=True,
        visibility_timeout=60,
        content_based_deduplication=True,
        redrive_policy=RedrivePolicy(
            dead_letter_queue="test-dlq.fifo",
            max_receive_count=3,
        ),
    )

    broker.subscriber(queue)
    broker.publisher(queue, message_group_id="group")


def check_decorated_handler_type(broker: SQSBroker | SQSRouter) -> None:
    # A union-typed `subscriber()` counts as an untyped decorator under strict mypy;
    # a sync handler, since mypy and pyright spell an `async def`'s return differently
    @broker.subscriber("test")
    def handle() -> None: ...

    assert_type(handle, HandlerCallWrapper[[], None])
