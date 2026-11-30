import json
from collections.abc import Callable
from typing import TYPE_CHECKING

import pytest
from botocore.exceptions import ClientError

from faststream.sqs import RedrivePolicy, SQSQueue, SQSRouter

from .basic import emulator_broker

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient


async def attributes(sqs: "SQSClient", name: str) -> dict[str, str]:
    url = (await sqs.get_queue_url(QueueName=name))["QueueUrl"]
    response = await sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])
    return {str(name): value for name, value in response["Attributes"].items()}


@pytest.mark.sqs()
class TestDeclare:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_subscriber_declares_its_queue_and_dead_letter_queue(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()

        @broker.subscriber(
            SQSQueue(
                queue,
                declare=True,
                visibility_timeout=45,
                message_retention_period=3600,
                delay_seconds=2,
                redrive_policy=RedrivePolicy(
                    dead_letter_queue=f"{queue}-dlq", max_receive_count=4
                ),
                attributes={"ReceiveMessageWaitTimeSeconds": "5"},
                tags={"team": "dart"},
            )
        )
        async def handle(msg: str) -> None: ...

        async with broker:
            await broker.start()

        declared = await attributes(sqs, queue)
        dead_letters = await attributes(sqs, f"{queue}-dlq")
        dead_letter_arn = dead_letters["QueueArn"]
        # A dead-lettered message keeps its first enqueue time, so the dead-letter queue
        # keeps it longest.
        assert dead_letters["MessageRetentionPeriod"] == str(14 * 24 * 60 * 60)
        assert {
            k: declared[k]
            for k in ("VisibilityTimeout", "MessageRetentionPeriod", "DelaySeconds")
        } == {
            "VisibilityTimeout": "45",
            "MessageRetentionPeriod": "3600",
            "DelaySeconds": "2",
        }
        assert declared["ReceiveMessageWaitTimeSeconds"] == "5"
        assert json.loads(declared["RedrivePolicy"]) == {
            "deadLetterTargetArn": dead_letter_arn,
            "maxReceiveCount": 4,
        }
        url = (await sqs.get_queue_url(QueueName=queue))["QueueUrl"]
        assert (await sqs.list_queue_tags(QueueUrl=url))["Tags"] == {"team": "dart"}

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_fifo_queue_declares_a_fifo_dead_letter_queue_by_its_name(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        async with broker:
            await broker.declare_queue(
                SQSQueue(
                    f"{queue}.fifo",
                    redrive_policy=RedrivePolicy(
                        dead_letter_queue=f"{queue}-dlq.fifo", max_receive_count=2
                    ),
                    content_based_deduplication=True,
                )
            )

        assert (await attributes(sqs, f"{queue}.fifo"))[
            "ContentBasedDeduplication"
        ] == "true"
        assert (await attributes(sqs, f"{queue}-dlq.fifo"))["FifoQueue"] == "true"

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_dead_letter_queue_given_by_arn_or_url_is_used_as_is(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        dead_letter_url = (await sqs.create_queue(QueueName=f"{queue}-dlq"))["QueueUrl"]
        dead_letter_arn = (await attributes(sqs, f"{queue}-dlq"))["QueueArn"]
        broker = emulator_broker()
        async with broker:
            for name, target in (("arn", dead_letter_arn), ("url", dead_letter_url)):
                await broker.declare_queue(
                    SQSQueue(
                        f"{queue}-{name}",
                        redrive_policy=RedrivePolicy(
                            dead_letter_queue=target, max_receive_count=3
                        ),
                    )
                )
                policy = json.loads(
                    (await attributes(sqs, f"{queue}-{name}"))["RedrivePolicy"]
                )
                assert policy["deadLetterTargetArn"] == dead_letter_arn

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_publisher_declares_its_queue_on_start(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        broker.publisher(SQSQueue(queue, declare=True, delay_seconds=1))

        async with broker:
            await broker.start()

        assert (await attributes(sqs, queue))["DelaySeconds"] == "1"

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_queues_are_not_created_unless_declared(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        publisher = broker.publisher(queue)

        async with broker:
            await broker.start()
            with pytest.raises(ClientError, match="NonExistentQueue"):
                await publisher.publish("to a queue nobody created")

        queues = (await sqs.list_queues(QueueNamePrefix=queue)).get("QueueUrls", [])
        assert queues == []


@pytest.mark.sqs()
class TestRouterPrefix:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_router_prefix_names_the_queue(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        router = SQSRouter(prefix="team_")

        @router.subscriber(SQSQueue(queue, declare=True))
        async def handle(msg: str) -> None: ...

        broker = emulator_broker(routers=[router])
        async with broker:
            await broker.start()

        assert "QueueArn" in await attributes(sqs, f"team_{queue}")

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_router_prefix_names_the_dead_letter_queue_too(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        router = SQSRouter(prefix="team_")
        policy = RedrivePolicy(dead_letter_queue=f"{queue}-dlq", max_receive_count=2)

        @router.subscriber(SQSQueue(queue, declare=True, redrive_policy=policy))
        async def handle(msg: str) -> None: ...

        broker = emulator_broker(routers=[router])
        async with broker:
            await broker.start()

        # Two teams that share a queue name do not share its dead-letter queue.
        declared = json.loads((await attributes(sqs, f"team_{queue}"))["RedrivePolicy"])
        assert (
            declared["deadLetterTargetArn"]
            == (await attributes(sqs, f"team_{queue}-dlq"))["QueueArn"]
        )
        assert (await sqs.list_queues(QueueNamePrefix=f"{queue}-dlq")).get(
            "QueueUrls", []
        ) == []

    def test_router_prefix_leaves_a_url_alone(
        self,
    ) -> None:
        url = "https://sqs.us-east-1.amazonaws.com/123456789012/orders"
        assert SQSQueue(url).add_prefix("team_").name == url
        assert SQSQueue("orders").add_prefix("team_").name == "team_orders"

    @pytest.mark.parametrize(
        "dead_letter_queue",
        (
            pytest.param(
                "https://sqs.us-east-1.amazonaws.com/123456789012/orders-dlq",
                id="url",
            ),
            pytest.param("arn:aws:sqs:us-east-1:123456789012:orders-dlq", id="arn"),
        ),
    )
    def test_router_prefix_leaves_a_dead_letter_queue_url_or_arn_alone(
        self, dead_letter_queue: str
    ) -> None:
        policy = RedrivePolicy(dead_letter_queue=dead_letter_queue, max_receive_count=2)
        prefixed = SQSQueue("orders", redrive_policy=policy).add_prefix("team_")
        assert (prefixed.name, prefixed.redrive_policy) == ("team_orders", policy)


@pytest.mark.sqs()
class TestQueueValidation:
    @pytest.mark.parametrize(
        ("queue", "error"),
        (
            pytest.param(lambda: SQSQueue(""), "needs a name", id="empty"),
            pytest.param(
                lambda: SQSQueue("https://sqs.us-east-1.amazonaws.com/1/q", declare=True),
                "not its URL",
                id="declared URL",
            ),
        ),
    )
    def test_queue_declaration_is_validated(
        self,
        queue: Callable[[], SQSQueue],
        error: str,
    ) -> None:
        with pytest.raises(ValueError, match=error):
            queue()
