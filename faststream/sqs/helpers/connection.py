from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Any, cast

from aiobotocore.config import AioConfig
from aiobotocore.session import AioSession, get_session

from faststream.sqs.schemas import SQSQueue, is_queue_url

if TYPE_CHECKING:
    from collections.abc import Mapping

    from types_aiobotocore_sqs import SQSClient
    from types_aiobotocore_sqs.literals import QueueAttributeNameType

# botocore allows 10 connections, and every subscriber holds one for its long poll:
# a few subscribers would starve each other and every publish.
DEFAULT_MAX_POOL_CONNECTIONS = 100

# The longest SQS keeps a message: 14 days.
MAX_RETENTION_PERIOD = 14 * 24 * 60 * 60


class SQSConnection:
    """An open SQS client and the queue URLs resolved through it.

    Queue names resolve to URLs once, with `GetQueueUrl`; a URL is used as given.
    """

    __slots__ = ("_stack", "_urls", "client")

    def __init__(self, client: "SQSClient") -> None:
        self.client = client
        self._urls: dict[str, str] = {}
        self._stack: AsyncExitStack | None = None

    @classmethod
    async def open(
        cls,
        *,
        session: AioSession | None,
        region_name: str | None,
        endpoint_url: str | None,
        client_config: AioConfig | None,
    ) -> "SQSConnection":
        """Create a client with the session's credentials chain."""
        session = session or get_session()
        config = client_config or AioConfig(
            max_pool_connections=DEFAULT_MAX_POOL_CONNECTIONS
        )
        stack = AsyncExitStack()
        # aiobotocore is untyped; types-aiobotocore-sqs describes the client it returns.
        creator: Any = session.create_client(
            "sqs", region_name=region_name, endpoint_url=endpoint_url, config=config
        )
        client = cast("SQSClient", await stack.enter_async_context(creator))
        connection = cls(client)
        connection._stack = stack
        return connection

    async def close(self) -> None:
        """Close the client when this connection opened it."""
        if self._stack is not None:
            await self._stack.aclose()
            self._stack = None

    async def queue_url(self, queue: str) -> str:
        """The URL of a queue name or URL."""
        if is_queue_url(queue):
            return queue
        if (url := self._urls.get(queue)) is None:
            url = (await self.client.get_queue_url(QueueName=queue))["QueueUrl"]
            self._urls[queue] = url
        return url

    async def declare(self, queue: SQSQueue) -> str:
        """Create a queue and its dead-letter queue, unless they exist.

        Returns:
            The queue URL.
        """
        dead_letter_arn: str | None = None
        if (policy := queue.redrive_policy) is not None:
            dead_letter_arn = await self._dead_letter_arn(policy.dead_letter_queue)
        attributes = cast(
            "Mapping[QueueAttributeNameType, str]",
            queue.queue_attributes(dead_letter_arn),
        )
        if queue.tags:
            response = await self.client.create_queue(
                QueueName=queue.name,
                Attributes=attributes,
                tags=dict(queue.tags),
            )
        else:
            response = await self.client.create_queue(
                QueueName=queue.name,
                Attributes=attributes,
            )
        url = response["QueueUrl"]
        self._urls[queue.name] = url
        return url

    async def _dead_letter_arn(self, dead_letter_queue: str) -> str:
        if dead_letter_queue.startswith("arn:"):
            return dead_letter_queue
        if is_queue_url(dead_letter_queue):
            url = dead_letter_queue
        else:
            # A dead-lettered message keeps its first enqueue time: with the default
            # 4 days, one that failed for days would expire soon after the move.
            url = await self.declare(
                SQSQueue(
                    dead_letter_queue,
                    declare=True,
                    message_retention_period=MAX_RETENTION_PERIOD,
                )
            )
        attributes = await self.client.get_queue_attributes(
            QueueUrl=url, AttributeNames=["QueueArn"]
        )
        return attributes["Attributes"]["QueueArn"]
