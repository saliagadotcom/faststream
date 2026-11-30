from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Union

from typing_extensions import override

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream.response.publish_type import PublishType
from faststream.sqs.response import SQSPublishCommand

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import SendMessageResultTypeDef

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import PublisherMiddleware
    from faststream.response.response import PublishCommand
    from faststream.sqs.configs import SQSBrokerConfig
    from faststream.sqs.schemas import SQSQueue

    from .config import SQSPublisherConfig


class SQSPublisher(PublisherUsecase):
    """Publisher for SQS queues."""

    __slots__ = (
        "_queue",
        "delay_seconds",
        "headers",
        "message_group_id",
    )

    _outer_config: "SQSBrokerConfig"

    def __init__(
        self,
        config: "SQSPublisherConfig",
        specification: "PublisherSpecification[Any, Any]",
    ) -> None:
        super().__init__(config, specification)

        self._queue = config.queue
        self.headers = config.headers or {}
        self.message_group_id = config.message_group_id
        self.delay_seconds = config.delay_seconds

    @property
    def queue(self) -> "SQSQueue":
        """The queue this Publisher was declared with, router prefix included."""
        return self._queue.add_prefix(self._outer_config.prefix)

    @override
    async def start(self) -> None:
        await super().start()

        if self._queue.declare:
            await self._outer_config.connection.declare(self.queue)

    @override
    async def publish(
        self,
        message: "SendableMessage" = None,
        queue: str = "",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        message_deduplication_id: str | None = None,
        delay_seconds: int | None = None,
    ) -> "SendMessageResultTypeDef":
        """Send a message.

        Args:
            message: Message body to send.
            queue: A queue other than this publisher's, by name or URL.
            headers: Message attributes, added to the publisher's own.
            correlation_id: Correlation ID for message tracing.
            reply_to: The queue a consumer sends its reply to.
            message_group_id: The message group, for a FIFO queue; the publisher's
                by default.
            message_deduplication_id: The deduplication ID, for a FIFO queue.
            delay_seconds: Seconds before the first delivery; standard queues only.

        Returns:
            The `SendMessage` response of the driver; its `MessageId` is the ID SQS
            assigned.
        """
        cmd = SQSPublishCommand(
            message,
            queue=queue or self.queue.name,
            headers=self.headers | (headers or {}),
            correlation_id=correlation_id or self._outer_config.id_generator(),
            reply_to=reply_to,
            message_group_id=message_group_id or self.message_group_id,
            message_deduplication_id=message_deduplication_id,
            delay_seconds=(
                delay_seconds if delay_seconds is not None else self.delay_seconds
            ),
            _publish_type=PublishType.PUBLISH,
        )

        result: SendMessageResultTypeDef = await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=(),
        )
        return result

    @override
    async def _publish(
        self,
        cmd: Union["PublishCommand", "SQSPublishCommand"],
        *,
        _extra_middlewares: Iterable["PublisherMiddleware"],
    ) -> None:
        """Called in subscriber flow only."""
        cmd = SQSPublishCommand.from_cmd(cmd)

        cmd.destination = self.queue.name
        cmd.add_headers(self.headers, override=False)
        cmd.message_group_id = cmd.message_group_id or self.message_group_id
        if cmd.delay_seconds is None:
            cmd.delay_seconds = self.delay_seconds

        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=_extra_middlewares,
        )

    @override
    async def request(
        self,
        message: "SendableMessage" = None,
        queue: str = "",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        timeout: float | None = 0.5,
    ) -> Any:
        """Send a message and wait for its reply; `TestSQSBroker` only."""
        cmd = SQSPublishCommand(
            message,
            queue=queue or self.queue.name,
            headers=self.headers | (headers or {}),
            correlation_id=correlation_id or self._outer_config.id_generator(),
            message_group_id=self.message_group_id,
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        return await self._basic_request(
            cmd,
            producer=self._outer_config.producer,
        )
