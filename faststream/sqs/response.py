from typing import TYPE_CHECKING, Any

from typing_extensions import Self, override

from faststream.response.publish_type import PublishType
from faststream.response.response import BatchPublishCommand, PublishCommand, Response

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage


class SQSResponse(Response):
    """A handler result with the SQS send options of what is published from it.

    Args:
        body: the message body.
        headers: message attributes.
        correlation_id: the correlation id; the incoming message's when omitted.
        message_group_id: the message group, for a FIFO queue.
        message_deduplication_id: the deduplication id, for a FIFO queue.
        delay_seconds: seconds before the first delivery; standard queues only.
    """

    def __init__(
        self,
        body: "SendableMessage",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        message_group_id: str | None = None,
        message_deduplication_id: str | None = None,
        delay_seconds: int | None = None,
    ) -> None:
        super().__init__(body=body, headers=headers, correlation_id=correlation_id)
        self.message_group_id = message_group_id
        self.message_deduplication_id = message_deduplication_id
        self.delay_seconds = delay_seconds

    @override
    def as_publish_command(self) -> "SQSPublishCommand":
        return SQSPublishCommand(
            self.body,
            headers=self.headers,
            correlation_id=self.correlation_id,
            message_group_id=self.message_group_id,
            message_deduplication_id=self.message_deduplication_id,
            delay_seconds=self.delay_seconds,
            _publish_type=PublishType.PUBLISH,
        )


class SQSPublishCommand(BatchPublishCommand):
    """The bodies, queue and send options of one publish."""

    def __init__(
        self,
        message: "SendableMessage",
        /,
        *messages: "SendableMessage",
        queue: str = "",
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        message_deduplication_id: str | None = None,
        delay_seconds: int | None = None,
        timeout: float | None = None,
        _publish_type: PublishType,
    ) -> None:
        super().__init__(
            message,
            *messages,
            destination=queue,
            headers=headers,
            correlation_id=correlation_id,
            reply_to=reply_to,
            _publish_type=_publish_type,
        )
        self.message_group_id = message_group_id
        self.message_deduplication_id = message_deduplication_id
        self.delay_seconds = delay_seconds
        self.timeout = timeout

    @classmethod
    @override
    def from_cmd(
        cls,
        cmd: "PublishCommand | SQSPublishCommand",
        *,
        batch: bool = False,
    ) -> Self:
        """The SQS command for a command any FastStream publisher built."""
        if isinstance(cmd, cls):
            return cmd
        body, extra_bodies = cls._parse_bodies(cmd.body, batch=batch)
        return cls(
            body,
            *extra_bodies,
            queue=cmd.destination,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            reply_to=cmd.reply_to,
            message_group_id=getattr(cmd, "message_group_id", None),
            message_deduplication_id=getattr(cmd, "message_deduplication_id", None),
            delay_seconds=getattr(cmd, "delay_seconds", None),
            timeout=getattr(cmd, "timeout", None),
            _publish_type=cmd.publish_type,
        )

    @override
    def __repr__(self) -> str:
        # Bodies and headers are message content, which stays out of logs.
        fields = [f"queue={self.destination!r}", f"messages={1 + len(self.extra_bodies)}"]
        fields.extend(
            f"{name}={value!r}"
            for name in (
                "reply_to",
                "message_group_id",
                "message_deduplication_id",
                "delay_seconds",
            )
            if (value := getattr(self, name))
        )
        fields.append(f"correlation_id={self.correlation_id!r}")
        return f"{self.__class__.__name__}({', '.join(fields)})"
