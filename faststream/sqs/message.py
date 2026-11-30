from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from typing_extensions import override

from faststream.message import StreamMessage

if TYPE_CHECKING:
    from collections.abc import Sequence

    from types_aiobotocore_sqs.type_defs import MessageTypeDef


class Settler(Protocol):
    """Settles the messages of one subscriber with SQS."""

    async def ack(self, messages: "Sequence[SQSRawMessage]") -> None:
        """Delete the messages."""
        ...

    async def nack(self, messages: "Sequence[SQSRawMessage]", delay: int) -> None:
        """Make the messages visible again after `delay` seconds."""
        ...

    async def reject(self, messages: "Sequence[SQSRawMessage]") -> None:
        """Leave the messages to reappear after their visibility timeout."""
        ...


@dataclass(eq=False, slots=True, repr=False)
class SQSRawMessage:
    """One received message: what `ReceiveMessage` returned, and its queue."""

    message: "MessageTypeDef"
    queue_url: str
    settler: Settler

    @override
    def __repr__(self) -> str:
        # FastStream logs a raw message no handler accepts: the body, the attributes
        # and the receipt handle stay out of logs.
        return (
            f"{type(self).__name__}"
            f"(message_id={self.message_id!r}, queue_url={self.queue_url!r})"
        )

    @property
    def receipt_handle(self) -> str:
        """The handle this receive settles the message by."""
        return self.message.get("ReceiptHandle", "")

    @property
    def message_id(self) -> str:
        """The id SQS gave the message when it was sent."""
        return self.message.get("MessageId", "")

    @property
    def system_attributes(self) -> dict[str, str]:
        """System attributes such as `ApproximateReceiveCount` and `MessageGroupId`."""
        return {
            str(name): value for name, value in self.message.get("Attributes", {}).items()
        }


class SQSMessage(StreamMessage[SQSRawMessage]):
    """An SQS message in a handler.

    `ack` deletes the message. `nack` makes it visible again, by default at once.
    `reject` calls SQS not at all: the message reappears after its visibility timeout
    and counts as received once more, so the queue's redrive policy moves a message that
    keeps failing to the dead-letter queue. Without a redrive policy it is retried until
    it expires.
    """

    @property
    def receive_count(self) -> int:
        """How often SQS has delivered the message, this delivery included."""
        return int(self.raw_message.system_attributes.get("ApproximateReceiveCount", "1"))

    @property
    def message_group_id(self) -> str | None:
        """The message group of a FIFO queue message."""
        return self.raw_message.system_attributes.get("MessageGroupId")

    @property
    def message_deduplication_id(self) -> str | None:
        """The deduplication id of a FIFO queue message."""
        return self.raw_message.system_attributes.get("MessageDeduplicationId")

    @property
    def sequence_number(self) -> str | None:
        """The position of a FIFO queue message in its group."""
        return self.raw_message.system_attributes.get("SequenceNumber")

    @override
    async def ack(self) -> None:
        if self.committed is None:
            await self.raw_message.settler.ack((self.raw_message,))
        await super().ack()

    @override
    async def nack(self, delay: int = 0) -> None:
        """Make the message visible again after `delay` seconds."""
        if self.committed is None:
            await self.raw_message.settler.nack((self.raw_message,), delay)
        await super().nack()

    @override
    async def reject(self) -> None:
        if self.committed is None:
            await self.raw_message.settler.reject((self.raw_message,))
        await super().reject()


class SQSBatchMessage(StreamMessage[list[SQSRawMessage]]):
    """Messages received together and handled as one list; settling settles all of them."""

    @override
    async def ack(self) -> None:
        if self.committed is None and self.raw_message:
            await self.raw_message[0].settler.ack(self.raw_message)
        await super().ack()

    @override
    async def nack(self, delay: int = 0) -> None:
        """Make the messages visible again after `delay` seconds."""
        if self.committed is None and self.raw_message:
            await self.raw_message[0].settler.nack(self.raw_message, delay)
        await super().nack()

    @override
    async def reject(self) -> None:
        if self.committed is None and self.raw_message:
            await self.raw_message[0].settler.reject(self.raw_message)
        await super().reject()
