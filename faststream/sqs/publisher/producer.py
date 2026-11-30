from typing import TYPE_CHECKING, Any, Optional, cast

from botocore.exceptions import BotoCoreError, ClientError
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException, IncorrectState
from faststream.sqs.exceptions import BatchEntryError, SQSBatchError
from faststream.sqs.helpers.batch import BATCH_LIMIT, entry_errors
from faststream.sqs.parser import SQSParser, encode_attributes, encode_body
from faststream.sqs.response import SQSPublishCommand
from faststream.sqs.schemas import queue_name

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto
    from types_aiobotocore_sqs.type_defs import (
        SendMessageBatchRequestEntryTypeDef,
        SendMessageBatchResultEntryTypeDef,
        SendMessageRequestQueueSendMessageTypeDef,
        SendMessageResultTypeDef,
    )

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import AsyncCallable, CustomCallable
    from faststream.sqs.helpers.connection import SQSConnection

REQUEST_NOT_SUPPORTED = (
    "SQS has no reply channel for a request. Publish with `reply_to` naming a queue "
    "your service consumes, and read the reply there. TestSQSBroker supports "
    "request() in tests.\n"
    "See: https://faststream.ag2.ai/latest/sqs/publishing/#replies"
)


_SEND_BATCH = "SendMessageBatch"


class SQSProducer(ProducerProto[SQSPublishCommand]):
    """Publishes through the broker's SQS client."""

    __slots__ = ("_connection", "_decoder", "_parser", "codec", "serializer")

    _parser: "AsyncCallable"
    _decoder: "AsyncCallable"

    def __init__(
        self,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
    ) -> None:
        self._connection: SQSConnection | None = None
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()
        default = SQSParser()
        self._parser = ParserComposition(parser, default.parse_message)
        self._decoder = ParserComposition(decoder, default.decode_message)

    def connect(
        self,
        connection: "SQSConnection",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"],
    ) -> None:
        """Publish through `connection` with the broker's codec and serializer."""
        self._connection = connection
        self.serializer = serializer
        self.codec = codec or DefaultCodec()

    def disconnect(self) -> None:
        """Stop publishing; a publish raises until the broker connects again."""
        self._connection = None

    @property
    def connection(self) -> "SQSConnection":
        """The connection; raises before the broker connects."""
        if self._connection is None:
            msg = "The SQS producer is not connected. Call broker.connect() first."
            raise IncorrectState(msg)
        return self._connection

    async def build_entries(
        self, cmd: SQSPublishCommand
    ) -> list["SendMessageBatchRequestEntryTypeDef"]:
        """One batch entry per body of the command, `Id` being its position.

        Raises:
            ValueError: SQS would refuse the messages: a FIFO queue without a message
                group or with a delay, more attributes than SQS allows, or an empty
                header. The test broker sends nothing to SQS, so these are checked
                here for it too.
            TypeError: a header value has no SQS attribute type.
        """
        # A single publish of `None` is one message with an empty body, not no message.
        bodies = cmd.batch_bodies if cmd.extra_bodies else (cmd.body,)
        if len(bodies) > 1 and cmd.message_deduplication_id:
            msg = (
                "A batch cannot share one message_deduplication_id: "
                "SQS would keep only its first message."
            )
            raise ValueError(msg)
        if queue_name(cmd.destination).endswith(".fifo"):
            if cmd.message_group_id is None:
                msg = (
                    f"A message for the FIFO queue {cmd.destination!r} "
                    "needs a message_group_id."
                )
                raise ValueError(msg)
            if cmd.delay_seconds:
                msg = (
                    f"A message for the FIFO queue {cmd.destination!r} cannot set "
                    "delay_seconds; set the delay on the queue."
                )
                raise ValueError(msg)
        entries: list[SendMessageBatchRequestEntryTypeDef] = []
        for index, body in enumerate(bodies):
            data, content_type = await self.codec.encode(body, self.serializer)
            text, body_encoding = encode_body(data)
            entry: SendMessageBatchRequestEntryTypeDef = {
                "Id": str(index),
                "MessageBody": text,
                "MessageAttributes": encode_attributes(
                    cmd.headers,
                    content_type=content_type,
                    correlation_id=cmd.correlation_id,
                    reply_to=cmd.reply_to,
                    body_encoding=body_encoding,
                ),
            }
            if cmd.message_group_id is not None:
                entry["MessageGroupId"] = cmd.message_group_id
            if cmd.message_deduplication_id is not None:
                entry["MessageDeduplicationId"] = cmd.message_deduplication_id
            if cmd.delay_seconds is not None:
                entry["DelaySeconds"] = cmd.delay_seconds
            entries.append(entry)
        return entries

    @override
    async def publish(self, cmd: SQSPublishCommand) -> "SendMessageResultTypeDef":
        """Send one message; returns the `SendMessage` response."""
        # An unconnected broker fails before the encoding work.
        connection = self.connection
        (entry,) = await self.build_entries(cmd)
        message = cast(
            "SendMessageRequestQueueSendMessageTypeDef",
            {k: v for k, v in entry.items() if k != "Id"},
        )
        url = await connection.queue_url(cmd.destination)
        return await connection.client.send_message(QueueUrl=url, **message)

    @override
    async def publish_batch(
        self, cmd: SQSPublishCommand
    ) -> list["SendMessageBatchResultEntryTypeDef"]:
        """Send every body, ten per request; returns each message's result, in order.

        Raises:
            SQSBatchError: not every message was sent. When SQS refuses single
                entries, the other requests are still sent. When a request after the
                first fails as a whole, sending stops there, so a FIFO queue never
                gets later messages without the earlier ones. Either way the error
                lists the messages sent, refused and not attempted.
            ClientError: the first request failed, as botocore raises it.
            BotoCoreError: the first request failed, as botocore raises it.
        """
        connection = self.connection
        entries = await self.build_entries(cmd)
        url = await connection.queue_url(cmd.destination)
        succeeded: dict[int, SendMessageBatchResultEntryTypeDef] = {}
        failed: list[BatchEntryError] = []
        for start in range(0, len(entries), BATCH_LIMIT):
            chunk = entries[start : start + BATCH_LIMIT]
            try:
                response = await connection.client.send_message_batch(
                    QueueUrl=url, Entries=chunk
                )
            except (ClientError, BotoCoreError) as error:
                if start == 0:
                    # No request went through yet, so the driver's error says it all.
                    raise
                failed.extend(_request_errors(error, chunk))
                not_attempted = range(start + len(chunk), len(entries))
                raise SQSBatchError(
                    _SEND_BATCH, failed, _message_ids(succeeded), not_attempted
                ) from error
            succeeded.update((int(e["Id"]), e) for e in response.get("Successful", []))
            failed.extend(entry_errors(response.get("Failed", [])))
        if failed:
            raise SQSBatchError(_SEND_BATCH, failed, _message_ids(succeeded))
        return [succeeded[index] for index in range(len(entries))]

    @override
    async def request(self, cmd: SQSPublishCommand) -> Any:
        raise FeatureNotSupportedException(REQUEST_NOT_SUPPORTED)


def _message_ids(
    succeeded: "dict[int, SendMessageBatchResultEntryTypeDef]",
) -> dict[int, str]:
    return {index: entry["MessageId"] for index, entry in succeeded.items()}


def _request_errors(
    error: ClientError | BotoCoreError,
    entries: "list[SendMessageBatchRequestEntryTypeDef]",
) -> list[BatchEntryError]:
    """Every entry of a request that failed as a whole, with that failure's code."""
    if isinstance(error, ClientError):
        details = error.response.get("Error", {})
        code = details.get("Code", type(error).__name__)
        message = details.get("Message", str(error))
        sender_fault = details.get("Type") == "Sender"
    else:
        code, message, sender_fault = type(error).__name__, str(error), False
    return [
        BatchEntryError(
            index=int(entry["Id"]), code=code, message=message, sender_fault=sender_fault
        )
        for entry in entries
    ]


class FakeSQSProducer(SQSProducer):
    """The producer of a broker that is not connected: every publish fails loudly."""

    __slots__ = ()

    def __bool__(self) -> bool:
        """False, as FastStream's own placeholder producers are."""
        return False
