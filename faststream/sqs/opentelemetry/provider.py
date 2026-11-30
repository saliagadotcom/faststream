from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Union, cast

from opentelemetry.semconv.trace import SpanAttributes
from typing_extensions import override

from faststream._internal.types import MsgType
from faststream.opentelemetry import TelemetrySettingsProvider
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.sqs.response import SQSPublishCommand
from faststream.sqs.schemas import queue_name

if TYPE_CHECKING:
    from faststream.message import StreamMessage
    from faststream.sqs.message import SQSRawMessage


class BaseSQSTelemetrySettingsProvider(
    TelemetrySettingsProvider[MsgType, SQSPublishCommand],
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "aws_sqs"

    def get_publish_attrs_from_cmd(
        self,
        cmd: SQSPublishCommand,
    ) -> dict[str, Any]:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_DESTINATION_NAME: queue_name(cmd.destination),
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: cmd.correlation_id,
        }

    @override
    def get_publish_destination_name(
        self,
        cmd: SQSPublishCommand,
    ) -> str:
        return queue_name(cmd.destination)


class SQSTelemetrySettingsProvider(
    BaseSQSTelemetrySettingsProvider["SQSRawMessage"],
):
    __slots__ = ()

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[SQSRawMessage]",
    ) -> dict[str, Any]:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(msg.body),
            MESSAGING_DESTINATION_PUBLISH_NAME: queue_name(msg.raw_message.queue_url),
        }

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[SQSRawMessage]",
    ) -> str:
        return queue_name(msg.raw_message.queue_url)


class BatchSQSTelemetrySettingsProvider(
    BaseSQSTelemetrySettingsProvider[list["SQSRawMessage"]],
):
    __slots__ = ()

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[list[SQSRawMessage]]",
    ) -> dict[str, Any]:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(
                bytearray().join(cast("Sequence[bytes]", msg.body)),
            ),
            SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT: len(msg.raw_message),
            MESSAGING_DESTINATION_PUBLISH_NAME: self.get_consume_destination_name(msg),
        }

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[list[SQSRawMessage]]",
    ) -> str:
        return queue_name(msg.raw_message[0].queue_url)


def telemetry_attributes_provider_factory(
    msg: Union["SQSRawMessage", Sequence["SQSRawMessage"], None],
) -> SQSTelemetrySettingsProvider | BatchSQSTelemetrySettingsProvider:
    if isinstance(msg, Sequence):
        return BatchSQSTelemetrySettingsProvider()
    return SQSTelemetrySettingsProvider()
