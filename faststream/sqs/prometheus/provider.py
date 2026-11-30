from collections.abc import Sequence
from typing import TYPE_CHECKING, Union, cast

from typing_extensions import override

from faststream.message.message import MsgType, StreamMessage
from faststream.prometheus import MetricsSettingsProvider
from faststream.sqs.response import SQSPublishCommand
from faststream.sqs.schemas import queue_name

if TYPE_CHECKING:
    from faststream.prometheus import ConsumeAttrs
    from faststream.sqs.message import SQSRawMessage


class BaseSQSMetricsSettingsProvider(
    MetricsSettingsProvider[MsgType, SQSPublishCommand],
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "aws_sqs"

    @override
    def get_publish_destination_name_from_cmd(
        self,
        cmd: SQSPublishCommand,
    ) -> str:
        return queue_name(cmd.destination)


class SQSMetricsSettingsProvider(BaseSQSMetricsSettingsProvider["SQSRawMessage"]):
    __slots__ = ()

    @override
    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[SQSRawMessage]",
    ) -> "ConsumeAttrs":
        return {
            "destination_name": queue_name(msg.raw_message.queue_url),
            "message_size": len(msg.body),
            "messages_count": 1,
        }


class BatchSQSMetricsSettingsProvider(
    BaseSQSMetricsSettingsProvider[list["SQSRawMessage"]],
):
    __slots__ = ()

    @override
    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[list[SQSRawMessage]]",
    ) -> "ConsumeAttrs":
        return {
            "destination_name": queue_name(msg.raw_message[0].queue_url),
            "message_size": len(bytearray().join(cast("Sequence[bytes]", msg.body))),
            "messages_count": len(msg.raw_message),
        }


def settings_provider_factory(
    msg: Union["SQSRawMessage", Sequence["SQSRawMessage"], None],
) -> SQSMetricsSettingsProvider | BatchSQSMetricsSettingsProvider:
    if isinstance(msg, Sequence):
        return BatchSQSMetricsSettingsProvider()
    return SQSMetricsSettingsProvider()
