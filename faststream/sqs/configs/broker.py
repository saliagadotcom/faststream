from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

from faststream._internal.configs import (
    BrokerConfig,
    UnderlyingDriverAnnotation,
    UnderlyingDriverAnnotations,
)
from faststream.exceptions import IncorrectState
from faststream.sqs.publisher.producer import FakeSQSProducer, SQSProducer

if TYPE_CHECKING:
    from faststream.sqs.helpers.connection import SQSConnection


def _context_annotations_factory() -> UnderlyingDriverAnnotations:
    # `annotations` reaches this module through the broker, so the
    # objects a row needs only exist once the package is built.
    from aiobotocore.client import (  # ruff: ignore[import-outside-top-level]
        AioBaseClient,
    )

    from faststream.sqs import annotations  # ruff: ignore[import-outside-top-level]
    from faststream.sqs.broker.broker import (  # ruff: ignore[import-outside-top-level]
        SQSBroker as SQSBrokerDriver,
    )
    from faststream.sqs.message import (  # ruff: ignore[import-outside-top-level]
        SQSBatchMessage as SQSBatchMessageDriver,
        SQSMessage as SQSMessageDriver,
    )

    return MappingProxyType(
        {
            AioBaseClient: UnderlyingDriverAnnotation(
                type_hint=annotations.Client,
                module="faststream.sqs.annotations",
                name="Client",
            ),
            SQSBrokerDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.SQSBroker,
                module="faststream.sqs.annotations",
                name="SQSBroker",
            ),
            SQSMessageDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.SQSMessage,
                module="faststream.sqs.annotations",
                name="SQSMessage",
            ),
            SQSBatchMessageDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.SQSBatchMessage,
                module="faststream.sqs.annotations",
                name="SQSBatchMessage",
            ),
        },
    )


@dataclass(kw_only=True)
class SQSBrokerConfig(BrokerConfig):
    # Seconds a stopping subscriber waits for its open receive before cancelling it.
    poll_stop_timeout: float = 1.0

    producer: SQSProducer = field(default_factory=FakeSQSProducer)
    _connection: "SQSConnection | None" = field(default=None, init=False, repr=False)

    default_driver_annotations: UnderlyingDriverAnnotations = field(
        default_factory=_context_annotations_factory,
    )

    @property
    def connection(self) -> "SQSConnection":
        if self._connection is None:
            msg = "SQS broker is not connected. Call connect() first."
            raise IncorrectState(msg)
        return self._connection

    def connect(self, connection: "SQSConnection") -> None:
        self._connection = connection
        self.producer.connect(connection, self.fd_config._serializer, self.broker_codec)

    def disconnect(self) -> None:
        self._connection = None
        self.producer.disconnect()
