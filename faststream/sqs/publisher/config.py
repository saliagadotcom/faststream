from dataclasses import dataclass, field
from typing import Any

from faststream._internal.configs import (
    PublisherSpecificationConfig,
    PublisherUsecaseConfig,
)
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.schemas import SQSQueue


@dataclass(kw_only=True)
class SQSPublisherSpecificationConfig(PublisherSpecificationConfig):
    queue: SQSQueue


@dataclass(kw_only=True)
class SQSPublisherConfig(PublisherUsecaseConfig):
    _outer_config: "SQSBrokerConfig" = field(default_factory=SQSBrokerConfig)

    queue: SQSQueue
    headers: dict[str, Any] | None
    message_group_id: str | None
    delay_seconds: int | None
