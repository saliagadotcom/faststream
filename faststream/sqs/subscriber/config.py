from dataclasses import dataclass, field

from faststream._internal.configs import (
    SubscriberSpecificationConfig,
    SubscriberUsecaseConfig,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares.acknowledgement.config import AckPolicy
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.schemas import SQSQueue


@dataclass(kw_only=True)
class SQSSubscriberSpecificationConfig(SubscriberSpecificationConfig):
    queue: SQSQueue


@dataclass(kw_only=True)
class SQSSubscriberConfig(SubscriberUsecaseConfig):
    _outer_config: "SQSBrokerConfig" = field(default_factory=SQSBrokerConfig)

    queue: SQSQueue
    max_messages: int
    wait_time_seconds: int

    @property
    def ack_policy(self) -> AckPolicy:
        if self._ack_policy is EMPTY:
            if self._outer_config.ack_policy is not EMPTY:
                return self._outer_config.ack_policy
            # A rejected message reappears after its visibility timeout, and the
            # queue's redrive policy moves it away once it was received too often.
            return AckPolicy.REJECT_ON_ERROR
        return self._ack_policy
