from typing import Any

from faststream._internal.endpoint.publisher import PublisherSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, PublisherSpec
from faststream.specification.schema.bindings import (
    ChannelBinding,
    sqs as sqs_bindings,
)
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.schemas import SQSQueue, queue_name

from .config import SQSPublisherSpecificationConfig

# https://github.com/asyncapi/bindings/tree/master/sqs
BINDING_VERSION = "0.3.0"


class SQSPublisherSpecification(
    PublisherSpecification[SQSBrokerConfig, SQSPublisherSpecificationConfig],
):
    __slots__ = ()

    @property
    def queue(self) -> SQSQueue:
        return self.config.queue.add_prefix(self._outer_config.prefix)

    @property
    def name(self) -> str:
        if self.config.title_:
            return self.config.title_

        return f"{queue_name(self.queue.name)}:Publisher"

    def get_schema(self) -> dict[str, PublisherSpec]:
        payloads = self.get_payloads()

        return {
            self.name: PublisherSpec(
                address=queue_name(self.queue.name),
                description=self.config.description_,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload=resolve_payloads(payloads, "Publisher"),
                    ),
                    # The queue is the channel, so its binding says it all.
                    bindings=None,
                ),
                bindings=channel_binding(self.queue),
            ),
        }


def channel_binding(queue: SQSQueue) -> ChannelBinding:
    description: dict[str, Any] = {
        "name": queue_name(queue.name),
        "fifoQueue": queue.fifo,
    }

    if queue.delay_seconds is not None:
        description["deliveryDelay"] = queue.delay_seconds

    if queue.visibility_timeout is not None:
        description["visibilityTimeout"] = queue.visibility_timeout

    if queue.message_retention_period is not None:
        description["messageRetentionPeriod"] = queue.message_retention_period

    if (policy := queue.redrive_policy) is not None:
        target = policy.dead_letter_queue
        description["redrivePolicy"] = {
            "deadLetterQueue": (
                {"arn": target}
                if target.startswith("arn:")
                else {"name": queue_name(target)}
            ),
            "maxReceiveCount": policy.max_receive_count,
        }

    if queue.tags:
        description["tags"] = dict(queue.tags)

    return ChannelBinding(
        sqs=sqs_bindings.ChannelBinding(
            queue=description,
            bindingVersion=BINDING_VERSION,
        ),
    )
