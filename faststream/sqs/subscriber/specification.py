from faststream._internal.endpoint.subscriber import SubscriberSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, SubscriberSpec
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.publisher.specification import channel_binding
from faststream.sqs.schemas import SQSQueue, queue_name

from .config import SQSSubscriberSpecificationConfig


class SQSSubscriberSpecification(
    SubscriberSpecification[SQSBrokerConfig, SQSSubscriberSpecificationConfig],
):
    __slots__ = ()

    @property
    def queue(self) -> SQSQueue:
        return self.config.queue.add_prefix(self._outer_config.prefix)

    @property
    def channel_labels(self) -> list[str]:
        return [queue_name(self.queue.name)]

    def get_schema(self) -> dict[str, SubscriberSpec]:
        payloads = self.get_payloads()

        return {
            self.name: SubscriberSpec(
                address=queue_name(self.queue.name),
                description=self.description,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload=resolve_payloads(payloads),
                    ),
                    # The queue is the channel, so its binding says it all.
                    bindings=None,
                ),
                bindings=channel_binding(self.queue),
            ),
        }
