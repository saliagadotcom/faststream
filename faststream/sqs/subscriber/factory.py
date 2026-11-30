from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.subscriber.call_item import CallsCollection
from faststream.exceptions import SetupError

from .config import SQSSubscriberConfig, SQSSubscriberSpecificationConfig
from .specification import SQSSubscriberSpecification
from .usecase import (
    MAX_MESSAGES,
    MAX_WAIT_TIME_SECONDS,
    BatchSubscriber,
    DefaultSubscriber,
)

if TYPE_CHECKING:
    from faststream.middlewares import AckPolicy
    from faststream.sqs.configs import SQSBrokerConfig
    from faststream.sqs.schemas import SQSQueue


def create_subscriber(
    *,
    queue: "SQSQueue",
    batch: bool,
    max_messages: int,
    wait_time_seconds: int,
    # Subscriber args
    ack_policy: "AckPolicy",
    no_reply: bool,
    config: "SQSBrokerConfig",
    max_workers: int = 1,
    # AsyncAPI args
    title_: str | None = None,
    description_: str | None = None,
    include_in_schema: bool = True,
) -> DefaultSubscriber | BatchSubscriber:
    _validate_input_for_misconfigure(
        queue=queue,
        batch=batch,
        max_messages=max_messages,
        wait_time_seconds=wait_time_seconds,
        max_workers=max_workers,
    )

    subscriber_config = SQSSubscriberConfig(
        queue=queue,
        max_messages=max_messages,
        wait_time_seconds=wait_time_seconds,
        no_reply=no_reply,
        max_workers=max_workers,
        _outer_config=config,
        _ack_policy=ack_policy,
    )

    specification_config = SQSSubscriberSpecificationConfig(
        queue=queue,
        title_=title_,
        description_=description_,
        include_in_schema=include_in_schema,
    )

    calls = CallsCollection[Any]()

    specification = SQSSubscriberSpecification(
        config,
        specification_config,
        calls,
    )

    if batch:
        return BatchSubscriber(subscriber_config, specification, calls)

    return DefaultSubscriber(subscriber_config, specification, calls)


def _validate_input_for_misconfigure(
    *,
    queue: "SQSQueue",
    batch: bool,
    max_messages: int,
    wait_time_seconds: int,
    max_workers: int,
) -> None:
    if not 1 <= max_messages <= MAX_MESSAGES:
        msg = f"`max_messages` must be between 1 and {MAX_MESSAGES}, got {max_messages}."
        raise SetupError(msg)

    if not 1 <= wait_time_seconds <= MAX_WAIT_TIME_SECONDS:
        # Without a wait, a subscriber of an empty queue calls SQS in a tight loop.
        msg = (
            f"`wait_time_seconds` must be between 1 and {MAX_WAIT_TIME_SECONDS}, "
            f"got {wait_time_seconds}."
        )
        raise SetupError(msg)

    if max_workers < 1:
        msg = f"`max_workers` must be at least 1, got {max_workers}."
        raise SetupError(msg)

    if max_workers > 1 and (batch or queue.fifo):
        # Concurrent handlers would reorder the messages of a message group.
        msg = (
            "A FIFO or batch subscriber handles one message or batch at a time: "
            "leave `max_workers` at 1."
        )
        raise SetupError(msg)
