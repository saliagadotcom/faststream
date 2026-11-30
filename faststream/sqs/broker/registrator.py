from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal, Optional, Union, cast, overload

from typing_extensions import override

from faststream._internal.broker.registrator import Registrator
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.publisher.factory import create_publisher
from faststream.sqs.schemas import SQSQueue
from faststream.sqs.subscriber.factory import create_subscriber
from faststream.sqs.subscriber.usecase import MAX_MESSAGES, MAX_WAIT_TIME_SECONDS

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        BrokerMiddleware,
        CustomCallable,
    )
    from faststream.sqs.publisher.usecase import SQSPublisher
    from faststream.sqs.subscriber.usecase import BatchSubscriber, DefaultSubscriber


class SQSRegistrator(
    Registrator[SQSRawMessage | list[SQSRawMessage], SQSBrokerConfig],
):
    """Includable to SQSBroker router."""

    @overload  # type: ignore[override]
    def subscriber(
        self,
        queue: Union[str, "SQSQueue"],
        *,
        batch: Literal[False] = False,
        max_messages: int = MAX_MESSAGES,
        wait_time_seconds: int = MAX_WAIT_TIME_SECONDS,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "DefaultSubscriber": ...

    @overload
    def subscriber(
        self,
        queue: Union[str, "SQSQueue"],
        *,
        batch: Literal[True] = ...,
        max_messages: int = MAX_MESSAGES,
        wait_time_seconds: int = MAX_WAIT_TIME_SECONDS,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "BatchSubscriber": ...

    @overload
    def subscriber(
        self,
        queue: Union[str, "SQSQueue"],
        *,
        batch: bool = False,
        max_messages: int = MAX_MESSAGES,
        wait_time_seconds: int = MAX_WAIT_TIME_SECONDS,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> Union["DefaultSubscriber", "BatchSubscriber"]: ...

    @override
    def subscriber(
        self,
        queue: Union[str, "SQSQueue"],
        *,
        batch: bool = False,
        max_messages: int = MAX_MESSAGES,
        wait_time_seconds: int = MAX_WAIT_TIME_SECONDS,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> Union["DefaultSubscriber", "BatchSubscriber"]:
        """Subscribe a handler to an SQS queue.

        Args:
            queue: The queue: a name, a URL, or an `SQSQueue` declaration.
            batch: Whether to hand the messages of each receive to the handler
                as one list.
            max_messages: Messages one receive asks for, at most 10. A receive
                never asks for more than there are free workers.
            wait_time_seconds: Seconds a receive waits for a message, at most 20.
            ack_policy: Acknowledgement policy for message processing.
                `REJECT_ON_ERROR` by default: a failed message reappears after its
                visibility timeout, and the queue's redrive policy applies.
            no_reply: Whether to disable FastStream RPC / reply-to responses.
            dependencies: Dependencies list to apply to the subscriber.
            parser: Custom parser to map raw messages to FastStream ones.
            decoder: Function to decode FastStream message bytes to Python objects.
            codec: Custom codec object.
            max_workers: Number of workers to process messages concurrently.
                A FIFO or batch subscriber takes one only.
            persistent: Whether to retain the subscriber across broker restarts.
            title: AsyncAPI subscriber object title.
            description: AsyncAPI subscriber object description.
            include_in_schema: Whether to include operation in AsyncAPI schema.
        """
        subscriber = create_subscriber(
            queue=SQSQueue.validate(queue),
            batch=batch,
            max_messages=max_messages,
            wait_time_seconds=wait_time_seconds,
            ack_policy=ack_policy,
            no_reply=no_reply,
            config=cast("SQSBrokerConfig", self.config),
            max_workers=max_workers,
            title_=title,
            description_=description,
            include_in_schema=include_in_schema,
        )

        super().subscriber(subscriber, persistent=persistent)

        return subscriber.add_call(
            parser_=parser or self._parser,
            decoder_=decoder or self._decoder,
            codec_=codec,
            dependencies_=dependencies,
        )

    @override
    def publisher(  # type: ignore[override]
        self,
        queue: Union[str, "SQSQueue"],
        *,
        headers: dict[str, Any] | None = None,
        message_group_id: str | None = None,
        delay_seconds: int | None = None,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> "SQSPublisher":
        """Create a persistent publisher object for the given SQS queue.

        Args:
            queue: The queue: a name, a URL, or an `SQSQueue` declaration.
            headers: Default headers to include in every published message.
            message_group_id: The message group of every message, for a FIFO queue.
            delay_seconds: Seconds before each message is first delivered;
                standard queues only.
            persistent: Whether to retain the publisher across broker restarts.
            title: AsyncAPI publisher object title.
            description: AsyncAPI publisher object description.
            schema: AsyncAPI publishing message type.
            include_in_schema: Whether to include operation in AsyncAPI schema.
        """
        publisher = create_publisher(
            queue=SQSQueue.validate(queue),
            headers=headers,
            message_group_id=message_group_id,
            delay_seconds=delay_seconds,
            broker_config=cast("SQSBrokerConfig", self.config),
            title_=title,
            description_=description,
            schema_=schema,
            include_in_schema=include_in_schema,
        )
        super().publisher(publisher, persistent=persistent)
        return publisher

    @override
    def include_router(
        self,
        router: "SQSRegistrator",  # type: ignore[override]
        *,
        prefix: str = "",
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        include_in_schema: bool | None = None,
    ) -> None:
        if not isinstance(router, SQSRegistrator):
            msg = (
                f"Router must be an instance of SQSRegistrator, "
                f"got {type(router).__name__} instead."
            )
            raise TypeError(msg)

        super().include_router(
            router,
            prefix=prefix,
            dependencies=dependencies,
            middlewares=middlewares,
            include_in_schema=include_in_schema,
        )
