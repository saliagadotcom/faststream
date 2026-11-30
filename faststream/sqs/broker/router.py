from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any, Optional, Union

from faststream._internal.broker.router import (
    ArgsContainer,
    BrokerRouter,
    SubscriberRoute,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.subscriber.usecase import MAX_MESSAGES, MAX_WAIT_TIME_SECONDS

from .registrator import SQSRegistrator

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.sqs.schemas import SQSQueue


class SQSPublisher(ArgsContainer):
    """Delayed SQSPublisher registration object.

    A copy of SQSRegistrator.publisher(...) arguments for use in SQSRoute.
    """

    def __init__(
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
    ) -> None:
        super().__init__(
            queue,
            headers=headers,
            message_group_id=message_group_id,
            delay_seconds=delay_seconds,
            persistent=persistent,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )


class SQSRoute(SubscriberRoute):
    """Class to store delayed SQSBroker subscriber registration."""

    def __init__(
        self,
        call: Callable[..., "SendableMessage"]
        | Callable[..., Awaitable["SendableMessage"]],
        queue: Union[str, "SQSQueue"],
        *,
        publishers: Iterable["SQSPublisher"] = (),
        batch: bool = False,
        max_messages: int = MAX_MESSAGES,
        wait_time_seconds: int = MAX_WAIT_TIME_SECONDS,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        codec: Optional["CodecProto"] = None,
    ) -> None:
        super().__init__(
            call,
            queue,
            publishers=publishers,
            persistent=persistent,
            batch=batch,
            max_messages=max_messages,
            wait_time_seconds=wait_time_seconds,
            ack_policy=ack_policy,
            no_reply=no_reply,
            dependencies=dependencies,
            parser=parser,
            decoder=decoder,
            max_workers=max_workers,
            title=title,
            description=description,
            include_in_schema=include_in_schema,
            codec=codec,
        )


class SQSRouter(
    SQSRegistrator,
    BrokerRouter[SQSRawMessage | list[SQSRawMessage], SQSBrokerConfig],
):
    """Includable to SQSBroker router."""

    def __init__(
        self,
        prefix: str = "",
        handlers: Iterable[SQSRoute] = (),
        *,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SQSRegistrator] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        include_in_schema: bool | None = None,
        ack_policy: AckPolicy = EMPTY,
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        super().__init__(
            handlers=handlers,
            config=SQSBrokerConfig(
                prefix=prefix,
                ack_policy=ack_policy,
                broker_dependencies=dependencies,
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                include_in_schema=include_in_schema,
                underlying_driver_annotations=underlying_driver_annotations or {},
            ),
            routers=routers,
        )
