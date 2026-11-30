import logging
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, Optional

import anyio
from aiobotocore.config import AioConfig
from aiobotocore.session import AioSession
from botocore.exceptions import BotoCoreError, ClientError
from fast_depends import Provider, dependency_provider
from typing_extensions import override

from faststream._internal.broker import BrokerUsecase
from faststream._internal.constants import EMPTY
from faststream._internal.context.repository import ContextRepo
from faststream._internal.di import FastDependsConfig
from faststream._internal.types import IdGenerator
from faststream.exceptions import SetupError
from faststream.message import gen_cor_id
from faststream.middlewares import AckPolicy
from faststream.response.publish_type import PublishType
from faststream.specification.schema import BrokerSpec
from faststream.sqs.configs import SQSBrokerConfig
from faststream.sqs.helpers.connection import SQSConnection
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.publisher.producer import SQSProducer
from faststream.sqs.response import SQSPublishCommand
from faststream.sqs.schemas import SQSQueue
from faststream.sqs.subscriber.usecase import LogicSubscriber

from .logging import make_sqs_logger_state
from .registrator import SQSRegistrator

if TYPE_CHECKING:
    from types import TracebackType

    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto
    from types_aiobotocore_sqs.type_defs import (
        SendMessageBatchResultEntryTypeDef,
        SendMessageResultTypeDef,
    )

    from faststream._internal.basic_types import LoggerProto, SendableMessage
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.specification.schema.extra import Tag, TagDict
    from faststream.sqs.message import SQSMessage


class SQSBroker(
    SQSRegistrator,
    BrokerUsecase[
        SQSRawMessage | list[SQSRawMessage],
        SQSConnection,
        SQSBrokerConfig,
    ],
):
    """Amazon SQS broker for FastStream using the aiobotocore client library."""

    def __init__(
        self,
        *,
        region_name: str | None = None,
        endpoint_url: str | None = None,
        session: AioSession | None = None,
        client_config: AioConfig | None = None,
        graceful_timeout: float | None = 15.0,
        poll_stop_timeout: float = 1.0,
        decoder: Optional["CustomCallable"] = None,
        parser: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SQSRegistrator] = (),
        ack_policy: AckPolicy = EMPTY,
        id_generator: IdGenerator = gen_cor_id,
        # AsyncAPI args
        specification_url: str | None = None,
        protocol: str | None = None,
        protocol_version: str | None = None,
        description: str | None = None,
        tags: Iterable["Tag | TagDict"] = (),
        # logging args
        logger: Optional["LoggerProto"] = EMPTY,
        log_level: int = logging.INFO,
        # FastDepends args
        apply_types: bool = True,
        serializer: Optional["SerializerProto"] = EMPTY,
        provider: Optional["Provider"] = None,
        context: Optional["ContextRepo"] = None,
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        """Initialize the broker; `connect()` or `start()` creates the client.

        Args:
            region_name: The AWS region; the session's own when omitted.
            endpoint_url: Another SQS endpoint, such as an emulator's.
            session: An aiobotocore session, to choose a profile or credentials.
                The default credentials chain when omitted.
            client_config: Client settings. The default raises botocore's
                connection pool from 10 to 100, because each subscriber holds one
                connection for its long poll.
            graceful_timeout: Seconds `stop()` waits for running handlers.
            poll_stop_timeout: Seconds `stop()` waits for each subscriber's open
                receive before cancelling it, within `graceful_timeout`. Cancelling
                drops a response on its way, whose messages then stay hidden for
                their visibility timeout unhandled.
            decoder: Custom decoder object.
            parser: Custom parser object.
            codec: Custom codec object.
            dependencies: Dependencies to apply to all broker subscribers.
            middlewares: Middlewares to apply to all broker publishers/subscribers.
            routers: Routers to apply to broker.
            ack_policy: Default acknowledgement policy for all subscribers.
            id_generator: Function generating a correlation ID per message.
            specification_url: AsyncAPI server URL; the endpoint by default.
            protocol: AsyncAPI server protocol.
            protocol_version: AsyncAPI server protocol version.
            description: AsyncAPI server description.
            tags: AsyncAPI server tags.
            logger: User specified logger to pass into Context and log service
                messages.
            log_level: Service messages log level.
            apply_types: Whether to use FastDepends or not.
            serializer: FastDepends-compatible serializer to validate incoming
                messages.
            provider: Provider for FastDepends.
            context: Context for FastDepends.
            underlying_driver_annotations: Driver type hints mapped to the context
                annotations to suggest instead.
        """
        self._session = session
        self._region_name = region_name
        self._endpoint_url = endpoint_url
        self._client_config = client_config
        if poll_stop_timeout < 0:
            msg = f"poll_stop_timeout must not be negative, got {poll_stop_timeout}."
            raise SetupError(msg)
        if specification_url is None:
            specification_url = endpoint_url or (
                f"https://sqs.{region_name}.amazonaws.com"
                if region_name
                else "https://sqs.amazonaws.com"
            )

        super().__init__(
            routers=routers,
            config=SQSBrokerConfig(
                producer=SQSProducer(parser=parser, decoder=decoder),
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                broker_codec=codec,
                logger=make_sqs_logger_state(
                    logger=logger,
                    log_level=log_level,
                ),
                fd_config=FastDependsConfig(
                    use_fastdepends=apply_types,
                    serializer=serializer,
                    provider=provider or dependency_provider,
                    context=context or ContextRepo(),
                ),
                broker_dependencies=dependencies,
                graceful_timeout=graceful_timeout,
                poll_stop_timeout=poll_stop_timeout,
                ack_policy=ack_policy,
                id_generator=id_generator,
                extra_context={
                    "broker": self,
                },
                underlying_driver_annotations=underlying_driver_annotations or {},
            ),
            specification=BrokerSpec(
                description=description,
                url=[specification_url],
                protocol=protocol or "sqs",
                protocol_version=protocol_version,
                tags=tags,
                security=None,
            ),
        )

    @override
    async def _connect(self) -> SQSConnection:
        connection = await SQSConnection.open(
            session=self._session,
            region_name=self._region_name,
            endpoint_url=self._endpoint_url,
            client_config=self._client_config,
        )
        self.config.connect(connection)
        return connection

    @override
    async def start(self) -> None:
        await self.connect()
        c = LogicSubscriber.build_log_context(None, "")
        self.config.logger.log("Connection established", logging.INFO, c)
        await super().start()

    @override
    async def stop(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Optional["TracebackType"] = None,
    ) -> None:
        try:
            await super().stop(exc_type, exc_val, exc_tb)
        finally:
            # A subscriber that failed to stop must not leave the client open.
            connection, self._connection = self._connection, None
            self.config.disconnect()
            if connection is not None:
                await connection.close()

    @override
    async def ping(self, timeout: float | None = None) -> bool:
        if self._connection is None:
            return False

        with anyio.move_on_after(timeout):
            try:
                await self._connection.client.list_queues(MaxResults=1)
            except ClientError:
                # SQS answered, if only to deny the access.
                return True
            except BotoCoreError:
                return False
            return True

        return False

    async def declare_queue(self, queue: str | SQSQueue) -> str:
        """Create a queue and its dead-letter queue, unless they exist.

        Returns:
            The queue URL.
        """
        url: str = await self.config.connection.declare(SQSQueue.validate(queue))
        return url

    @override
    async def publish(
        self,
        message: "SendableMessage" = None,
        queue: str = "",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        message_deduplication_id: str | None = None,
        delay_seconds: int | None = None,
    ) -> "SendMessageResultTypeDef":
        """Publish a message to an SQS queue.

        Args:
            message: Message body to send.
            queue: The queue name or URL.
            headers: Message headers (SQS message attributes). A message carries
                at most 10, FastStream's own included.
            correlation_id: Correlation ID for message tracing.
            reply_to: The queue a consumer sends its reply to.
            message_group_id: The message group, for a FIFO queue.
            message_deduplication_id: The deduplication ID, for a FIFO queue
                without content-based deduplication.
            delay_seconds: Seconds before the first delivery; standard queues only.

        Returns:
            The `SendMessage` response of the driver; its `MessageId` is the ID SQS
            assigned.
        """
        cmd = SQSPublishCommand(
            message,
            queue=queue,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            reply_to=reply_to,
            message_group_id=message_group_id,
            message_deduplication_id=message_deduplication_id,
            delay_seconds=delay_seconds,
            _publish_type=PublishType.PUBLISH,
        )
        result: SendMessageResultTypeDef = await self._basic_publish(
            cmd, producer=self.config.producer
        )
        return result

    @override
    async def publish_batch(
        self,
        *messages: "SendableMessage",
        queue: str,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        delay_seconds: int | None = None,
    ) -> list["SendMessageBatchResultEntryTypeDef"]:
        """Publish several messages with `SendMessageBatch`, ten per request.

        Args:
            *messages: Message bodies to send.
            queue: The queue name or URL.
            headers: Message headers, shared by every message.
            correlation_id: Correlation ID for message tracing.
            reply_to: The queue a consumer sends its reply to.
            message_group_id: The message group, for a FIFO queue.
            delay_seconds: Seconds before the first delivery; standard queues only.

        Returns:
            The result entry of each message, in the order of the messages.

        Raises:
            SQSBatchError: only some of the messages were sent.
        """
        cmd = SQSPublishCommand(
            *messages,
            queue=queue,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            reply_to=reply_to,
            message_group_id=message_group_id,
            delay_seconds=delay_seconds,
            _publish_type=PublishType.PUBLISH,
        )
        result: list[
            SendMessageBatchResultEntryTypeDef
        ] = await self._basic_publish_batch(cmd, producer=self.config.producer)
        return result

    @override
    async def request(
        self,
        message: "SendableMessage" = None,
        queue: str = "",
        /,
        timeout: float = 0.5,
        correlation_id: str | None = None,
        headers: dict[str, Any] | None = None,
        message_group_id: str | None = None,
    ) -> "SQSMessage":
        """Send a message and wait for its reply; `TestSQSBroker` only.

        SQS has no reply channel, so the broker itself raises
        `FeatureNotSupportedException`. Publish with `reply_to` naming a queue
        your service consumes instead.
        """
        cmd = SQSPublishCommand(
            message,
            queue=queue,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            message_group_id=message_group_id,
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        msg: SQSMessage = await self._basic_request(cmd, producer=self.config.producer)
        return msg
