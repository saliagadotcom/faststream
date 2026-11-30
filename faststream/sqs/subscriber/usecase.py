import logging
import math
from abc import abstractmethod
from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, Generic
from weakref import ref

import anyio
from typing_extensions import override

from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.utils import process_msg
from faststream._internal.types import MsgType
from faststream.sqs.helpers.settler import QueueSettler
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.parser import SQSParser
from faststream.sqs.publisher.fake import SQSFakePublisher
from faststream.sqs.schemas import SQSQueue, queue_name

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import ReceiveMessageRequestTypeDef

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.sqs.configs import SQSBrokerConfig
    from faststream.sqs.message import SQSBatchMessage, SQSMessage

    from .config import SQSSubscriberConfig

# SQS waits at most 20 seconds in one long poll, and returns at most 10 messages.
MAX_WAIT_TIME_SECONDS = 20
MAX_MESSAGES = 10

# Seconds before polling again after a failed receive, doubling up to the maximum.
RECEIVE_ERROR_BACKOFF = 1.0
RECEIVE_ERROR_BACKOFF_MAX = 30.0

# Extensions per visibility timeout: regularly, and after one failed, so that
# several retries fit before the messages would reappear.
HEARTBEATS_PER_TIMEOUT = 2
HEARTBEAT_RETRIES_PER_TIMEOUT = 10


class LogicSubscriber(SubscriberUsecase[Any], Generic[MsgType]):
    """A class to handle logic for consuming messages from SQS."""

    __slots__ = (
        "_max_messages",
        "_poll_done",
        "_poll_scope",
        "_queue",
        "_queue_url",
        "_receive_done",
        "_receiving",
        "_settler",
        "_wait_time_seconds",
    )

    _outer_config: "SQSBrokerConfig"

    # What `get_one` and iteration ask SQS for in one receive.
    _receive_size: int

    def __init__(
        self,
        config: "SQSSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[MsgType]",
    ) -> None:
        super().__init__(config, specification, calls)

        self._queue = config.queue
        self._max_messages = config.max_messages
        self._wait_time_seconds = config.wait_time_seconds

        self._queue_url: str | None = None
        self._receiving = False
        self._poll_scope: anyio.CancelScope | None = None
        self._poll_done: anyio.Event | None = None
        self._receive_done: anyio.Event | None = None

        self_ref = ref(self)

        def log(message: str, level: int) -> None:
            if (subscriber := self_ref()) is not None:
                subscriber._log(level, message, subscriber.get_log_context(None))

        self._settler = QueueSettler(config._outer_config, log)

    @property
    def queue(self) -> SQSQueue:
        """The queue this Subscriber was declared with, router prefix included."""
        return self._queue.add_prefix(self._outer_config.prefix)

    @property
    def queue_name(self) -> str:
        return queue_name(self.queue.name)

    @override
    def _make_response_publisher(
        self,
        message: "StreamMessage[Any]",
    ) -> Sequence["PublisherProto"]:
        return (
            SQSFakePublisher(
                producer=self._outer_config.producer,
                queue=message.reply_to,
            ),
        )

    @staticmethod
    def build_log_context(
        message: "StreamMessage[Any] | None",
        queue: str = "",
    ) -> dict[str, str]:
        return {
            "queue": queue,
            "message_id": getattr(message, "message_id", ""),
        }

    @override
    def get_log_context(
        self,
        message: "StreamMessage[MsgType] | None",
    ) -> dict[str, str]:
        return self.build_log_context(message=message, queue=self.queue_name)

    @override
    async def start(self) -> None:
        await super().start()

        # `get_one` and iteration read the queue too, so it is resolved without calls.
        self._queue_url = None
        await self._resolve_queue_url()

        if self.calls:
            self._receiving = True
            self.tasks_supervisor.add_task(self._consume_loop)

            visibility_timeout = self._queue.visibility_timeout
            if visibility_timeout is not None and visibility_timeout > 0:
                self.tasks_supervisor.add_task(self._heartbeat, (visibility_timeout,))

        self._post_start()

    @override
    async def _stop_receiving(self) -> None:
        self._receiving = False

        if self._receive_done is not None:
            # SQS has hidden the messages of a response on its way, and cancelling
            # drops them unhandled: the open receive gets a moment to finish.
            with anyio.move_on_after(self._poll_stop_timeout):
                await self._receive_done.wait()

        if self._poll_scope is not None:
            self._poll_scope.cancel()

        if self._poll_done is not None:
            # What that receive brought goes back to the queue before tasks stop.
            with anyio.move_on_after(self._outer_config.graceful_timeout):
                await self._poll_done.wait()

    @override
    async def _close_transport(self) -> None:
        # Received, and their handlers never ran or were cancelled: back to the queue.
        if leftover := self._settler.in_flight:
            await self._settler.release(leftover)

    @property
    def _poll_stop_timeout(self) -> float:
        return min(
            self._outer_config.poll_stop_timeout,
            self._outer_config.graceful_timeout or 0.0,
        )

    @override
    async def consume(self, msg: MsgType) -> Any:
        messages = self._raw_messages(msg)
        try:
            if not self.running:
                # Dispatched while stopping: no handler will see it.
                await self._settler.release(messages)
                return None

            return await super().consume(msg)

        finally:
            # What a handler left unsettled reappears after its visibility timeout.
            self._settler.untrack(messages)

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "StreamMessage[MsgType] | None":
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        # SQS hides the messages of a response a cancelled receive drops, so each
        # receive asks SQS to wait no longer than the time left instead.
        deadline = anyio.current_time() + timeout
        while True:
            remaining = deadline - anyio.current_time()
            wait = max(0, min(MAX_WAIT_TIME_SECONDS, math.floor(remaining)))
            units = self._units(await self._receive(self._receive_size, wait))

            remaining = deadline - anyio.current_time()
            if units or remaining <= 0:
                break

            if remaining < 1:
                # SQS waits whole seconds: sit out the rest, then look once more.
                await anyio.sleep(remaining)
                units = self._units(await self._receive(self._receive_size, 0))
                break

        return await self._process(units[0] if units else None)

    @override
    async def __aiter__(self) -> AsyncIterator["StreamMessage[MsgType]"]:
        assert not self.calls, (
            "You can't use iterator if subscriber has registered handlers."
        )

        while True:
            raw = await self._receive(self._receive_size, self._wait_time_seconds)
            for unit in self._units(raw):
                if (msg := await self._process(unit)) is not None:
                    yield msg

    async def _process(self, raw: MsgType | None) -> "StreamMessage[MsgType] | None":
        async_parser, async_decoder = self._get_parser_and_decoder()
        context = self._outer_config.context
        return await process_msg(
            msg=raw,
            middlewares=(m(raw, context=context) for m in self._broker_middlewares),
            parser=async_parser,
            decoder=async_decoder,
        )

    @abstractmethod
    def _units(self, messages: list[SQSRawMessage]) -> list[MsgType]:
        """Split what one receive returned into what one handler call takes."""
        raise NotImplementedError

    @abstractmethod
    def _raw_messages(self, msg: MsgType) -> Sequence[SQSRawMessage]:
        raise NotImplementedError

    @abstractmethod
    async def _consume_loop(self) -> None:
        raise NotImplementedError

    async def _resolve_queue_url(self) -> str:
        if self._queue_url is None:
            connection = self._outer_config.connection
            queue = self.queue
            if queue.declare:
                self._queue_url = await connection.declare(queue)
            else:
                self._queue_url = await connection.queue_url(queue.name)
        return self._queue_url

    async def _receive(self, count: int, wait_time_seconds: int) -> list[SQSRawMessage]:
        """Receive up to `count` messages; none when stopping cancelled the receive."""
        url = await self._resolve_queue_url()

        done = self._receive_done = anyio.Event()
        with anyio.CancelScope() as scope:
            self._poll_scope = scope
            request: ReceiveMessageRequestTypeDef = {
                "QueueUrl": url,
                "MaxNumberOfMessages": count,
                "WaitTimeSeconds": wait_time_seconds,
                "MessageAttributeNames": ["All"],
                "MessageSystemAttributeNames": ["All"],
            }
            if self._queue.visibility_timeout is not None:
                request["VisibilityTimeout"] = self._queue.visibility_timeout

            try:
                response = await self._outer_config.connection.client.receive_message(
                    **request
                )
            finally:
                self._poll_scope = None
                self._receive_done = None
                done.set()

            return [
                SQSRawMessage(m, url, self._settler) for m in response.get("Messages", [])
            ]

        return []

    async def _poll(self, count: int) -> list[SQSRawMessage]:
        """Receive for the consume loop, backing off while receiving fails."""
        done = self._poll_done = anyio.Event()
        try:
            return await self._poll_until_received(count)
        finally:
            done.set()

    async def _poll_until_received(self, count: int) -> list[SQSRawMessage]:
        delay = RECEIVE_ERROR_BACKOFF
        while self._receiving:
            try:
                messages = await self._receive(count, self._wait_time_seconds)

            except Exception as e:
                self._log(
                    logging.ERROR,
                    f"Receive failed; retrying in {delay:g}s",
                    self.get_log_context(None),
                    e,
                )
                with anyio.CancelScope() as scope:
                    self._poll_scope = scope
                    await anyio.sleep(delay)
                self._poll_scope = None
                delay = min(delay * 2, RECEIVE_ERROR_BACKOFF_MAX)
                continue

            if messages and not self._receiving:
                # Received while stopping: no handler will see them.
                await self._settler.release(messages)
                return []

            return messages

        return []

    async def _heartbeat(self, visibility_timeout: int) -> None:
        interval = visibility_timeout / HEARTBEATS_PER_TIMEOUT
        while True:
            await anyio.sleep(interval)
            try:
                await self._settler.extend(visibility_timeout)

            except Exception as e:
                # The next regular one would come as the messages reappear.
                interval = visibility_timeout / HEARTBEAT_RETRIES_PER_TIMEOUT
                self._log(
                    logging.WARNING,
                    f"Heartbeat failed; retrying in {interval:g}s",
                    self.get_log_context(None),
                    e,
                )

            else:
                interval = visibility_timeout / HEARTBEATS_PER_TIMEOUT


class DefaultSubscriber(LogicSubscriber[SQSRawMessage]):
    """Handles messages one by one, up to `max_workers` at once.

    Each receive asks for no more messages than there are free workers, so no
    message waits in memory while its visibility timeout runs out.
    """

    __slots__ = ("_credits", "_holding", "_max_workers")

    _receive_size = 1

    def __init__(
        self,
        config: "SQSSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[SQSRawMessage]",
    ) -> None:
        parser = SQSParser()
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)

        self._max_workers = config.max_workers
        self._credits = anyio.Semaphore(self._max_workers)
        self._holding: set[int] = set()

    @override
    async def start(self) -> None:
        # A stop may have cancelled handlers before they returned their credits.
        self._credits = anyio.Semaphore(self._max_workers)
        self._holding = set()
        await super().start()

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "SQSMessage | None":
        msg: SQSMessage | None = await super().get_one(timeout=timeout)  # type: ignore[assignment]
        return msg

    @override
    async def consume(self, msg: SQSRawMessage) -> Any:
        try:
            return await super().consume(msg)
        finally:
            if id(msg) in self._holding:
                self._holding.discard(id(msg))
                self._credits.release()

    @override
    def _units(self, messages: list[SQSRawMessage]) -> list[SQSRawMessage]:
        return messages

    @override
    def _raw_messages(self, msg: SQSRawMessage) -> Sequence[SQSRawMessage]:
        return (msg,)

    @override
    async def _consume_loop(self) -> None:
        while self._receiving:
            await self._credits.acquire()
            free = 1
            while free < self._max_messages:
                try:
                    self._credits.acquire_nowait()
                except anyio.WouldBlock:
                    break
                free += 1

            try:
                messages = await self._poll(free)
            except BaseException:
                # The semaphore outlives a cancelled or restarted loop.
                for _ in range(free):
                    self._credits.release()
                raise

            for _ in range(free - len(messages)):
                self._credits.release()

            self._settler.track(messages)
            self._holding.update(id(m) for m in messages)
            for m in messages:
                await self.consume_dispatcher.dispatch(m)


class BatchSubscriber(LogicSubscriber[list[SQSRawMessage]]):
    """Handles the messages of each receive together, as one list."""

    __slots__ = ()

    def __init__(
        self,
        config: "SQSSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[list[SQSRawMessage]]",
    ) -> None:
        parser = SQSParser()
        config.parser = parser.parse_batch
        config.decoder = parser.decode_batch
        super().__init__(config, specification, calls)

    @property
    def _receive_size(self) -> int:  # type: ignore[override]
        return self._max_messages

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "SQSBatchMessage | None":
        msg: SQSBatchMessage | None = await super().get_one(timeout=timeout)  # type: ignore[assignment]
        return msg

    @override
    def _units(self, messages: list[SQSRawMessage]) -> list[list[SQSRawMessage]]:
        return [messages] if messages else []

    @override
    def _raw_messages(self, msg: list[SQSRawMessage]) -> Sequence[SQSRawMessage]:
        return msg

    @override
    async def _consume_loop(self) -> None:
        while self._receiving:
            if messages := await self._poll(self._max_messages):
                self._settler.track(messages)
                await self.consume_dispatcher.dispatch(messages)
