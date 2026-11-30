import asyncio
import hashlib
import itertools
import time
from collections import defaultdict
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, TypeVar, cast, overload
from uuid import uuid4

import anyio
from typing_extensions import override

from faststream._internal.parser import DefaultCodec
from faststream._internal.testing.broker import (
    EnterType,
    TestBroker,
    change_producer,
)
from faststream.exceptions import SubscriberNotFound
from faststream.sqs.broker.broker import SQSBroker
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.publisher.producer import SQSProducer
from faststream.sqs.response import SQSPublishCommand
from faststream.sqs.schemas import SQSQueue, queue_name
from faststream.sqs.subscriber.usecase import BatchSubscriber

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import (
        MessageTypeDef,
        SendMessageBatchRequestEntryTypeDef,
        SendMessageBatchResultEntryTypeDef,
        SendMessageResultTypeDef,
    )

    from faststream.sqs.helpers.connection import SQSConnection
    from faststream.sqs.publisher.usecase import SQSPublisher
    from faststream.sqs.subscriber.usecase import DefaultSubscriber

__all__ = ("TestSQSBroker",)

_ACCOUNT_URL = "https://sqs.test.amazonaws.com/000000000000/"

_T = TypeVar("_T")


class TestSQSBroker(TestBroker[SQSBroker, EnterType], broker=SQSBroker):
    """In-memory test double for SQSBroker.

    Routes each published message to one subscriber of its queue, in turn,
    without a real SQS connection. A queue nobody handles keeps its messages for
    `get_one()` and iteration. `request()` works here although SQSBroker itself
    refuses it.

    Messages are encoded as for SQS, so a publish fails here as it would there
    for too many attributes, an empty header, a FIFO queue without a message
    group, and a delay on a FIFO queue. What only SQS checks passes here:
    attribute names, the message size, and whether the queue exists.

    Usage::

        async with TestSQSBroker(broker) as br:
            await br.publish({"id": 1}, "orders")
            handler.mock.assert_called_once_with({"id": 1})
    """

    @overload
    def __init__(
        self: "TestSQSBroker[SQSBroker]",
        broker: SQSBroker,
        /,
        *,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestSQSBroker[tuple[SQSBroker, ...]]",
        *brokers: SQSBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: SQSBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        super().__init__(*brokers, with_real=with_real, connect_only=connect_only)
        self.queues = InMemoryQueues()

    @override
    def create_publisher_fake_subscriber(
        self,
        broker: SQSBroker,
        publisher: "SQSPublisher",
    ) -> tuple["DefaultSubscriber | BatchSubscriber", bool]:
        name = queue_name(publisher.queue.name)
        for sub in (s for b in self.brokers for s in _subscribers(b)):
            if sub.queue_name == name:
                return sub, True

        # With `with_real`, a queue is created only if the publisher declares it.
        queue = SQSQueue(publisher.queue.name, declare=publisher.queue.declare)
        return broker.subscriber(queue, persistent=False), False

    @contextmanager
    def _patch_producer(self, broker: SQSBroker) -> Generator[None, None, None]:
        with change_producer(
            broker.config.broker_config,
            InMemoryProducer(broker, self.brokers, self.queues),
        ):
            yield

    @override
    async def _fake_connect(  # type: ignore[override]
        self,
        broker: SQSBroker,
        *args: Any,
        **kwargs: Any,
    ) -> "SQSConnection":
        # Subscribers started after the broker, `get_one()`, iteration and the
        # `Client` annotation read the in-memory queues.
        connection = cast("SQSConnection", InMemoryConnection(self.queues))
        broker.config.broker_config._connection = connection
        return connection


def _subscribers(
    broker: SQSBroker,
) -> Iterable["DefaultSubscriber | BatchSubscriber"]:
    return cast("list[DefaultSubscriber | BatchSubscriber]", broker.subscribers)


class _NoopSettler:
    """Settles a message handed to a handler directly: SQS never held it."""

    async def ack(self, messages: Sequence[SQSRawMessage]) -> None: ...

    async def nack(self, messages: Sequence[SQSRawMessage], delay: int) -> None: ...

    async def reject(self, messages: Sequence[SQSRawMessage]) -> None: ...


_NOOP_SETTLER = _NoopSettler()


class InMemoryQueues:
    """The messages of queues that no handler reads."""

    def __init__(self) -> None:
        self.backlog: defaultdict[str, asyncio.Queue[MessageTypeDef]] = defaultdict(
            asyncio.Queue
        )
        self._turn: defaultdict[str, itertools.count[int]] = defaultdict(itertools.count)

    @staticmethod
    def url(queue: str) -> str:
        return queue if queue != queue_name(queue) else f"{_ACCOUNT_URL}{queue}"

    def pick(self, queue: str, consumers: Sequence[_T]) -> _T:
        """One consumer of a queue per message, in turn."""
        return consumers[next(self._turn[queue]) % len(consumers)]


def _received(entry: "SendMessageBatchRequestEntryTypeDef") -> "MessageTypeDef":
    """What a receive would return for a sent entry."""
    attributes: dict[str, str] = {
        "ApproximateReceiveCount": "1",
        "SentTimestamp": str(int(time.time() * 1000)),
    }
    if group := entry.get("MessageGroupId"):
        attributes["MessageGroupId"] = group
    if deduplication := entry.get("MessageDeduplicationId"):
        attributes["MessageDeduplicationId"] = deduplication
    return cast(
        "MessageTypeDef",
        {
            "MessageId": str(uuid4()),
            "ReceiptHandle": uuid4().hex,
            "Body": entry["MessageBody"],
            "Attributes": attributes,
            "MessageAttributes": dict(entry.get("MessageAttributes", {})),
        },
    )


def _sent(message: "MessageTypeDef") -> dict[str, Any]:
    """What SQS answers for a message it accepted."""
    body = message.get("Body", "").encode()
    return {
        "MessageId": message.get("MessageId", ""),
        "MD5OfMessageBody": hashlib.md5(body, usedforsecurity=False).hexdigest(),
    }


class InMemoryProducer(SQSProducer):
    """Encodes a publish like the real producer and delivers it in process."""

    def __init__(
        self, broker: SQSBroker, brokers: Sequence[SQSBroker], queues: InMemoryQueues
    ) -> None:
        super().__init__(parser=broker._parser, decoder=broker._decoder)
        self.brokers = brokers
        self.queues = queues
        config = broker.config.broker_config
        self.serializer = config.fd_config._serializer
        self.codec = config.broker_codec or DefaultCodec()

    def _handlers(self, queue: str) -> list["DefaultSubscriber | BatchSubscriber"]:
        name = queue_name(queue)
        return [
            s
            for b in self.brokers
            for s in _subscribers(b)
            if s.queue_name == name and s.calls
        ]

    async def _send(self, cmd: SQSPublishCommand) -> list["MessageTypeDef"]:
        messages = [_received(entry) for entry in await self.build_entries(cmd)]
        url = self.queues.url(cmd.destination)
        if not (handlers := self._handlers(cmd.destination)):
            for m in messages:
                self.queues.backlog[queue_name(cmd.destination)].put_nowait(m)
            return messages
        raws = [SQSRawMessage(m, url, _NOOP_SETTLER) for m in messages]
        start = 0
        while start < len(raws):
            sub = self.queues.pick(queue_name(cmd.destination), handlers)
            if isinstance(sub, BatchSubscriber):
                # A batch subscriber receives at most `max_messages` at once.
                end = start + sub._max_messages
                await sub.process_message(raws[start:end])
            else:
                end = start + 1
                await sub.process_message(raws[start])
            start = end
        return messages

    @override
    async def publish(self, cmd: SQSPublishCommand) -> "SendMessageResultTypeDef":
        (message,) = await self._send(cmd)
        metadata = {"RequestId": str(uuid4()), "HTTPStatusCode": 200}
        return cast(
            "SendMessageResultTypeDef",
            _sent(message) | {"ResponseMetadata": metadata},
        )

    @override
    async def publish_batch(
        self, cmd: SQSPublishCommand
    ) -> list["SendMessageBatchResultEntryTypeDef"]:
        return [
            cast("SendMessageBatchResultEntryTypeDef", {"Id": str(index)} | _sent(m))
            for index, m in enumerate(await self._send(cmd))
        ]

    @override
    async def request(self, cmd: SQSPublishCommand) -> SQSRawMessage:
        (entry,) = await self.build_entries(cmd)
        if not (handlers := self._handlers(cmd.destination)):
            raise SubscriberNotFound
        sub = self.queues.pick(queue_name(cmd.destination), handlers)
        raw = SQSRawMessage(
            _received(entry), self.queues.url(cmd.destination), _NOOP_SETTLER
        )
        with anyio.fail_after(cmd.timeout):
            response = await sub.process_message(
                [raw] if isinstance(sub, BatchSubscriber) else raw
            )
        reply = SQSPublishCommand.from_cmd(response.as_publish_command())
        (reply_entry,) = await self.build_entries(reply)
        return SQSRawMessage(_received(reply_entry), "", _NOOP_SETTLER)


class InMemoryConnection:
    """Stands in for `SQSConnection`: made-up URLs, and a client over the backlog."""

    def __init__(self, queues: InMemoryQueues) -> None:
        self.client = _InMemoryClient(queues)
        self._queues = queues

    async def queue_url(self, queue: str) -> str:
        return self._queues.url(queue)

    async def declare(self, queue: SQSQueue) -> str:
        return self._queues.url(queue.name)

    async def close(self) -> None: ...


class _InMemoryClient:
    """The calls subscribers make, served from the backlog; settling is a no-op."""

    def __init__(self, queues: InMemoryQueues) -> None:
        self._queues = queues

    async def receive_message(self, **request: Any) -> Any:
        backlog = self._queues.backlog[queue_name(request["QueueUrl"])]
        messages: list[MessageTypeDef] = []
        if backlog.empty() and (wait := request["WaitTimeSeconds"]):
            with anyio.move_on_after(wait):
                messages.append(await backlog.get())
        while len(messages) < request["MaxNumberOfMessages"] and not backlog.empty():
            messages.append(backlog.get_nowait())
        return {"Messages": messages}

    async def delete_message(self, **_: Any) -> None: ...

    async def change_message_visibility(self, **_: Any) -> None: ...

    async def delete_message_batch(self, **_: Any) -> Any:  # ruff: ignore[no-self-use]
        return {"Successful": [], "Failed": []}

    async def change_message_visibility_batch(  # ruff: ignore[no-self-use]
        self,
        **_: Any,
    ) -> Any:
        return {"Successful": [], "Failed": []}
