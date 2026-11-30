import asyncio
from typing import TYPE_CHECKING, Any

import pytest
from dirty_equals import IsPartialDict

from faststream import AckPolicy
from faststream.response.publish_type import PublishType
from faststream.sqs import RedrivePolicy, SQSBroker, SQSMessage, SQSQueue, TestSQSBroker
from faststream.sqs.annotations import Client
from faststream.sqs.message import SQSRawMessage
from faststream.sqs.response import SQSPublishCommand

from .basic import counts, emulator_broker, wait_until
from .fake_sqs import QUEUE_URL, FakeSQS, message

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient


async def raising(msg: SQSMessage) -> None:
    raise RuntimeError


async def rejecting(msg: SQSMessage) -> None:
    await msg.reject()


def connected(broker: SQSBroker) -> SQSBroker:
    return broker


@pytest.mark.sqs()
class TestHeadersAndBody:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_headers_round_trip_with_their_types(self, queue: str) -> None:
        broker = emulator_broker()
        received: asyncio.Future[SQSMessage] = asyncio.get_running_loop().create_future()

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: SQSMessage) -> None:
            received.set_result(msg)

        async with broker:
            await broker.start()
            await broker.publish(
                {"id": 1},
                queue,
                headers={"text": "a", "count": 3, "ratio": 0.5, "blob": b"\x00\xff"},
                correlation_id="cid",
                reply_to=f"{queue}-replies",
            )
            msg = await asyncio.wait_for(received, 5)

        assert msg.headers == {
            "text": "a",
            "count": 3,
            "ratio": 0.5,
            "blob": b"\x00\xff",
            "content-type": "application/json",
            "correlation_id": "cid",
            "reply_to": f"{queue}-replies",
        }
        assert (msg.correlation_id, msg.reply_to, msg.content_type) == (
            "cid",
            f"{queue}-replies",
            "application/json",
        )
        assert msg.receive_count == 1
        assert await msg.decode() == {"id": 1}

    @pytest.mark.parametrize(
        "body",
        (
            pytest.param(b"", id="empty"),
            pytest.param(b"\x00\x01\xfe\xff", id="not UTF-8"),
            pytest.param(
                b"tab\tand control \x01", id="UTF-8 outside the SQS character set"
            ),
            pytest.param("plain text ünïcode".encode(), id="text"),
        ),
    )
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_any_bytes_body_arrives_unchanged(
        self, queue: str, body: bytes
    ) -> None:
        broker = emulator_broker()
        received: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: SQSMessage) -> None:
            received.set_result(msg.body)

        async with broker:
            await broker.start()
            await broker.publish(body, queue)
            assert await asyncio.wait_for(received, 5) == body

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_text_body_is_sent_as_is(self, queue: str, sqs: "SQSClient") -> None:
        # Other consumers of the queue read the body without knowing FastStream's encoding
        # marker.
        broker = emulator_broker()
        async with broker:
            url = await broker.declare_queue(queue)
            await broker.publish({"id": 1}, queue)

        (message,) = (
            await sqs.receive_message(QueueUrl=url, MessageAttributeNames=["All"])
        )["Messages"]
        assert message["Body"] == '{"id":1}'
        assert "faststream-body-encoding" not in message.get("MessageAttributes", {})

    @pytest.mark.filterwarnings(
        # aiohttp warns when it sends a body this large as raw bytes, as aiobotocore does.
        "ignore:Sending a large body directly with raw bytes:ResourceWarning"
    )
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_message_of_the_sqs_maximum_size_arrives(self, queue: str) -> None:
        broker = emulator_broker()
        received: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        # moto counts only the body toward the 1 MiB limit. SQS counts the attributes too,
        # so there the largest body is smaller by their size.
        body = "x" * (1024 * 1024)

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: str) -> None:
            received.set_result(len(msg))

        async with broker:
            await broker.start()
            await broker.publish(body, queue, headers={"kind": "big"})
            assert await asyncio.wait_for(received, 10) == len(body)

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_too_many_attributes_fail_before_sending(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        # moto accepts 11 attributes where AWS refuses them, so the broker counts them
        # itself.
        broker = emulator_broker()
        async with broker:
            url = await broker.declare_queue(queue)
            # With content-type and correlation_id, eight headers make ten attributes.
            await broker.publish("ok", queue, headers={f"h{i}": "v" for i in range(8)})
            with pytest.raises(ValueError, match="at most 10 attributes"):
                await broker.publish(
                    "too many", queue, headers={f"h{i}": "v" for i in range(9)}
                )

        assert await counts(sqs, url) == (1, 0)

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_header_without_an_attribute_type_is_refused(self, queue: str) -> None:
        broker = emulator_broker()
        async with broker:
            await broker.declare_queue(queue)
            with pytest.raises(TypeError, match="'flag' is a bool"):
                await broker.publish("x", queue, headers={"flag": True})

    @pytest.mark.parametrize(
        "entered",
        (
            pytest.param(connected, id="broker"),
            pytest.param(TestSQSBroker, id="test broker"),
        ),
    )
    @pytest.mark.parametrize(
        ("queue", "options", "error"),
        (
            pytest.param(
                "orders.fifo", {}, "needs a message_group_id", id="FIFO without a group"
            ),
            pytest.param(
                "orders.fifo",
                {"message_group_id": "g", "delay_seconds": 5},
                "cannot set delay_seconds",
                id="FIFO delay",
            ),
            pytest.param(
                "orders", {"headers": {"note": ""}}, "'note' is empty", id="empty header"
            ),
        ),
    )
    @pytest.mark.asyncio()
    async def test_publish_sqs_would_refuse_fails_before_sending(
        self,
        fake_sqs: FakeSQS,
        entered: Any,
        queue: str,
        options: dict[str, Any],
        error: str,
    ) -> None:
        # The test broker makes the same checks, so a test fails where production would.
        async with entered(SQSBroker()) as br:
            with pytest.raises(ValueError, match=error):
                await br.publish("x", queue, **options)
            with pytest.raises(ValueError, match=error):
                await br.publish_batch("x", "y", queue=queue, **options)

        assert fake_sqs.calls == []


@pytest.mark.sqs()
class TestSettlement:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_ack_deletes_the_message(self, queue: str, sqs: "SQSClient") -> None:
        broker = emulator_broker()
        done = asyncio.Event()

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: str) -> None:
            done.set()

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            await asyncio.wait_for(done.wait(), 5)
            url = await broker.declare_queue(queue)

            async def deleted() -> bool:  # The ack follows the handler.
                return await counts(sqs, url) == (0, 0)

            await wait_until(deleted)

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_failed_message_reaches_the_dead_letter_queue(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        # The default REJECT_ON_ERROR calls SQS not at all, so each failure counts as a
        # receive.
        broker = emulator_broker()
        attempts: list[int] = []
        dead_letters = f"{queue}-dlq"

        @broker.subscriber(
            SQSQueue(
                queue,
                declare=True,
                visibility_timeout=1,
                redrive_policy=RedrivePolicy(
                    dead_letter_queue=dead_letters, max_receive_count=2
                ),
            ),
            wait_time_seconds=1,
        )
        async def handle(msg: SQSMessage) -> None:
            attempts.append(msg.receive_count)
            raise RuntimeError

        async with broker:
            await broker.start()
            await broker.publish("poison", queue)
            dead_letter_url = (await sqs.get_queue_url(QueueName=dead_letters))[
                "QueueUrl"
            ]

            async def dead_lettered() -> bool:
                return (await counts(sqs, dead_letter_url))[0] == 1

            await wait_until(dead_lettered, timeout=10)

        assert attempts == [1, 2]
        (message,) = (await sqs.receive_message(QueueUrl=dead_letter_url))["Messages"]
        assert message.get("Body") == "poison"

    @pytest.mark.parametrize(
        "handler",
        (
            pytest.param(raising, id="handler raises"),
            pytest.param(rejecting, id="handler rejects"),
        ),
    )
    @pytest.mark.asyncio()
    async def test_rejected_message_is_left_to_sqs(
        self, fake_sqs: FakeSQS, handler: Any
    ) -> None:
        # A delete or a visibility change would keep the redrive policy from counting
        # the failure. moto shows the dead-lettering above; this shows no call is made.
        fake_sqs.messages = [message(1)]
        broker = SQSBroker(poll_stop_timeout=0)
        broker.subscriber("q", wait_time_seconds=1)(handler)

        async with broker:
            await broker.start()

            async def polling_again() -> (
                bool
            ):  # The one worker is free again: the message is settled.
                return len(fake_sqs.named("receive_message")) == 2

            await wait_until(polling_again)

        assert {name for name, _ in fake_sqs.calls} == {"receive_message"}

    @pytest.mark.asyncio()
    async def test_nack_asks_sqs_for_the_delay(self, fake_sqs: FakeSQS) -> None:
        fake_sqs.messages = [message(1)]
        broker = SQSBroker(poll_stop_timeout=0)

        @broker.subscriber("q", wait_time_seconds=1, ack_policy=AckPolicy.MANUAL)
        async def handle(msg: SQSMessage) -> None:
            await msg.nack(delay=7)

        async with broker:
            await broker.start()

            async def polling_again() -> bool:
                return len(fake_sqs.named("receive_message")) == 2

            await wait_until(polling_again)

        assert [call for call in fake_sqs.calls if call[0] != "receive_message"] == [
            (
                "change_message_visibility",
                {
                    "QueueUrl": f"{QUEUE_URL}q",
                    "ReceiptHandle": "r1",
                    "VisibilityTimeout": 7,
                },
            )
        ]

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_nack_returns_the_message_after_the_delay(self, queue: str) -> None:
        broker = emulator_broker()
        seen: list[tuple[int, float]] = []
        done = asyncio.Event()
        loop = asyncio.get_running_loop()

        @broker.subscriber(
            SQSQueue(queue, declare=True),
            wait_time_seconds=1,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handle(msg: SQSMessage) -> None:
            seen.append((msg.receive_count, loop.time()))
            if msg.receive_count == 1:
                await msg.nack(delay=1)
            else:
                await msg.ack()
                done.set()

        async with broker:
            await broker.start()
            await broker.publish("again", queue)
            await asyncio.wait_for(done.wait(), 5)

        (first, first_at), (second, second_at) = seen
        assert (first, second) == (1, 2)
        assert second_at - first_at >= 0.9

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_nack_without_a_delay_redelivers_at_once(self, queue: str) -> None:
        # The queue would hide the message for 30 seconds after a failure; a nack does not
        # wait for it.
        broker = emulator_broker()
        seen: list[int] = []
        done = asyncio.Event()

        @broker.subscriber(
            SQSQueue(queue, declare=True, visibility_timeout=30), wait_time_seconds=1
        )
        async def handle(msg: SQSMessage) -> None:
            seen.append(msg.receive_count)
            if msg.receive_count == 1:
                await msg.nack()
            else:
                done.set()

        async with broker:
            await broker.start()
            await broker.publish("again", queue)
            await asyncio.wait_for(done.wait(), 5)

        assert seen == [1, 2]

    @pytest.mark.parametrize(
        ("queue", "requested"),
        (
            pytest.param(SQSQueue("q", visibility_timeout=45), 45, id="set on the queue"),
            # Left out, so the timeout the queue has in SQS applies.
            pytest.param(SQSQueue("q"), None, id="not set"),
        ),
    )
    @pytest.mark.asyncio()
    async def test_receive_requests_the_visibility_timeout_of_the_queue(
        self, fake_sqs: FakeSQS, queue: SQSQueue, requested: int | None
    ) -> None:
        broker = SQSBroker(poll_stop_timeout=0)

        @broker.subscriber(queue, wait_time_seconds=1)
        async def handle(msg: str) -> None: ...

        async with broker:
            await broker.start()

            async def polling() -> bool:
                return bool(fake_sqs.named("receive_message"))

            await wait_until(polling)

        assert fake_sqs.named("receive_message")[0].get("VisibilityTimeout") == requested


@pytest.mark.sqs()
class TestPublishResult:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_publish_returns_the_response_of_the_driver(self, queue: str) -> None:
        broker = emulator_broker()
        received: list[str] = []

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: SQSMessage) -> None:
            received.append(msg.raw_message.message_id)

        async with broker:
            await broker.start()
            response: Any = await broker.publish("x", queue)

            async def handled() -> bool:
                return bool(received)

            await wait_until(handled)

        assert response == IsPartialDict(
            MessageId=received[0],
            ResponseMetadata=IsPartialDict(HTTPStatusCode=200),
        )


@pytest.mark.sqs()
class TestQueueAddress:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_reply_goes_to_the_reply_to_queue(self, queue: str) -> None:
        broker = emulator_broker()
        replies: asyncio.Future[tuple[str, str]] = (
            asyncio.get_running_loop().create_future()
        )

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: str) -> str:
            return f"re: {msg}"

        @broker.subscriber(
            SQSQueue(f"{queue}-replies", declare=True), wait_time_seconds=1
        )
        async def reply(msg: str, message: SQSMessage) -> None:
            replies.set_result((msg, message.correlation_id))

        async with broker:
            await broker.start()
            await broker.publish(
                "hi", queue, reply_to=f"{queue}-replies", correlation_id="cid"
            )
            assert await asyncio.wait_for(replies, 5) == ("re: hi", "cid")

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_queue_named_by_url(self, queue: str) -> None:
        broker = emulator_broker()
        received: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        async with broker:
            url = await broker.declare_queue(queue)

        broker = emulator_broker()

        @broker.subscriber(url, wait_time_seconds=1)
        async def handle(msg: str) -> None:
            received.set_result(msg)

        async with broker:
            await broker.start()
            await broker.publish("by url", url)
            assert await asyncio.wait_for(received, 5) == "by url"

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_undeclared_queue_must_exist(self, queue: str) -> None:
        broker = emulator_broker()

        @broker.subscriber(queue)
        async def handle(msg: str) -> None: ...

        async with broker:
            with pytest.raises(Exception, match="NonExistentQueue"):
                await broker.start()


@pytest.mark.sqs()
class TestGetOne:
    @pytest.mark.asyncio()
    async def test_get_one_never_asks_sqs_to_wait_past_its_timeout(
        self, fake_sqs: FakeSQS
    ) -> None:
        # A receive cancelled at the timeout could lose a message SQS has already hidden.
        broker = SQSBroker()
        subscriber = broker.subscriber("q")
        loop = asyncio.get_running_loop()

        async with broker:
            await broker.start()
            started = loop.time()
            assert await subscriber.get_one(timeout=1.5) is None
            elapsed = loop.time() - started

        # SQS waits whole seconds: one second, then one look without a wait at the
        # timeout.
        assert [
            kwargs["WaitTimeSeconds"] for kwargs in fake_sqs.named("receive_message")
        ] == [1, 0]
        assert 1.49 <= elapsed < 3

    @pytest.mark.asyncio()
    async def test_get_one_returns_a_message_that_arrives_at_the_timeout(
        self, fake_sqs: FakeSQS
    ) -> None:
        broker = SQSBroker()
        subscriber = broker.subscriber("q")

        async with broker:
            await broker.start()
            asyncio.get_running_loop().call_later(
                0.1, fake_sqs.messages.append, message(1, "late")
            )
            msg = await subscriber.get_one(timeout=0.3)

        assert msg is not None
        assert msg.body == b"late"


@pytest.mark.sqs()
class TestContext:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_handler_can_take_the_client(self, queue: str) -> None:
        broker = emulator_broker()
        received: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: str, client: Client) -> None:
            received.set_result(client)

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            assert await asyncio.wait_for(received, 5) is broker.config.connection.client

    def test_logged_objects_leave_out_message_content(
        self,
    ) -> None:
        # FastStream logs the raw message no handler accepts, and commands it could not
        # publish.
        settler: Any = None
        received = SQSRawMessage(
            {"MessageId": "id-1", "ReceiptHandle": "handle-1", "Body": "card 4111"},
            f"{QUEUE_URL}q",
            settler,
        )
        command = SQSPublishCommand(
            "card 4111",
            queue="orders",
            headers={"token": "secret"},
            correlation_id="cid",
            _publish_type=PublishType.PUBLISH,
        )

        assert (
            repr(received)
            == f"SQSRawMessage(message_id='id-1', queue_url='{QUEUE_URL}q')"
        )
        assert (
            repr(command)
            == "SQSPublishCommand(queue='orders', messages=1, correlation_id='cid')"
        )
