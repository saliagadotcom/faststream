import asyncio
import time
from typing import TYPE_CHECKING, Any

import anyio
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from faststream import AckPolicy
from faststream._internal._compat import ExceptionGroup
from faststream.sqs import SQSBatchMessage, SQSBroker, SQSMessage, SQSQueue
from faststream.sqs.exceptions import BatchEntryError, SQSBatchError
from faststream.sqs.helpers import SQSConnection
from faststream.sqs.message import SQSRawMessage

from .basic import counts, emulator_broker, wait_until
from .fake_sqs import FakeSQS, client_error, message

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient

# asyncio may end a sleep a clock tick early, so a gap that must be at least a sleep
# allows this much.
TICK = 0.01


def receive_count(message: SQSRawMessage) -> int:
    return int(message.system_attributes["ApproximateReceiveCount"])


async def held_receive_broker(
    fake_sqs: FakeSQS, **kwargs: Any
) -> tuple[SQSBroker, list[Any]]:
    """A started broker whose subscriber's receive has two messages it has not returned yet."""
    broker = SQSBroker(**kwargs)
    handled: list[Any] = []

    @broker.subscriber("q", max_workers=2, wait_time_seconds=1)
    async def handle(msg: str) -> None:
        handled.append(msg)

    fake_sqs.messages = [message(1, "a"), message(2, "b")]
    fake_sqs.hold = asyncio.Event()
    await broker.start()
    await asyncio.wait_for(fake_sqs.polling.wait(), 5)
    return broker, handled


def released(fake_sqs: FakeSQS) -> list[list[tuple[str, int]]]:
    return [
        [(e["ReceiptHandle"], e["VisibilityTimeout"]) for e in kwargs["Entries"]]
        for kwargs in fake_sqs.named("change_message_visibility_batch")
    ]


def visibility_changes(fake_sqs: FakeSQS, receipt_handle: str) -> list[int]:
    """The visibility timeouts requested for one message, in the order the requests were sent."""
    changes: list[int] = []
    for name, kwargs in fake_sqs.calls:
        if (
            name == "change_message_visibility"
            and kwargs["ReceiptHandle"] == receipt_handle
        ):
            changes.append(kwargs["VisibilityTimeout"])
        elif name == "change_message_visibility_batch":
            changes += [
                e["VisibilityTimeout"]
                for e in kwargs["Entries"]
                if e["ReceiptHandle"] == receipt_handle
            ]
    return changes


@pytest.mark.sqs()
class TestConcurrency:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_receives_no_more_than_the_free_workers(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        gate = asyncio.Semaphore(0)
        running: list[str] = []

        @broker.subscriber(
            SQSQueue(queue, declare=True), max_workers=2, wait_time_seconds=1
        )
        async def handle(msg: str) -> None:
            running.append(msg)
            await gate.acquire()

        async with broker:
            url = await broker.declare_queue(queue)
            await broker.publish_batch(*(str(i) for i in range(5)), queue=queue)
            await broker.start()

            async def two_running() -> bool:
                return len(running) == 2

            await wait_until(two_running)
            await asyncio.sleep(0.3)  # Long enough for a receive that should not happen.
            # Two handlers hold two messages; the rest stay in the queue for other
            # consumers.
            assert len(running) == 2
            assert await counts(sqs, url) == (3, 2)

            gate.release()

            async def three_started() -> bool:
                return len(running) == 3

            await wait_until(three_started)
            # One worker came free, so one more message was received: not two, and not the
            # rest.
            assert await counts(sqs, url) == (2, 2)

            for _ in range(4):
                gate.release()

            async def all_done() -> bool:
                return await counts(sqs, url) == (0, 0)

            await wait_until(all_done)

        assert sorted(running) == ["0", "1", "2", "3", "4"]

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_long_polls_do_not_starve_a_publish(self, queue: str) -> None:
        # botocore's default pool of 10 connections would all be held by the long polls.
        broker = emulator_broker()
        received: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        for n in range(12):

            @broker.subscriber(
                SQSQueue(f"{queue}-{n}", declare=True)
            )  # A 20 second poll each.
            async def handle(msg: str) -> None:
                received.set_result(msg)

        async with broker:
            await broker.start()
            await asyncio.sleep(0.5)  # Every subscriber has its poll open.
            with anyio.fail_after(5):
                await broker.publish("through", f"{queue}-0")
                assert await received == "through"

    @pytest.mark.asyncio()
    async def test_receive_errors_back_off_and_recover(
        self, fake_sqs: FakeSQS, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "faststream.sqs.subscriber.usecase.RECEIVE_ERROR_BACKOFF", 0.05
        )
        fake_sqs.errors["receive_message"] = [
            ConnectionError("network down"),
            ConnectionError("network down"),
        ]
        fake_sqs.messages = [message(1)]
        broker = SQSBroker(poll_stop_timeout=0)
        handled = asyncio.Event()

        @broker.subscriber("q", wait_time_seconds=1)
        async def handle(msg: str) -> None:
            handled.set()

        async with broker:
            await broker.start()
            await asyncio.wait_for(handled.wait(), 5)

            async def deleted() -> bool:
                return bool(fake_sqs.named("delete_message"))

            await wait_until(deleted)

        first, second, third = fake_sqs.times("receive_message")[:3]
        # The wait doubles after each failure.
        assert second - first >= 0.05 - TICK
        assert third - second >= 0.1 - TICK
        assert fake_sqs.named("delete_message") == [
            {"QueueUrl": "https://sqs.fake/000000000000/q", "ReceiptHandle": "r1"}
        ]


@pytest.mark.sqs()
class TestBatchSubscriber:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_batch_subscriber_handles_a_receive_together(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        batches: list[list[Any]] = []

        @broker.subscriber(
            SQSQueue(queue, declare=True), batch=True, max_messages=3, wait_time_seconds=1
        )
        async def handle(body: list[Any], msg: SQSBatchMessage) -> None:
            batches.append(body)
            assert [h["n"] for h in msg.batch_headers] == [str(m["n"]) for m in body]

        async with broker:
            url = await broker.declare_queue(queue)
            for i in range(5):
                await broker.publish({"n": i}, queue, headers={"n": str(i)})
            await broker.start()

            async def drained() -> bool:
                return sum(len(b) for b in batches) == 5 and await counts(sqs, url) == (
                    0,
                    0,
                )

            await wait_until(drained)

        assert all(len(b) <= 3 for b in batches)
        assert sorted(m["n"] for b in batches for m in b) == [0, 1, 2, 3, 4]

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_batch_nack_returns_every_message(self, queue: str) -> None:
        broker = emulator_broker()
        deliveries: list[list[int]] = []

        @broker.subscriber(
            SQSQueue(queue, declare=True),
            batch=True,
            wait_time_seconds=1,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handle(msg: SQSBatchMessage) -> None:
            deliveries.append([receive_count(m) for m in msg.raw_message])
            if len(deliveries) == 1:
                await msg.nack()
            else:
                await msg.ack()

        async with broker:
            await broker.start()
            await broker.publish_batch("a", "b", "c", queue=queue)

            async def redelivered() -> bool:
                return sum(len(d) for d in deliveries[1:]) == 3

            await wait_until(redelivered)

        assert sorted(deliveries[0]) == [1, 1, 1]
        assert sorted(n for d in deliveries[1:] for n in d) == [2, 2, 2]

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("settle", "operation"),
        (
            pytest.param("ack", "DeleteMessageBatch", id="ack"),
            pytest.param("nack", "ChangeMessageVisibilityBatch", id="nack"),
        ),
    )
    async def test_batch_settle_reports_the_messages_sqs_refused(
        self, fake_sqs: FakeSQS, settle: str, operation: str
    ) -> None:
        fake_sqs.messages = [message(n) for n in range(3)]
        fake_sqs.refused_handles = {"r1"}
        broker = SQSBroker(poll_stop_timeout=0)
        errors: list[SQSBatchError] = []
        handled = asyncio.Event()

        @broker.subscriber(
            SQSQueue("q", visibility_timeout=60),
            batch=True,
            wait_time_seconds=1,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handle(msg: SQSBatchMessage) -> None:
            try:
                await getattr(msg, settle)()
            except SQSBatchError as e:
                errors.append(e)
            handled.set()

        async with broker:
            await broker.start()
            with anyio.fail_after(5):
                await handled.wait()

        assert [(e.operation, e.failed, e.succeeded) for e in errors] == [
            (
                operation,
                (BatchEntryError(1, "ReceiptHandleIsInvalid", "expired", True),),
                {0: "0", 2: "2"},
            )
        ]


@pytest.mark.sqs()
class TestPublishBatch:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_publish_batch_returns_results_in_order_across_chunks(
        self, queue: str
    ) -> None:
        broker = emulator_broker()
        async with broker:
            url = await broker.declare_queue(queue)
            results = await broker.publish_batch(*range(23), queue=queue)
            sent: dict[str, Any] = {}
            with anyio.fail_after(10):
                while len(sent) < 23:
                    response = await broker.config.connection.client.receive_message(
                        QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1
                    )
                    sent |= {
                        m.get("MessageId"): m.get("Body")
                        for m in response.get("Messages", [])
                    }

        assert [sent[r["MessageId"]] for r in results] == [str(n) for n in range(23)]

    @pytest.mark.asyncio()
    async def test_publish_batch_reports_partial_failure(self, fake_sqs: FakeSQS) -> None:
        fake_sqs.failed_ids = {"3", "12"}
        broker = SQSBroker()

        async with broker:
            with pytest.raises(SQSBatchError) as raised:
                await broker.publish_batch(*range(15), queue="q")

        # Every chunk is sent, so the error tells exactly which messages to retry.
        assert [
            len(kwargs["Entries"]) for kwargs in fake_sqs.named("send_message_batch")
        ] == [10, 5]
        assert raised.value.failed == (
            BatchEntryError(
                index=3, code="InvalidParameterValue", message="bad", sender_fault=True
            ),
            BatchEntryError(
                index=12, code="InvalidParameterValue", message="bad", sender_fault=True
            ),
        )
        assert sorted(raised.value.succeeded) == [
            i for i in range(15) if i not in {3, 12}
        ]
        assert raised.value.not_attempted == ()

    @pytest.mark.asyncio()
    async def test_publish_batch_stops_at_a_request_that_fails(
        self, fake_sqs: FakeSQS
    ) -> None:
        refused = client_error("ServiceUnavailable", "SendMessageBatch")
        fake_sqs.errors["send_message_batch"] = [None, refused]
        broker = SQSBroker()

        async with broker:
            with pytest.raises(SQSBatchError) as raised:
                await broker.publish_batch(*range(25), queue="q")

        # The third request is never sent: a FIFO queue must not get it without the
        # second.
        assert [
            [e["Id"] for e in kwargs["Entries"]]
            for kwargs in fake_sqs.named("send_message_batch")
        ] == [
            [str(n) for n in range(10)],
            [str(n) for n in range(10, 20)],
        ]
        assert raised.value.succeeded == {n: f"m{n}" for n in range(10)}
        assert raised.value.failed == tuple(
            BatchEntryError(
                index=n,
                code="ServiceUnavailable",
                message="ServiceUnavailable happened",
                sender_fault=False,
            )
            for n in range(10, 20)
        )
        assert raised.value.not_attempted == (20, 21, 22, 23, 24)
        assert raised.value.__cause__ is refused

    @pytest.mark.asyncio()
    async def test_publish_batch_raises_the_driver_error_when_the_first_request_fails(
        self, fake_sqs: FakeSQS
    ) -> None:
        unreachable = EndpointConnectionError(endpoint_url="https://sqs.fake")
        fake_sqs.errors["send_message_batch"] = [unreachable]
        broker = SQSBroker()

        async with broker:
            # Nothing was sent, so there is no partial result to wrap.
            with pytest.raises(EndpointConnectionError) as raised:
                await broker.publish_batch(*range(15), queue="q")

        assert raised.value is unreachable
        assert len(fake_sqs.named("send_message_batch")) == 1


@pytest.mark.sqs()
class TestHeartbeat:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_heartbeat_keeps_a_long_handler_message_hidden(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker()
        calls: list[int] = []
        finish = asyncio.Event()

        @broker.subscriber(
            SQSQueue(queue, declare=True, visibility_timeout=2), wait_time_seconds=1
        )
        async def handle(msg: SQSMessage) -> None:
            calls.append(msg.receive_count)
            await finish.wait()

        async with broker:
            await broker.start()
            url = (await sqs.get_queue_url(QueueName=queue))["QueueUrl"]
            await broker.publish("slow", queue)

            async def started() -> bool:
                return bool(calls)

            await wait_until(started)
            await asyncio.sleep(
                3.5
            )  # Past the visibility timeout, twice the heartbeat interval.
            assert await counts(sqs, url) == (0, 1)
            finish.set()

            async def deleted() -> bool:
                return await counts(sqs, url) == (0, 0)

            await wait_until(deleted)

        assert calls == [1]

    @pytest.mark.asyncio()
    async def test_failed_heartbeat_is_retried_before_the_message_reappears(
        self, fake_sqs: FakeSQS
    ) -> None:
        fake_sqs.messages = [message(1)]
        fake_sqs.errors["change_message_visibility"] = [ConnectionError("network down")]
        broker = SQSBroker(poll_stop_timeout=0)
        finish = asyncio.Event()

        @broker.subscriber(SQSQueue("q", visibility_timeout=2), wait_time_seconds=1)
        async def handle(msg: str) -> None:
            await finish.wait()

        async with broker:
            await broker.start()

            async def three_heartbeats() -> bool:
                return len(fake_sqs.named("change_message_visibility")) >= 3

            await wait_until(three_heartbeats, timeout=10)
            finish.set()

        heartbeats = fake_sqs.named("change_message_visibility")[:3]
        assert [(h["ReceiptHandle"], h["VisibilityTimeout"]) for h in heartbeats] == [
            ("r1", 2)
        ] * 3
        failed, retry, regular = fake_sqs.times("change_message_visibility")[:3]
        # A heartbeat comes every half timeout, here 1 second. After a failure the
        # retry comes after a tenth of it, before the message reappears.
        assert 0.2 - TICK <= retry - failed < 0.6
        assert regular - retry >= 1 - TICK

    @pytest.mark.asyncio()
    async def test_one_failed_heartbeat_request_does_not_stop_the_others(
        self, fake_sqs: FakeSQS
    ) -> None:
        fake_sqs.messages = [message(n) for n in range(12)]
        fake_sqs.errors["change_message_visibility_batch"] = [
            client_error("ServiceUnavailable", "ChangeMessageVisibilityBatch")
        ]
        broker = SQSBroker(poll_stop_timeout=0)
        finish = asyncio.Event()

        @broker.subscriber(
            SQSQueue("q", visibility_timeout=2), max_workers=12, wait_time_seconds=1
        )
        async def handle(msg: str) -> None:
            await finish.wait()

        async with broker:
            await broker.start()

            async def two_requests() -> bool:
                return len(fake_sqs.named("change_message_visibility_batch")) >= 2

            await wait_until(two_requests, timeout=10)
            finish.set()

        # Twelve messages take two requests. The first fails; the second is still sent,
        # not skipped until the retry.
        failed, sent = fake_sqs.named("change_message_visibility_batch")[:2]
        assert [e["ReceiptHandle"] for e in failed["Entries"]] == [
            f"r{n}" for n in range(10)
        ]
        assert [
            (e["ReceiptHandle"], e["VisibilityTimeout"]) for e in sent["Entries"]
        ] == [("r10", 2), ("r11", 2)]

    @pytest.mark.asyncio()
    async def test_heartbeat_never_lands_after_a_nack(self, fake_sqs: FakeSQS) -> None:
        # A heartbeat that reached SQS after a nack would hide the message for a whole
        # timeout again.
        fake_sqs.messages = [message(n) for n in range(12)]
        fake_sqs.hold_visibility = asyncio.Event()
        broker = SQSBroker(poll_stop_timeout=0)
        nack_now = asyncio.Event()
        finish = asyncio.Event()

        @broker.subscriber(
            SQSQueue("q", visibility_timeout=2),
            max_workers=12,
            wait_time_seconds=1,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handle(msg: SQSMessage) -> None:
            if msg.raw_message.message_id in {"0", "11"}:
                await nack_now.wait()
                await msg.nack()
            await finish.wait()

        async with broker:
            await broker.start()
            with anyio.fail_after(10):
                # The heartbeat's first request, for r0 to r9, is on its way; r10 and r11
                # come next.
                await fake_sqs.visibility_held.wait()
            nack_now.set()
            await asyncio.sleep(0.1)
            # r0 is named in the request on its way, so its nack must wait for that
            # request.
            assert visibility_changes(fake_sqs, "r0") == [2]
            fake_sqs.hold_visibility.set()

            async def nacked() -> bool:
                return all(
                    0 in visibility_changes(fake_sqs, handle) for handle in ("r0", "r11")
                )

            await wait_until(nacked)
            finish.set()

        assert visibility_changes(fake_sqs, "r0") == [2, 0]
        # r11 began settling before the heartbeat reached it, so the heartbeat left it
        # out.
        assert visibility_changes(fake_sqs, "r11") == [0]
        # The heartbeat still extended the message no one settled.
        assert visibility_changes(fake_sqs, "r10") == [2]

    @pytest.mark.asyncio()
    async def test_message_stays_extended_after_a_failed_manual_ack(
        self, fake_sqs: FakeSQS
    ) -> None:
        # The handler can still ack it; until then another consumer must not receive it.
        fake_sqs.messages = [message(1)]
        fake_sqs.errors["delete_message"] = [
            client_error("ThrottlingException", "DeleteMessage")
        ]
        broker = SQSBroker(poll_stop_timeout=0)
        acked = asyncio.Event()

        @broker.subscriber(
            SQSQueue("q", visibility_timeout=2),
            wait_time_seconds=1,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handle(msg: SQSMessage) -> None:
            with pytest.raises(ClientError):
                await msg.ack()

            async def extended() -> bool:
                return bool(fake_sqs.named("change_message_visibility"))

            await wait_until(extended, timeout=5)
            await msg.ack()
            acked.set()

        async with broker:
            await broker.start()
            with anyio.fail_after(10):
                await acked.wait()

        assert [
            h["ReceiptHandle"] for h in fake_sqs.named("change_message_visibility")
        ] == ["r1"]
        assert [d["ReceiptHandle"] for d in fake_sqs.named("delete_message")] == [
            "r1",
            "r1",
        ]


@pytest.mark.sqs()
class TestStop:
    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_stop_waits_for_running_handlers(
        self, queue: str, sqs: "SQSClient"
    ) -> None:
        broker = emulator_broker(graceful_timeout=5)
        entered = asyncio.Event()
        finished: list[str] = []

        @broker.subscriber(SQSQueue(queue, declare=True), wait_time_seconds=1)
        async def handle(msg: str) -> None:
            entered.set()
            await asyncio.sleep(0.5)
            finished.append(msg)

        await broker.start()
        url = await broker.declare_queue(queue)
        await broker.publish("in flight", queue)
        await asyncio.wait_for(entered.wait(), 5)
        await broker.stop()

        assert finished == ["in flight"]
        assert await counts(sqs, url) == (0, 0)

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_stop_cancels_the_long_poll_after_poll_stop_timeout(
        self, queue: str
    ) -> None:
        broker = emulator_broker(poll_stop_timeout=1)

        @broker.subscriber(SQSQueue(queue, declare=True))  # A 20 second poll.
        async def handle(msg: str) -> None: ...

        await broker.start()
        await asyncio.sleep(0.2)
        started = time.monotonic()
        await broker.stop()
        assert 1 - TICK <= time.monotonic() - started < 5

    @pytest.mark.asyncio()
    async def test_stop_gives_an_open_receive_time_to_return_and_releases_its_messages(
        self, fake_sqs: FakeSQS
    ) -> None:
        fake_sqs.hold_survives_cancel = (
            False  # Cancelling this receive would lose its messages.
        )
        broker, handled = await held_receive_broker(
            fake_sqs
        )  # poll_stop_timeout is 1 second.

        stopping = asyncio.create_task(broker.stop())
        await asyncio.sleep(0.2)
        assert not stopping.done()
        # The response arrives within the second.
        assert fake_sqs.hold is not None
        fake_sqs.hold.set()
        await asyncio.wait_for(stopping, 5)

        assert fake_sqs.dropped == []
        assert handled == []
        assert released(fake_sqs) == [[("r1", 0), ("r2", 0)]]

    @pytest.mark.parametrize(
        "options",
        (
            pytest.param({"poll_stop_timeout": 0}, id="no wait"),
            pytest.param(
                {"poll_stop_timeout": 5, "graceful_timeout": 0.1},
                id="graceful timeout is shorter",
            ),
        ),
    )
    @pytest.mark.asyncio()
    async def test_stop_cancels_an_open_receive_when_its_wait_is_over(
        self, fake_sqs: FakeSQS, options: dict[str, Any]
    ) -> None:
        fake_sqs.hold_survives_cancel = False
        broker, handled = await held_receive_broker(fake_sqs, **options)

        with anyio.fail_after(2):
            await broker.stop()

        # The cancelled response is gone; SQS returns its messages after their visibility
        # timeout.
        assert [m["ReceiptHandle"] for m in fake_sqs.dropped] == ["r1", "r2"]
        assert handled == []
        assert released(fake_sqs) == []

    @pytest.mark.asyncio()
    async def test_messages_received_while_stopping_are_released(
        self, fake_sqs: FakeSQS
    ) -> None:
        # The response of this receive is already on its way when stop() cancels it.
        broker, handled = await held_receive_broker(fake_sqs, poll_stop_timeout=0)

        stopping = asyncio.create_task(broker.stop())
        await asyncio.sleep(0.1)
        # It waits for the poll it cancelled to come back.
        assert not stopping.done()
        assert fake_sqs.hold is not None
        fake_sqs.hold.set()
        await asyncio.wait_for(stopping, 5)

        assert handled == []
        assert released(fake_sqs) == [[("r1", 0), ("r2", 0)]]

    @pytest.mark.asyncio()
    async def test_subscriber_stopped_during_a_receive_keeps_its_workers_after_a_restart(
        self, fake_sqs: FakeSQS
    ) -> None:
        fake_sqs.messages = [message(1)]
        fake_sqs.hold = (
            asyncio.Event()
        )  # Never set: the receive outlives stop() and its graceful timeout.
        broker = SQSBroker(graceful_timeout=0.05)
        handled = asyncio.Event()

        @broker.subscriber("q", wait_time_seconds=1)  # One worker.
        async def handle(msg: str) -> None:
            handled.set()

        await broker.start()
        await asyncio.wait_for(fake_sqs.polling.wait(), 5)
        await broker.stop()

        fake_sqs.hold = None
        await broker.start()
        try:
            # The worker the cancelled receive had reserved is free again.
            await asyncio.wait_for(handled.wait(), 5)
        finally:
            await broker.stop()

    @pytest.mark.usefixtures("fake_sqs")
    @pytest.mark.asyncio()
    async def test_connection_is_closed_when_a_subscriber_fails_to_stop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        closed: list[SQSConnection] = []

        async def close(connection: SQSConnection) -> None:
            closed.append(connection)

        async def fail(subscriber: Any) -> None:
            raise RuntimeError

        broker = SQSBroker()
        subscriber = broker.subscriber("q")
        await broker.start()
        connection = broker.config.connection
        monkeypatch.setattr(SQSConnection, "close", close)
        monkeypatch.setattr(type(subscriber), "stop", fail)

        with pytest.raises(ExceptionGroup, match="Failed to stop subscribers"):
            await broker.stop()

        assert closed == [connection]
        assert await broker.ping() is False
