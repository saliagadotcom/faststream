import asyncio
from typing import Any

import anyio
import pytest
from botocore.exceptions import EndpointConnectionError

from faststream.sqs import SQSBroker
from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import emulator_session
from .fake_sqs import FakeSQS, client_error
from .settings import Settings


@pytest.mark.connected()
@pytest.mark.sqs()
class TestConnection(BrokerConnectionTestcase):
    broker = SQSBroker

    def get_broker_args(self, settings: Settings) -> dict[str, Any]:
        return {
            "session": emulator_session(),
            "region_name": settings.region_name,
            "endpoint_url": settings.endpoint_url,
        }

    @pytest.mark.asyncio()
    async def test_ping_before_connect(self, settings: Settings) -> None:
        broker = self.broker(**self.get_broker_args(settings))

        assert not await broker.ping()


@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestPing:
    @pytest.mark.parametrize(
        ("error", "alive"),
        (
            # SQS answered, even though the credentials may not list queues.
            pytest.param(
                client_error("AccessDenied", "ListQueues", sender_fault=True),
                True,
                id="access denied",
            ),
            pytest.param(
                EndpointConnectionError(endpoint_url="https://sqs.fake"),
                False,
                id="unreachable",
            ),
        ),
    )
    async def test_ping_tells_an_answer_from_no_connection(
        self,
        fake_sqs: FakeSQS,
        error: Exception,
        alive: bool,
    ) -> None:
        fake_sqs.errors["list_queues"] = [error]

        async with SQSBroker() as broker:
            assert await broker.ping() is alive

    async def test_ping_gives_up_after_its_timeout(
        self,
        fake_sqs: FakeSQS,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def never_answers(**kwargs: Any) -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(fake_sqs, "list_queues", never_answers)

        async with SQSBroker() as broker:
            with anyio.fail_after(2):
                assert await broker.ping(timeout=0.05) is False
