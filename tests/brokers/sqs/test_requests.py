from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from faststream import BaseMiddleware
from faststream.exceptions import FeatureNotSupportedException
from faststream.sqs.message import SQSRawMessage
from tests.brokers.base.requests import RequestsTestcase

from .basic import SQSMemoryTestcaseConfig, emulator_broker


class Mid(BaseMiddleware):
    async def on_receive(self) -> None:
        assert isinstance(self.msg, SQSRawMessage)
        self.msg.message["Body"] *= 2

    async def consume_scope(
        self, call_next: Callable[[Any], Awaitable[Any]], msg: Any
    ) -> Any:
        msg.body *= 2
        return await call_next(msg)


@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestRequestTestClient(SQSMemoryTestcaseConfig, RequestsTestcase):
    def get_middleware(self, **kwargs: Any) -> Any:
        return Mid


@pytest.mark.connected()
@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_request_is_refused_outside_the_test_broker(queue: str) -> None:
    broker = emulator_broker()

    async with broker:
        await broker.declare_queue(queue)
        with pytest.raises(FeatureNotSupportedException, match="reply_to"):
            await broker.request("hi", queue)
