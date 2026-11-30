import asyncio
from unittest.mock import MagicMock

import pytest

from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    MiddlewareTestcase,
    MiddlewaresOrderTestcase,
)

from .basic import SQSMemoryTestcaseConfig, SQSTestcaseConfig, declare_queues


@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestMiddlewaresOrder(SQSMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    pass


@pytest.mark.connected()
@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestMiddlewares(SQSTestcaseConfig, MiddlewareTestcase):
    async def test_global_publisher_middleware(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        # The handler's publishers send to queues nobody declares.
        await declare_queues(f"{queue}1", f"{queue}2")
        await super().test_global_publisher_middleware(queue, mock, event)


@pytest.mark.connected()
@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestExceptionMiddlewares(SQSTestcaseConfig, ExceptionMiddlewareTestcase):
    pass
