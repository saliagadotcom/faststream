from unittest.mock import MagicMock

import pytest

from faststream.sqs import TestSQSBroker
from faststream.sqs.exceptions import SQSBatchError


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_publish_example() -> None:
    from docs.docs_src.sqs.publishing.publish import broker, on_order, publish_demo

    async with TestSQSBroker(broker):
        await publish_demo()
        on_order.mock.assert_called_once_with({"id": 1})


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_batch_example(monkeypatch: pytest.MonkeyPatch) -> None:
    from docs.docs_src.sqs.publishing.batch import broker, on_order, publish_orders

    logger = MagicMock()

    async with TestSQSBroker(broker):
        assert len(await publish_orders([1, 2, 3], logger)) == 3
        assert on_order.mock.call_count == 3

        async def refuse(*args: object, **kwargs: object) -> None:
            raise SQSBatchError("SendMessageBatch", [], {})  # ruff: ignore[raw-string-in-exception]

        monkeypatch.setattr(broker, "publish_batch", refuse)
        with pytest.raises(SQSBatchError):
            await publish_orders([4], logger)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_publisher_object_example() -> None:
    from docs.docs_src.sqs.publishing.publisher_object import (
        broker,
        invoices,
        on_invoice,
    )

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        on_invoice.mock.assert_called_once_with({"order_id": 1})
        invoices.mock.assert_called_once_with({"order_id": 1})


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_publisher_decorator_example() -> None:
    from docs.docs_src.sqs.publishing.publisher_decorator import broker, on_invoice

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        on_invoice.mock.assert_called_once_with({"order_id": 1})


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_reply_to_example() -> None:
    from docs.docs_src.sqs.publishing.reply_to import broker, on_price, publish_demo

    async with TestSQSBroker(broker):
        await publish_demo()
        on_price.mock.assert_called_once_with(9.99)
