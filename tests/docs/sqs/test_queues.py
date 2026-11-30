import pytest

from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_declare_example() -> None:
    from docs.docs_src.sqs.queues.declare import broker, on_dead_letter, on_order

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        on_order.mock.assert_called_once_with(1)

        await broker.publish(2, "orders-dlq")
        on_dead_letter.mock.assert_called_once_with(2)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_existing_example() -> None:
    from docs.docs_src.sqs.queues.existing import broker, by_name, by_url

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        by_name.mock.assert_called_once_with(1)

        # A queue is the same one by its URL and by its name.
        await broker.publish(2, "payments")
        by_url.mock.assert_called_once_with(2)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_router_example() -> None:
    from docs.docs_src.sqs.queues.router import broker, on_order

    async with TestSQSBroker(broker):
        await broker.publish(1, "billing-orders")
        on_order.mock.assert_called_once_with(1)
