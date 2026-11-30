import pytest

from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_fields_example() -> None:
    from docs.docs_src.sqs.message.fields import broker, on_order

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        on_order.mock.assert_called_once_with(1)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_client_example() -> None:
    from docs.docs_src.sqs.message.client import broker, on_order

    async def list_queues(**kwargs: str) -> dict[str, list[str]]:
        return {"QueueUrls": []}

    async with TestSQSBroker(broker) as br:
        client = (await br.connect()).client
        client.list_queues = list_queues  # type: ignore[method-assign,assignment]

        await br.publish(1, "orders")
        on_order.mock.assert_called_once_with(1)
