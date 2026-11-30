import pytest

from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_basic_example() -> None:
    from docs.docs_src.sqs.basic import broker, on_order, publish_demo

    async with TestSQSBroker(broker):
        await publish_demo()
        on_order.mock.assert_called_once_with(1)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_emulator_example() -> None:
    from docs.docs_src.sqs.emulator import broker, session

    assert broker.specification.url == ["http://localhost:4566"]
    assert (await session.get_credentials()).access_key == "test"
