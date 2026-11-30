import pytest

from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_basic_example() -> None:
    from docs.docs_src.sqs.fifo.basic import broker, on_event, publish_demo

    async with TestSQSBroker(broker):
        await publish_demo()
        assert [call.args for call in on_event.mock.call_args_list] == [
            ("opened",),
            ("credited",),
        ]


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_publisher_example() -> None:
    from docs.docs_src.sqs.fifo.publisher import audit, broker, on_audit

    async with TestSQSBroker(broker):
        await broker.publish(1, "orders")
        on_audit.mock.assert_called_once_with("order 1 received")
        audit.mock.assert_called_once_with("order 1 received")
