import pytest

from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_manual_example(monkeypatch: pytest.MonkeyPatch) -> None:
    from docs.docs_src.sqs.ack import manual

    async def rate_limited(order_id: int) -> None:
        raise manual.RateLimited

    async with TestSQSBroker(manual.broker):
        await manual.broker.publish(1, "payments")
        manual.pay.mock.assert_called_once_with(1)

        monkeypatch.setattr(manual, "charge", rate_limited)
        await manual.broker.publish(2, "payments")
        manual.pay.mock.assert_called_with(2)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_dead_letter_example() -> None:
    from docs.docs_src.sqs.ack.dead_letter import broker, pay

    async with TestSQSBroker(broker):
        await broker.publish(1, "payments")
        pay.mock.assert_called_once_with(1)

        with pytest.raises(ValueError, match="Unknown order"):
            await broker.publish(-1, "payments")
