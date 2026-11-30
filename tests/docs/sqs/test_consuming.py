import pytest

from faststream import TestApp
from faststream.sqs import TestSQSBroker


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_concurrent_example() -> None:
    from docs.docs_src.sqs.consuming.concurrent import broker, render

    async with TestSQSBroker(broker):
        await broker.publish(1, "thumbnails")
        render.mock.assert_called_once_with(1)


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_batch_example() -> None:
    from docs.docs_src.sqs.consuming.batch import broker, store

    async with TestSQSBroker(broker):
        await broker.publish_batch({"page": "/"}, {"page": "/docs"}, queue="clicks")
        store.mock.assert_called_once_with([{"page": "/"}, {"page": "/docs"}])


@pytest.mark.sqs()
@pytest.mark.asyncio()
async def test_dynamic_example(capsys: pytest.CaptureFixture[str]) -> None:
    from docs.docs_src.sqs.consuming.dynamic import app, broker, subscriber

    async with TestSQSBroker(broker) as br:
        await br.publish("monthly", "reports")
        await subscriber.start()

        async with TestApp(app):
            pass

    assert capsys.readouterr().out == "monthly\n"
