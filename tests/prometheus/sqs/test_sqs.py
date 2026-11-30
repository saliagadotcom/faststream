import asyncio
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from faststream.sqs import SQSBatchMessage, SQSBroker
from faststream.sqs.prometheus.middleware import SQSPrometheusMiddleware
from tests.brokers.sqs.basic import emulator_broker
from tests.brokers.sqs.test_consume import TestConsume as ConsumeCase
from tests.brokers.sqs.test_publish import TestPublish as PublishCase
from tests.prometheus.basic import LocalPrometheusTestcase

from .basic import BatchSQSPrometheusSettings, SQSPrometheusSettings


@pytest.mark.connected()
@pytest.mark.sqs()
class TestBatchPrometheus(BatchSQSPrometheusSettings, LocalPrometheusTestcase):
    async def test_metrics(  # type: ignore[override]
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        registry = CollectorRegistry()
        middleware = self.get_middleware(registry=registry)

        broker = self.get_broker(apply_types=True, middlewares=(middleware,))

        args, kwargs = self.get_subscriber_params(queue, batch=True)
        message: SQSBatchMessage | None = None

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: SQSBatchMessage) -> None:
            nonlocal message
            message = m
            event.set()

        async with broker:
            # Sent before the subscriber starts: the emulator then returns both in one
            # receive, which SQS itself does not promise.
            await broker.declare_queue(queue)
            await broker.publish_batch("hello", "world", queue=queue)
            await broker.start()
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        assert message is not None
        # Literals: assert_metrics takes its expectation from this same provider.
        assert self.get_settings_provider().get_consume_attrs_from_message(message) == {
            "destination_name": queue,
            "message_size": len("helloworld"),
            "messages_count": 2,
        }
        self.assert_metrics(
            registry=registry,
            message=message,
            exception_class=None,
            custom_labels={},
        )


@pytest.mark.connected()
@pytest.mark.sqs()
class TestPrometheus(
    SQSPrometheusSettings,
    LocalPrometheusTestcase,
):
    pass


@pytest.mark.connected()
@pytest.mark.sqs()
class TestPublishWithPrometheus(PublishCase):
    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> SQSBroker:
        return emulator_broker(
            middlewares=(SQSPrometheusMiddleware(registry=CollectorRegistry()),),
            apply_types=apply_types,
            **kwargs,
        )


@pytest.mark.connected()
@pytest.mark.sqs()
class TestConsumeWithPrometheus(ConsumeCase):
    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> SQSBroker:
        return emulator_broker(
            middlewares=(SQSPrometheusMiddleware(registry=CollectorRegistry()),),
            apply_types=apply_types,
            **kwargs,
        )
