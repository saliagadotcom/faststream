import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from dirty_equals import IsList, IsPartialDict
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes as SpanAttr

from faststream.opentelemetry import Baggage, CurrentBaggage
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.sqs import SQSBroker
from faststream.sqs.opentelemetry import SQSTelemetryMiddleware
from tests.brokers.sqs.basic import (
    SQSTestcaseConfig,
    declare_queues,
    emulator_broker,
)
from tests.brokers.sqs.test_consume import TestConsume as ConsumeCase
from tests.brokers.sqs.test_publish import TestPublish as PublishCase
from tests.opentelemetry.basic import LocalTelemetryTestcase


@pytest.mark.connected()
@pytest.mark.sqs()
class TestTelemetry(SQSTestcaseConfig, LocalTelemetryTestcase):
    messaging_system = "aws_sqs"
    include_messages_counters = True
    telemetry_middleware_class = SQSTelemetryMiddleware

    async def test_correct_finalize_tokens(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        tracer_provider: TracerProvider,
    ) -> None:
        # The handler's publishers send to queues nobody declares.
        await declare_queues(f"{queue}-out1", f"{queue}-out2")
        await super().test_correct_finalize_tokens(queue, event, mock, tracer_provider)

    async def test_batch(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(
            meter_provider=meter_provider,
            tracer_provider=tracer_provider,
        )
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        expected_baggage = {"with_batch": "True", "foo": "bar"}

        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: list[Any], baggage: CurrentBaggage) -> None:
            mock(m, baggage=baggage.get_all(), batch=baggage.get_all_batch())
            event.set()

        async with self.patch_broker(broker) as br:
            # Sent before the subscriber starts: the emulator then returns all three
            # in one receive, which SQS itself does not promise.
            await br.declare_queue(queue)
            await br.publish_batch(
                1,
                "hi",
                3,
                queue=queue,
                headers=Baggage({"foo": "bar"}).to_headers(),
            )
            await br.start()
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        _, publish, create_process, process = self.get_spans(trace_exporter)

        assert (publish.attributes or {})[SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT] == 3
        processed: Any = (process.name, dict(process.attributes or {}))
        assert processed == (
            f"{queue} process",
            IsPartialDict({
                SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT: 3,
                SpanAttr.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len("1hi3"),
                MESSAGING_DESTINATION_PUBLISH_NAME: queue,
            }),
        )
        # The three messages share the publish span, so they make one link.
        assert [link.attributes for link in create_process.links] == [
            {SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT: 3}
        ]
        self.assert_metrics(self.get_metrics(metric_reader), count=3)
        # A standard queue does not keep the order of a batch.
        mock.assert_called_once_with(
            IsList(1, "hi", 3, check_order=False),
            baggage=expected_baggage,
            batch=[expected_baggage] * 3,
        )


@pytest.mark.connected()
@pytest.mark.sqs()
class TestPublishWithTelemetry(PublishCase):
    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> SQSBroker:
        return emulator_broker(
            middlewares=(SQSTelemetryMiddleware(),),
            apply_types=apply_types,
            **kwargs,
        )


@pytest.mark.connected()
@pytest.mark.sqs()
class TestConsumeWithTelemetry(ConsumeCase):
    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> SQSBroker:
        return emulator_broker(
            middlewares=(SQSTelemetryMiddleware(),),
            apply_types=apply_types,
            **kwargs,
        )
