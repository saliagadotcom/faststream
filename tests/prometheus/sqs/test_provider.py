from types import SimpleNamespace
from typing import Any

import pytest

from faststream.sqs.prometheus.provider import (
    BatchSQSMetricsSettingsProvider,
    SQSMetricsSettingsProvider,
    settings_provider_factory,
)
from tests.prometheus.basic import LocalMetricsSettingsProviderTestcase

from .basic import BatchSQSPrometheusSettings, SQSPrometheusSettings

QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/"


class LocalBaseSQSMetricsSettingsProviderTestcase(
    LocalMetricsSettingsProviderTestcase,
):
    @pytest.mark.parametrize(
        "destination",
        (
            pytest.param("{queue}", id="name"),
            pytest.param(QUEUE_URL + "{queue}", id="url"),
        ),
    )
    def test_get_publish_destination_name_from_cmd(
        self,
        queue: str,
        destination: str,
    ) -> None:
        provider = self.get_settings_provider()
        command: Any = SimpleNamespace(destination=destination.format(queue=queue))

        destination_name = provider.get_publish_destination_name_from_cmd(command)

        assert destination_name == queue


@pytest.mark.sqs()
class TestSQSMetricsSettingsProvider(
    SQSPrometheusSettings,
    LocalBaseSQSMetricsSettingsProviderTestcase,
):
    def test_get_consume_attrs_from_message(self, queue: str) -> None:
        body = b"Hello"
        message: Any = SimpleNamespace(
            body=body,
            raw_message=SimpleNamespace(queue_url=f"{QUEUE_URL}{queue}"),
        )

        provider = self.get_settings_provider()
        attrs = provider.get_consume_attrs_from_message(message)

        assert attrs == {
            "destination_name": queue,
            "message_size": len(body),
            "messages_count": 1,
        }


@pytest.mark.sqs()
class TestBatchSQSMetricsSettingsProvider(
    BatchSQSPrometheusSettings,
    LocalBaseSQSMetricsSettingsProviderTestcase,
):
    def test_get_consume_attrs_from_message(self, queue: str) -> None:
        body = [b"Hi ", b"again, ", b"FastStream!"]
        message: Any = SimpleNamespace(
            body=body,
            raw_message=[
                SimpleNamespace(queue_url=f"{QUEUE_URL}{queue}") for _ in range(3)
            ],
        )

        provider = self.get_settings_provider()
        attrs = provider.get_consume_attrs_from_message(message)

        assert attrs == {
            "destination_name": queue,
            "message_size": len(bytearray().join(body)),
            "messages_count": 3,
        }


@pytest.mark.sqs()
@pytest.mark.parametrize(
    ("msg", "expected_provider"),
    (
        pytest.param(
            SimpleNamespace(),
            SQSMetricsSettingsProvider(),
            id="message",
        ),
        pytest.param(
            [SimpleNamespace(), SimpleNamespace()],
            BatchSQSMetricsSettingsProvider(),
            id="batch message",
        ),
        pytest.param(
            None,
            SQSMetricsSettingsProvider(),
            id="None is default",
        ),
    ),
)
def test_settings_provider_factory(
    msg: Any,
    expected_provider: SQSMetricsSettingsProvider | BatchSQSMetricsSettingsProvider,
) -> None:
    provider = settings_provider_factory(msg)

    assert isinstance(provider, type(expected_provider))
