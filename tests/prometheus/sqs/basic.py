from typing import Any

from faststream.sqs.prometheus import SQSPrometheusMiddleware
from faststream.sqs.prometheus.provider import (
    BatchSQSMetricsSettingsProvider,
    SQSMetricsSettingsProvider,
)
from tests.brokers.sqs.basic import SQSTestcaseConfig


class BaseSQSPrometheusSettings(SQSTestcaseConfig):
    messaging_system = "aws_sqs"

    def get_middleware(self, **kwargs: Any) -> SQSPrometheusMiddleware:
        return SQSPrometheusMiddleware(**kwargs)


class SQSPrometheusSettings(BaseSQSPrometheusSettings):
    def get_settings_provider(self) -> SQSMetricsSettingsProvider:
        return SQSMetricsSettingsProvider()


class BatchSQSPrometheusSettings(BaseSQSPrometheusSettings):
    def get_settings_provider(self) -> BatchSQSMetricsSettingsProvider:
        return BatchSQSMetricsSettingsProvider()
