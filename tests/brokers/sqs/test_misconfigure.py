from typing import Any

import pytest
from aiobotocore.client import AioBaseClient

from faststream.exceptions import SetupError
from faststream.sqs import SQSBroker, annotations
from tests.brokers.base.driver_annotations import DriverAnnotationTestcase

from .basic import SQSMemoryTestcaseConfig


@pytest.mark.sqs()
class TestDriverAnnotations(SQSMemoryTestcaseConfig, DriverAnnotationTestcase):
    driver_class = AioBaseClient
    driver_path = "aiobotocore.client.AioBaseClient"
    context_annotation = annotations.Client
    annotation_import = "from faststream.sqs.annotations import Client"


@pytest.mark.sqs()
class TestSubscriberOptions:
    @pytest.mark.parametrize(
        ("options", "error"),
        (
            pytest.param({"max_messages": 11}, "max_messages", id="max_messages"),
            pytest.param(
                {"wait_time_seconds": 21},
                "wait_time_seconds",
                id="wait_time_seconds",
            ),
            # Without a wait, a subscriber of an empty queue calls SQS in a tight loop.
            pytest.param({"wait_time_seconds": 0}, "between 1 and 20", id="no wait"),
            pytest.param({"max_workers": 0}, "max_workers", id="max_workers"),
            pytest.param(
                {"max_workers": 2, "batch": True},
                "one message or batch at a time",
                id="concurrent batch",
            ),
        ),
    )
    def test_options_outside_sqs_limits_are_refused(
        self,
        options: dict[str, Any],
        error: str,
    ) -> None:
        with pytest.raises(SetupError, match=error):
            SQSBroker().subscriber("q", **options)

    def test_fifo_subscriber_handles_one_message_at_a_time(self) -> None:
        with pytest.raises(SetupError, match="one message or batch at a time"):
            SQSBroker().subscriber("orders.fifo", max_workers=2)

    def test_negative_poll_stop_timeout_is_refused(self) -> None:
        with pytest.raises(SetupError, match="poll_stop_timeout"):
            SQSBroker(poll_stop_timeout=-1)
