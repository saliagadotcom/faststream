import pytest

from tests.brokers.base.include_router import (
    IncludePublisherTestcase,
    IncludeSubscriberTestcase,
)

from .basic import SQSMemoryTestcaseConfig


@pytest.mark.sqs()
class TestSubscriber(SQSMemoryTestcaseConfig, IncludeSubscriberTestcase):
    pass


@pytest.mark.sqs()
class TestPublisher(SQSMemoryTestcaseConfig, IncludePublisherTestcase):
    pass
