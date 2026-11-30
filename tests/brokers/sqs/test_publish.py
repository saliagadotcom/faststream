import pytest

from tests.brokers.base.publish import BrokerPublishTestcase

from .basic import SQSTestcaseConfig, declare_queues


@pytest.mark.connected()
@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestPublish(SQSTestcaseConfig, BrokerPublishTestcase):
    async def test_publisher_after_connect(self, queue: str) -> None:
        # SQS refuses a send to a queue that does not exist.
        await declare_queues(queue)
        await super().test_publisher_after_connect(queue)
