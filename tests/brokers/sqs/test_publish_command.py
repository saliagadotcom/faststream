import pytest

from faststream.sqs.response import SQSPublishCommand
from tests.brokers.base.publish_command import BatchPublishCommandTestcase


@pytest.mark.sqs()
class TestPublishCommand(BatchPublishCommandTestcase):
    publish_command_cls = SQSPublishCommand
