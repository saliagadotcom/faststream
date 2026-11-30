import pytest

from tests.brokers.base.codec import CodecTestcase

from .basic import SQSMemoryTestcaseConfig


@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestSQSCodec(SQSMemoryTestcaseConfig, CodecTestcase):
    pass
