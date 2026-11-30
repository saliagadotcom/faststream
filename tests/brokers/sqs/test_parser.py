import pytest

from tests.brokers.base.parser import CustomParserTestcase

from .basic import SQSTestcaseConfig


@pytest.mark.connected()
@pytest.mark.sqs()
@pytest.mark.asyncio()
class TestCustomParser(SQSTestcaseConfig, CustomParserTestcase):
    pass
