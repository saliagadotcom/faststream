import pytest

from faststream.sqs import SQSBroker, SQSPublisher, SQSRoute, SQSRouter
from tests.brokers.base.option_surface import (
    assert_every_level_takes_the_options_the_broker_takes,
)


@pytest.mark.sqs()
def test_every_level_takes_the_options_the_broker_takes() -> None:
    assert_every_level_takes_the_options_the_broker_takes(
        SQSBroker,
        SQSRouter,
        SQSRoute,
        SQSPublisher,
    )
