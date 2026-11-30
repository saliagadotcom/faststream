import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.specification import Tag
from faststream.sqs import SQSBroker
from tests.asyncapi.base.v3_0_0 import get_3_0_0_schema


@pytest.mark.sqs()
def test_base(snapshot_json: SnapshotAssertion) -> None:
    broker = SQSBroker(
        region_name="eu-west-1",
        protocol_version="2012-11-05",
        description="Test description",
        tags=(Tag(name="some-tag", description="experimental"),),
    )
    schema = get_3_0_0_schema(broker)

    assert schema == snapshot_json


@pytest.mark.sqs()
def test_endpoint_url(snapshot_json: SnapshotAssertion) -> None:
    broker = SQSBroker(endpoint_url="http://localhost:4566")
    schema = get_3_0_0_schema(broker)

    assert schema == snapshot_json


@pytest.mark.sqs()
def test_custom(snapshot_json: SnapshotAssertion) -> None:
    broker = SQSBroker(
        endpoint_url="http://localhost:4566",
        specification_url="https://sqs.us-east-1.amazonaws.com",
    )
    schema = get_3_0_0_schema(broker)

    assert schema == snapshot_json
