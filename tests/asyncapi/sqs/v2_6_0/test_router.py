from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.specification.base import Specification
from faststream.sqs import SQSBroker, SQSPublisher, SQSRoute, SQSRouter
from tests.asyncapi.base.v2_6_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v2_6_0.publisher import PublisherTestcase
from tests.asyncapi.base.v2_6_0.router import RouterTestcase


@pytest.mark.sqs()
class TestRouter(RouterTestcase):
    broker_class = SQSBroker
    router_class = SQSRouter
    route_class = SQSRoute
    publisher_class = SQSPublisher

    def test_prefix(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        router = self.router_class(prefix="test_")

        @router.subscriber("test")
        async def handle(msg: Any) -> None: ...

        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json


@pytest.mark.sqs()
class TestRouterArguments(ArgumentsTestcase):
    broker_class = SQSRouter

    def get_spec(self, *broker: Any) -> Specification:
        return super().get_spec(SQSBroker(routers=broker))


@pytest.mark.sqs()
class TestRouterPublisher(PublisherTestcase):
    broker_class = SQSRouter

    def get_spec(self, *broker: Any) -> Specification:
        return super().get_spec(SQSBroker(routers=broker))
