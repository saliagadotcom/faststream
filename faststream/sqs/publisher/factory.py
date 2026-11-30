from typing import TYPE_CHECKING, Any

from .config import SQSPublisherConfig, SQSPublisherSpecificationConfig
from .specification import SQSPublisherSpecification
from .usecase import SQSPublisher

if TYPE_CHECKING:
    from faststream.sqs.configs import SQSBrokerConfig
    from faststream.sqs.schemas import SQSQueue


def create_publisher(
    *,
    queue: "SQSQueue",
    headers: dict[str, Any] | None,
    message_group_id: str | None,
    delay_seconds: int | None,
    # Publisher args
    broker_config: "SQSBrokerConfig",
    # AsyncAPI args
    schema_: Any | None,
    title_: str | None,
    description_: str | None,
    include_in_schema: bool,
) -> SQSPublisher:
    publisher_config = SQSPublisherConfig(
        queue=queue,
        headers=headers,
        message_group_id=message_group_id,
        delay_seconds=delay_seconds,
        _outer_config=broker_config,
    )

    specification = SQSPublisherSpecification(
        _outer_config=broker_config,
        specification_config=SQSPublisherSpecificationConfig(
            queue=queue,
            schema_=schema_,
            title_=title_,
            description_=description_,
            include_in_schema=include_in_schema,
        ),
    )

    return SQSPublisher(publisher_config, specification)
