from importlib.util import find_spec

try:
    from faststream.sqs.annotations import SQSBatchMessage, SQSMessage
    from faststream.sqs.broker.broker import SQSBroker
    from faststream.sqs.broker.router import SQSPublisher, SQSRoute, SQSRouter
    from faststream.sqs.response import SQSPublishCommand, SQSResponse
    from faststream.sqs.schemas import RedrivePolicy, SQSQueue
    from faststream.sqs.testing import TestSQSBroker

except ImportError as e:
    # the package is installed: the failure is its own, not a missing extra
    if find_spec("aiobotocore") is not None:
        raise

    from faststream.exceptions import INSTALL_FASTSTREAM_SQS

    raise ImportError(INSTALL_FASTSTREAM_SQS) from e

__all__ = (
    "RedrivePolicy",
    "SQSBatchMessage",
    "SQSBroker",
    "SQSMessage",
    "SQSPublishCommand",
    "SQSPublisher",
    "SQSQueue",
    "SQSResponse",
    "SQSRoute",
    "SQSRouter",
    "TestSQSBroker",
)
