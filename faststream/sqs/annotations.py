from typing import TYPE_CHECKING, Annotated

from faststream._internal.context import Context
from faststream.annotations import ContextRepo, Logger
from faststream.params import NoCast
from faststream.sqs.broker.broker import SQSBroker as SB  # ruff: ignore[camelcase-imported-as-constant]
from faststream.sqs.message import (
    SQSBatchMessage as SBM,  # ruff: ignore[camelcase-imported-as-constant]
    SQSMessage as SM,  # ruff: ignore[camelcase-imported-as-constant]
)

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient
else:
    # The stubs describe the client; at runtime aiobotocore builds its class.
    from aiobotocore.client import AioBaseClient as SQSClient

__all__ = (
    "Client",
    "ContextRepo",
    "Logger",
    "NoCast",
    "SQSBatchMessage",
    "SQSBroker",
    "SQSMessage",
)

Client = Annotated[SQSClient, Context("broker._connection.client")]
SQSMessage = Annotated[SM, Context("message")]
SQSBatchMessage = Annotated[SBM, Context("message")]
SQSBroker = Annotated[SB, Context("broker")]
