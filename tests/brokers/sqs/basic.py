import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Any, overload

import anyio
from aiobotocore.session import AioSession
from typing_extensions import override

from faststream.sqs import SQSBroker, SQSQueue, SQSRouter, TestSQSBroker
from tests.brokers.base.basic import BaseTestcaseConfig

from .settings import Settings

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient


def emulator_session() -> AioSession:
    # The emulator takes any credentials, and botocore refuses to sign without some.
    session = AioSession()
    session.set_credentials("test", "test")
    return session


def emulator_broker(**kwargs: Any) -> SQSBroker:
    settings = Settings()
    kwargs.setdefault("session", emulator_session())
    kwargs.setdefault("region_name", settings.region_name)
    kwargs.setdefault("endpoint_url", settings.endpoint_url)
    # A second per stop adds up over the suite; test_lifecycle.py covers the default.
    kwargs.setdefault("poll_stop_timeout", 0)
    return SQSBroker(**kwargs)


async def declare_queues(*queues: str) -> None:
    """Create the queues a test publishes to and nothing in it declares."""
    async with emulator_broker() as broker:
        for queue in queues:
            await broker.declare_queue(queue)


async def wait_until(
    condition: Callable[[], Awaitable[bool]],
    timeout: float = 5,
) -> None:
    with anyio.fail_after(timeout):
        while not await condition():  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.05)


async def counts(sqs: "SQSClient", url: str) -> tuple[int, int]:
    """Visible and in-flight messages."""
    attributes = (
        await sqs.get_queue_attributes(
            QueueUrl=url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
            ],
        )
    )["Attributes"]
    return (
        int(attributes["ApproximateNumberOfMessages"]),
        int(attributes["ApproximateNumberOfMessagesNotVisible"]),
    )


class SQSTestcaseConfig(BaseTestcaseConfig[SQSBroker]):
    def get_broker(
        self,
        apply_types: bool = False,
        **kwargs: Any,
    ) -> SQSBroker:
        return emulator_broker(apply_types=apply_types, **kwargs)

    def get_subscriber_params(
        self,
        queue: str,
        *args: Any,
        **kwargs: Any,
    ) -> tuple[
        tuple[Any, ...],
        dict[str, Any],
    ]:
        # SQS refuses a queue that does not exist, so a test declares what it reads.
        return (SQSQueue(queue, declare=True), *args), kwargs

    def get_router(self, **kwargs: Any) -> SQSRouter:
        return SQSRouter(**kwargs)


class SQSMemoryTestcaseConfig(SQSTestcaseConfig):
    @overload
    def patch_broker(
        self,
        brokers: SQSBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[SQSBroker]: ...

    @overload
    def patch_broker(
        self,
        *brokers: SQSBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[tuple[SQSBroker, ...]]: ...

    @override
    def patch_broker(
        self,
        *brokers: SQSBroker,
        **kwargs: Any,
    ) -> Any:
        return TestSQSBroker(*brokers, **kwargs)
