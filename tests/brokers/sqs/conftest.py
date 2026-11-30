from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import pytest
import pytest_asyncio

from faststream.sqs.helpers import SQSConnection

from .basic import emulator_session
from .fake_sqs import FakeSQS
from .settings import Settings

if TYPE_CHECKING:
    from types_aiobotocore_sqs import SQSClient


@pytest.fixture(scope="session")
def settings() -> Settings:
    return Settings()


@pytest_asyncio.fixture()
async def sqs(settings: Settings) -> AsyncIterator["SQSClient"]:
    """A client of the emulator, to check what reached SQS past the broker."""
    creator: Any = emulator_session().create_client(
        "sqs",
        region_name=settings.region_name,
        endpoint_url=settings.endpoint_url,
    )
    async with creator as client:
        yield client


@pytest.fixture()
def fake_sqs(monkeypatch: pytest.MonkeyPatch) -> FakeSQS:
    """Brokers connect to a fake client instead of SQS."""
    fake: Any = FakeSQS()

    async def open_fake(cls: type[SQSConnection], /, **kwargs: Any) -> SQSConnection:
        return SQSConnection(fake)

    monkeypatch.setattr(SQSConnection, "open", classmethod(open_fake))
    return fake  # type: ignore[no-any-return]
