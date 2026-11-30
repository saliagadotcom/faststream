import asyncio
from collections import defaultdict
from typing import Any

import anyio
from botocore.exceptions import ClientError

QUEUE_URL = "https://sqs.fake/000000000000/"


def client_error(code: str, operation: str, *, sender_fault: bool = False) -> ClientError:
    """The error botocore raises when SQS refuses a whole request."""
    error = {
        "Code": code,
        "Message": f"{code} happened",
        "Type": "Sender" if sender_fault else "Receiver",
    }
    return ClientError({"Error": error}, operation)


def message(n: int, body: str = "x") -> dict[str, Any]:
    """A message as `ReceiveMessage` returns it, with receipt handle `r<n>`."""
    return {
        "MessageId": str(n),
        "ReceiptHandle": f"r{n}",
        "Body": body,
        "Attributes": {"ApproximateReceiveCount": "1"},
    }


class FakeSQS:
    """Records every call, and fails or waits like SQS where a test asks for it.

    Attributes:
        calls: each call's name and arguments, in order.
        messages: what receives hand out, at most `MaxNumberOfMessages` each.
        errors: per call name, what its next calls raise, first first; `None` lets a
            call pass.
        failed_ids: the entry ids `send_message_batch` reports as failed.
        refused_handles: the receipt handles the batch delete and visibility requests
            report as failed.
        hold: when set, a receive that has messages waits for this event before it
            returns.
        hold_survives_cancel: whether a cancelled receive still returns once `hold` is
            set, as a response that is already on its way does. Otherwise a cancelled
            receive loses its messages into `dropped`, as SQS has hidden them by then.
        polling: set once a receive has messages to return.
        hold_visibility: when set, each `change_message_visibility_batch` waits for
            this event after it is recorded and before it returns.
        visibility_held: set once such a request is waiting.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._times: list[float] = []
        self.messages: list[dict[str, Any]] = []
        self.errors: defaultdict[str, list[Exception | None]] = defaultdict(list)
        self.failed_ids: set[str] = set()
        self.refused_handles: set[str] = set()
        self.hold: asyncio.Event | None = None
        self.hold_survives_cancel = True
        self.dropped: list[dict[str, Any]] = []
        self.polling = asyncio.Event()
        self.hold_visibility: asyncio.Event | None = None
        self.visibility_held = asyncio.Event()

    def named(self, name: str) -> list[dict[str, Any]]:
        """The arguments of each call of `name`."""
        return [kwargs for called, kwargs in self.calls if called == name]

    def times(self, name: str) -> list[float]:
        """When each call of `name` was made, on the event loop's clock."""
        return [
            at
            for (called, _), at in zip(self.calls, self._times, strict=True)
            if called == name
        ]

    def _called(self, name: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((name, kwargs))
        self._times.append(asyncio.get_running_loop().time())
        if self.errors[name] and (error := self.errors[name].pop(0)) is not None:
            raise error

    async def get_queue_url(self, **kwargs: Any) -> dict[str, str]:
        return {"QueueUrl": f"{QUEUE_URL}{kwargs['QueueName']}"}

    async def list_queues(self, **kwargs: Any) -> dict[str, Any]:
        self._called("list_queues", kwargs)
        return {}

    async def send_message(self, **kwargs: Any) -> dict[str, Any]:
        self._called("send_message", kwargs)
        return {"MessageId": "m0"}

    async def send_message_batch(self, **kwargs: Any) -> dict[str, Any]:
        self._called("send_message_batch", kwargs)
        entries = kwargs["Entries"]
        return {
            "Successful": [
                {"Id": e["Id"], "MessageId": f"m{e['Id']}"}
                for e in entries
                if e["Id"] not in self.failed_ids
            ],
            "Failed": [
                {
                    "Id": e["Id"],
                    "SenderFault": True,
                    "Code": "InvalidParameterValue",
                    "Message": "bad",
                }
                for e in entries
                if e["Id"] in self.failed_ids
            ],
        }

    async def receive_message(self, **kwargs: Any) -> dict[str, Any]:
        self._called("receive_message", kwargs)
        if not self.messages:
            await asyncio.sleep(kwargs["WaitTimeSeconds"])
            return {"Messages": []}
        self.polling.set()
        count = kwargs["MaxNumberOfMessages"]
        if self.hold is not None:
            if self.hold_survives_cancel:
                with anyio.CancelScope(shield=True):
                    await self.hold.wait()
            else:
                try:
                    await self.hold.wait()
                except BaseException:
                    self.dropped, self.messages = (
                        self.messages[:count],
                        self.messages[count:],
                    )
                    raise
        messages, self.messages = self.messages[:count], self.messages[count:]
        return {"Messages": messages}

    async def change_message_visibility(self, **kwargs: Any) -> None:
        self._called("change_message_visibility", kwargs)

    async def change_message_visibility_batch(self, **kwargs: Any) -> dict[str, Any]:
        self._called("change_message_visibility_batch", kwargs)
        if self.hold_visibility is not None:
            self.visibility_held.set()
            await self.hold_visibility.wait()
        return self._settled(kwargs["Entries"])

    async def delete_message(self, **kwargs: Any) -> None:
        self._called("delete_message", kwargs)

    async def delete_message_batch(self, **kwargs: Any) -> dict[str, Any]:
        self._called("delete_message_batch", kwargs)
        return self._settled(kwargs["Entries"])

    def _settled(self, entries: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "Successful": [
                {"Id": e["Id"]}
                for e in entries
                if e["ReceiptHandle"] not in self.refused_handles
            ],
            "Failed": [
                {
                    "Id": e["Id"],
                    "SenderFault": True,
                    "Code": "ReceiptHandleIsInvalid",
                    "Message": "expired",
                }
                for e in entries
                if e["ReceiptHandle"] in self.refused_handles
            ],
        }
