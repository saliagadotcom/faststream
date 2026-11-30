import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING

import anyio

from faststream._internal._compat import ExceptionGroup
from faststream.sqs.exceptions import SQSBatchError
from faststream.sqs.helpers.batch import BATCH_LIMIT, entry_errors
from faststream.sqs.message import SQSRawMessage

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import (
        ChangeMessageVisibilityBatchRequestEntryTypeDef,
        DeleteMessageBatchRequestEntryTypeDef,
    )

    from faststream.sqs.configs import SQSBrokerConfig


class QueueSettler:
    """Deletes and changes the visibility of the messages one subscriber received.

    The messages a handler holds are tracked until SQS confirms they are settled, so
    `extend` keeps them hidden while the handler runs, and also after a settle that
    failed. `extend` skips messages while a settle request for them runs, and a settle
    waits for a heartbeat request already on its way, so a heartbeat never lands after a
    `nack` or a `release` and hides the message again.
    """

    __slots__ = ("_config", "_extending", "_in_flight", "_log", "_settling")

    def __init__(
        self,
        config: "SQSBrokerConfig",
        log: Callable[[str, int], None],
    ) -> None:
        self._config = config
        self._log = log
        self._in_flight: dict[int, SQSRawMessage] = {}
        self._settling: set[int] = set()
        # Set when the heartbeat request in flight returns.
        self._extending: anyio.Event | None = None

    @property
    def in_flight(self) -> list[SQSRawMessage]:
        """The messages handlers hold that no settle request is running for."""
        return [m for key, m in self._in_flight.items() if key not in self._settling]

    def track(self, messages: Sequence[SQSRawMessage]) -> None:
        """Count the messages as held by a handler."""
        for m in messages:
            self._in_flight[id(m)] = m

    def untrack(self, messages: Sequence[SQSRawMessage]) -> None:
        """Stop counting the messages as held; unknown ones are ignored."""
        for m in messages:
            self._in_flight.pop(id(m), None)

    async def ack(self, messages: Sequence[SQSRawMessage]) -> None:
        """Delete the messages.

        Raises:
            SQSBatchError: SQS refused to delete some of them.
        """
        await self._settle(messages, lambda: self._delete(messages))

    async def _delete(self, messages: Sequence[SQSRawMessage]) -> None:
        client = self._config.connection.client
        if len(messages) == 1:
            (m,) = messages
            await client.delete_message(
                QueueUrl=m.queue_url, ReceiptHandle=m.receipt_handle
            )
            return
        for url, chunk in _chunks(messages):
            entries: list[DeleteMessageBatchRequestEntryTypeDef] = [
                {"Id": str(index), "ReceiptHandle": m.receipt_handle}
                for index, m in chunk
            ]
            response = await client.delete_message_batch(QueueUrl=url, Entries=entries)
            if failed := response.get("Failed"):
                succeeded = {
                    int(e["Id"]): e["Id"] for e in response.get("Successful", [])
                }
                operation = "DeleteMessageBatch"
                raise SQSBatchError(operation, entry_errors(failed), succeeded)

    async def nack(self, messages: Sequence[SQSRawMessage], delay: int) -> None:
        """Make the messages visible again after `delay` seconds."""
        await self._settle(
            messages, lambda: self._change_visibility(messages, delay, action="nack")
        )

    async def reject(self, messages: Sequence[SQSRawMessage]) -> None:
        """Leave the messages to reappear after their visibility timeout."""
        self.untrack(messages)

    async def release(self, messages: Sequence[SQSRawMessage]) -> None:
        """Make messages no handler will see visible again at once."""
        try:
            await self._settle(
                messages, lambda: self._change_visibility(messages, 0, action="release")
            )
        except Exception as e:
            # The messages reappear after their visibility timeout anyway.
            self._log(
                f"Could not release {len(messages)} messages: {e!r}", logging.WARNING
            )

    async def extend(self, visibility_timeout: int) -> None:
        """Hide the messages handlers hold for `visibility_timeout` more seconds.

        Raises:
            ExceptionGroup: some requests failed. The others were still sent, so one
                failure does not let the messages of the other requests reappear.
        """
        errors: list[Exception] = []
        for _, chunk in _chunks(self.in_flight):
            # Earlier requests took time: leave out what was settled, or began settling,
            # meanwhile.
            held = [
                m
                for _, m in chunk
                if id(m) in self._in_flight and id(m) not in self._settling
            ]
            if not held:
                continue
            self._extending = extended = anyio.Event()
            try:
                await self._change_visibility(
                    held, visibility_timeout, action="heartbeat"
                )
            except Exception as e:
                errors.append(e)
            finally:
                self._extending = None
                extended.set()
        if errors:
            msg = "Could not extend every in-flight message"
            raise ExceptionGroup(msg, errors)

    async def _settle(
        self, messages: Sequence[SQSRawMessage], request: Callable[[], Awaitable[None]]
    ) -> None:
        """Send `request`, and stop tracking the messages once it succeeds."""
        keys = {id(m) for m in messages}
        self._settling |= keys
        try:
            if self._extending is not None:
                # A heartbeat request may name these messages; it must reach SQS first.
                await self._extending.wait()
            await request()
            self.untrack(messages)
        finally:
            self._settling -= keys

    async def _change_visibility(
        self, messages: Sequence[SQSRawMessage], timeout: int, *, action: str
    ) -> None:
        client = self._config.connection.client
        if len(messages) == 1:
            (m,) = messages
            await client.change_message_visibility(
                QueueUrl=m.queue_url,
                ReceiptHandle=m.receipt_handle,
                VisibilityTimeout=timeout,
            )
            return
        for url, chunk in _chunks(messages):
            entries: list[ChangeMessageVisibilityBatchRequestEntryTypeDef] = [
                {
                    "Id": str(index),
                    "ReceiptHandle": m.receipt_handle,
                    "VisibilityTimeout": timeout,
                }
                for index, m in chunk
            ]
            response = await client.change_message_visibility_batch(
                QueueUrl=url, Entries=entries
            )
            if action == "nack" and (failed := response.get("Failed")):
                succeeded = {
                    int(e["Id"]): e["Id"] for e in response.get("Successful", [])
                }
                operation = "ChangeMessageVisibilityBatch"
                raise SQSBatchError(operation, entry_errors(failed), succeeded)
            for error in entry_errors(response.get("Failed", [])):
                # A message settled meanwhile has an invalid receipt handle; nothing is
                # lost.
                self._log(
                    f"{action} skipped message #{error.index}: "
                    f"{error.code} {error.message}",
                    logging.DEBUG,
                )


def _chunks(
    messages: Sequence[SQSRawMessage],
) -> list[tuple[str, list[tuple[int, SQSRawMessage]]]]:
    """Batch requests per queue, `Id` being the position in `messages`."""
    by_queue: dict[str, list[tuple[int, SQSRawMessage]]] = {}
    for index, m in enumerate(messages):
        by_queue.setdefault(m.queue_url, []).append((index, m))
    return [
        (url, entries[start : start + BATCH_LIMIT])
        for url, entries in by_queue.items()
        for start in range(0, len(entries), BATCH_LIMIT)
    ]
