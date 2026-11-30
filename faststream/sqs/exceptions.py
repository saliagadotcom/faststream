from collections.abc import Sequence
from dataclasses import dataclass

from faststream.exceptions import FastStreamException


@dataclass(frozen=True, slots=True)
class BatchEntryError:
    """One entry SQS refused.

    Attributes:
        index: the position of the entry in the request.
        code: the SQS error code.
        message: the SQS error message.
        sender_fault: whether the request, not SQS, caused the failure.
    """

    index: int
    code: str
    message: str
    sender_fault: bool


class SQSBatchError(FastStreamException):
    """A batch operation went through for some entries only.

    SQS refused single entries, or a request after the first failed as a whole. A
    failed request is the `__cause__`; each of its entries is in `failed` with the
    code of that error, and the requests after it were not sent. After a timeout SQS
    may still have accepted a request.

    Attributes:
        operation: the SQS action that failed, such as `SendMessageBatch`.
        failed: the entries SQS refused, or whose request failed.
        succeeded: the positions of the entries SQS accepted, mapped to the id it
            returned: the message id of a sent message, or the position otherwise.
        not_attempted: the positions of the entries that were not sent, because an
            earlier request failed.
    """

    def __init__(
        self,
        operation: str,
        failed: Sequence[BatchEntryError],
        succeeded: dict[int, str],
        not_attempted: Sequence[int] = (),
    ) -> None:
        self.operation = operation
        self.failed = tuple(failed)
        self.succeeded = succeeded
        self.not_attempted = tuple(not_attempted)
        super().__init__(operation, self.failed, succeeded, self.not_attempted)

    def __str__(self) -> str:
        total = len(self.failed) + len(self.succeeded) + len(self.not_attempted)
        details = "; ".join(f"#{e.index} {e.code}: {e.message}" for e in self.failed)
        skipped = (
            f"; {len(self.not_attempted)} not attempted" if self.not_attempted else ""
        )
        return (
            f"{self.operation} failed for {len(self.failed)} of {total}: "
            f"{details}{skipped}"
        )
