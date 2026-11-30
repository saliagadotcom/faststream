from typing import TYPE_CHECKING

from faststream.sqs.exceptions import BatchEntryError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from types_aiobotocore_sqs.type_defs import BatchResultErrorEntryTypeDef

# Entries SQS takes in one batch request.
BATCH_LIMIT = 10


def entry_errors(
    failed: "Sequence[BatchResultErrorEntryTypeDef]",
) -> list[BatchEntryError]:
    """The `Failed` entries of a batch response, whose `Id` is the entry's position."""
    return [
        BatchEntryError(
            index=int(entry["Id"]),
            code=entry["Code"],
            message=entry.get("Message", ""),
            sender_fault=entry["SenderFault"],
        )
        for entry in failed
    ]
