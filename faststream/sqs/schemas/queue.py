from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from urllib.parse import urlsplit

from typing_extensions import Self

from faststream._internal._compat import json_dumps


@dataclass(frozen=True, kw_only=True, slots=True)
class RedrivePolicy:
    """Where SQS moves a message that was received too often without being deleted.

    Args:
        dead_letter_queue: the dead-letter queue, a name, a URL, or an ARN. A name is
            created together with the source queue when that is declared, keeps
            messages for 14 days, and takes its router prefix.
        max_receive_count: receives before the move; a rejected message counts each
            time it reappears.
    """

    dead_letter_queue: str
    max_receive_count: int

    def to_attribute(self, dead_letter_arn: str) -> str:
        """The `RedrivePolicy` queue attribute."""
        return json_dumps({
            "deadLetterTargetArn": dead_letter_arn,
            "maxReceiveCount": self.max_receive_count,
        }).decode()


@dataclass(frozen=True, slots=True)
class SQSQueue:
    """A queue a subscriber reads or a publisher sends to.

    A router prefix is prepended to a queue name, and to a dead-letter queue given by
    name; a queue URL or ARN is used as given.

    Args:
        name: the queue name or the queue URL. A name ending in `.fifo` is a FIFO
            queue.
        declare: create the queue with these attributes when the subscriber or
            publisher starts, instead of expecting it to exist. A queue that exists
            with other attributes makes SQS refuse the creation.
        visibility_timeout: seconds a received message stays hidden. When set, it is
            also requested on every receive, and the subscriber extends it while a
            handler runs.
        message_retention_period: seconds SQS keeps a message.
        delay_seconds: seconds a new message stays hidden before its first delivery.
        content_based_deduplication: for a FIFO queue, deduplicate by a hash of the
            body.
        redrive_policy: the dead-letter queue and its receive count.
        attributes: other queue attributes, as SQS names them.
        tags: tags for a declared queue.
    """

    name: str
    declare: bool = field(default=False, kw_only=True)
    visibility_timeout: int | None = field(default=None, kw_only=True)
    message_retention_period: int | None = field(default=None, kw_only=True)
    delay_seconds: int | None = field(default=None, kw_only=True)
    content_based_deduplication: bool | None = field(default=None, kw_only=True)
    redrive_policy: RedrivePolicy | None = field(default=None, kw_only=True)
    attributes: Mapping[str, str] = field(default_factory=dict[str, str], kw_only=True)
    tags: Mapping[str, str] = field(default_factory=dict[str, str], kw_only=True)

    def __post_init__(self) -> None:
        if not self.name:
            msg = "An SQS queue needs a name or a URL."
            raise ValueError(msg)
        if self.declare and self.is_url:
            # CreateQueue takes a name; a URL names an account and region of its own
            msg = f"Declare a queue by its name, not its URL: {self.name}"
            raise ValueError(msg)

    @classmethod
    def validate(cls, queue: "str | SQSQueue") -> Self:
        """A declaration for `queue`: as given, or a plain one for a name or URL."""
        if isinstance(queue, cls):
            return queue
        return cls(str(queue))

    @property
    def is_url(self) -> bool:
        return is_queue_url(self.name)

    @property
    def fifo(self) -> bool:
        return queue_name(self.name).endswith(".fifo")

    def add_prefix(self, prefix: str) -> "SQSQueue":
        """Prepend a router prefix to the queue name and a named dead-letter queue."""
        if not prefix or self.is_url:
            return self
        policy = self.redrive_policy
        if policy is not None:
            dead_letters = policy.dead_letter_queue
            if not (is_queue_url(dead_letters) or dead_letters.startswith("arn:")):
                # declared together with this queue, so under the same prefix
                policy = replace(policy, dead_letter_queue=f"{prefix}{dead_letters}")
        return replace(self, name=f"{prefix}{self.name}", redrive_policy=policy)

    def queue_attributes(self, dead_letter_arn: str | None) -> dict[str, str]:
        """The attributes `CreateQueue` sends."""
        attributes = dict(self.attributes)
        if self.fifo:
            attributes["FifoQueue"] = "true"
        if self.visibility_timeout is not None:
            attributes["VisibilityTimeout"] = str(self.visibility_timeout)
        if self.message_retention_period is not None:
            attributes["MessageRetentionPeriod"] = str(self.message_retention_period)
        if self.delay_seconds is not None:
            attributes["DelaySeconds"] = str(self.delay_seconds)
        if self.content_based_deduplication is not None:
            attributes["ContentBasedDeduplication"] = str(
                self.content_based_deduplication
            ).lower()
        if self.redrive_policy is not None and dead_letter_arn is not None:
            attributes["RedrivePolicy"] = self.redrive_policy.to_attribute(
                dead_letter_arn
            )
        return attributes


def is_queue_url(queue: str) -> bool:
    return queue.startswith(("https://", "http://"))


def queue_name(queue: str) -> str:
    """The queue name of a name or a queue URL."""
    if is_queue_url(queue):
        return urlsplit(queue).path.rstrip("/").rsplit("/", 1)[-1]
    return queue
