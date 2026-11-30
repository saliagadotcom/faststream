---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# FIFO queues

A queue whose name ends in `.fifo` is a FIFO queue: messages of one **message group** are delivered in the order they were sent, and duplicates are dropped.

```python linenums="1" hl_lines="7-11 21-22"
{! docs_src/sqs/fifo/basic.py !}
```

## Publishing

- `message_group_id` is **required**. Messages of one group are delivered in order; different groups are independent.
- `message_deduplication_id` identifies a message for five minutes: SQS drops a second message with the same ID. Leave it out when the queue uses `content_based_deduplication`, which takes a hash of the body instead.
- `delay_seconds` cannot be set per message. Set it on the queue.

A publisher object can carry the group for every message it sends:

```python linenums="1" hl_lines="7 12-15"
{! docs_src/sqs/fifo/publisher.py !}
```

A missing group or a per-message delay raises `ValueError` before anything is sent — under `TestSQSBroker` as well, so a test fails where production would.

`publish_batch()` takes one `message_group_id` for all its messages, and no `message_deduplication_id`: a shared one would make SQS keep the first message only.

## Consuming

A FIFO subscriber handles one message at a time, since concurrent handlers would reorder a group; `max_workers` above `1` raises `SetupError`.

The handler reads the group, the deduplication ID and the sequence number from the [message object](message.md){.internal-link}.

While a message of a group is not settled — a handler holds it, or it waits to be redelivered after a `nack()` or `reject()` — SQS holds back the messages behind it in the same group. A message that keeps failing therefore blocks its group until the redrive policy moves it to the dead-letter queue, which for a FIFO queue must be a FIFO queue too (see [Queues](queues.md#dead-letter-queues){.internal-link}).
