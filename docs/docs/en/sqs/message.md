---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Message object

Annotate a handler argument with `SQSMessage` to reach the received message:

```python linenums="1" hl_lines="2 9 12-14"
{! docs_src/sqs/message/fields.py !}
```

| Field | Meaning |
| ----- | ------- |
| `body` | The body as bytes, decoded when it was sent encoded (see [Publishing](publishing.md#body){.internal-link}). |
| `headers` | The message attributes, with their types. |
| `message_id` | The ID SQS gave the message when it was sent. |
| `correlation_id`, `reply_to`, `content_type` | FastStream metadata, read from the attributes of the same name. |
| `receive_count` | How often SQS has delivered the message, this delivery included. |
| `message_group_id`, `message_deduplication_id`, `sequence_number` | Set for [FIFO queue](fifo.md){.internal-link} messages, `None` otherwise. |
| `raw_message` | The received message: `message` is what `ReceiveMessage` returned, next to its `queue_url`, `receipt_handle` and `system_attributes`. |

A [batch subscriber](consuming.md#batches){.internal-link} takes an `SQSBatchMessage` instead, whose `raw_message` is the list of received messages.

Messages sent by other producers work the same way. The body is decoded by its `content-type` attribute when it has one; without one it is parsed as JSON, and left as bytes when that fails.

## The SQS client

The `Client` annotation injects the client the broker is connected with, for SQS actions FastStream does not wrap:

```python linenums="1" hl_lines="3 10-11"
{! docs_src/sqs/message/client.py !}
```
