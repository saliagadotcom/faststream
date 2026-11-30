---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Publishing

`broker.publish()` sends one message with `SendMessage` and returns the response of the driver. Its `MessageId` is the ID SQS assigned; for a FIFO queue it also carries the `SequenceNumber`:

```python linenums="1" hl_lines="14-20"
{! docs_src/sqs/publishing/publish.py !}
```

| Option | Role |
| ------ | ---- |
| `queue` | The queue name or URL. |
| `headers` | Message headers, sent as SQS message attributes. |
| `correlation_id` | Correlation ID; generated when omitted. |
| `reply_to` | The queue a consumer sends its reply to. |
| `delay_seconds` | Seconds before the first delivery. Standard queues only. |
| `message_group_id`, `message_deduplication_id` | For [FIFO queues](fifo.md){.internal-link}. |

## Headers

Headers travel as **message attributes**, and keep their type: a `str` is a `String` attribute, an `int` or `float` a `Number`, and `bytes` a `Binary`. Other types raise `TypeError`, and an empty string raises `ValueError`, since SQS refuses an empty attribute value.

SQS allows **10 attributes** per message. FastStream uses up to four of them: `content-type`, `correlation_id`, `reply_to` when set, and a body-encoding marker when the body needs one. A publish that would exceed the limit raises `ValueError` before anything is sent.

The OpenTelemetry middleware adds up to three more: `traceparent`, `tracestate` when the trace carries one, and `baggage` when baggage is set or the publish is a batch.

## Body

An SQS body is text. A body that is valid text is sent as it is, so any other consumer of the queue reads it without knowing FastStream. Bytes that SQS would refuse — binary data, or control characters outside its character set — are sent base64-encoded with the attribute `faststream-body-encoding`, and decoded again on receipt. An empty body, which SQS also refuses, is sent as a placeholder with the same attribute.

## Batches

`broker.publish_batch()` sends several messages with `SendMessageBatch`, ten per request, and returns the result entry of each message, in the order of the messages:

```python linenums="1" hl_lines="3 15-20"
{! docs_src/sqs/publishing/batch.py !}
```

When only some of the messages were sent, it raises `SQSBatchError`:

- `failed` — the entries SQS refused, each with its position, error code and message;
- `succeeded` — the positions of the messages sent, mapped to their message IDs;
- `not_attempted` — the positions of messages that were not sent.

When SQS refuses single entries, the remaining requests are still sent. When a whole request fails, sending stops there, so a FIFO queue never gets later messages without the earlier ones.

When the first request fails as a whole, nothing was sent, and the error botocore raised reaches you unchanged, as it does from `broker.publish()`.

## Publisher object

`broker.publisher()` binds a queue and default options to an object you can call from anywhere:

```python linenums="1" hl_lines="7 12"
{! docs_src/sqs/publishing/publisher_object.py !}
```

As a decorator, it publishes what the handler returns:

```python linenums="1" hl_lines="9 11"
{! docs_src/sqs/publishing/publisher_decorator.py !}
```

To set SQS options on a returned message, return an `SQSResponse` — it takes `headers`, `correlation_id`, `message_group_id`, `message_deduplication_id` and `delay_seconds`.

## Replies

A message published with `reply_to` tells its consumer where to send the result. FastStream publishes what the handler returns to that queue, with the correlation ID of the incoming message:

```python linenums="1" hl_lines="8-10 13-14 19"
{! docs_src/sqs/publishing/reply_to.py !}
```

Pass `no_reply=True` to a subscriber to ignore `reply_to`.
