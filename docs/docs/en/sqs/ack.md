---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Consuming acknowledgements

SQS has two ways to settle a received message: **delete** it, or change its **visibility timeout**. FastStream maps the [`AckPolicy`](../getting-started/acknowledgement.md){.internal-link} verbs onto them:

| Call | What reaches SQS | Effect |
| ---- | ---------------- | ------ |
| `ack()` | `DeleteMessage` | The message is gone. |
| `nack(delay=0)` | `ChangeMessageVisibility` to `delay` seconds | The message is delivered again after `delay` seconds; at once by default. |
| `reject()` | nothing | The message reappears after its visibility timeout. |

Every redelivery raises the receive count of the message, whichever way it came about. Once the count passes the `max_receive_count` of the queue's redrive policy, SQS moves the message to the dead-letter queue.

## Default behaviour (`AckPolicy.REJECT_ON_ERROR`)

- **Success** — the message is deleted.
- **Error** — the message is rejected: FastStream calls SQS not at all, and the message comes back after its visibility timeout.

Together with a redrive policy, a message that keeps failing is retried a few times and then set aside:

```python linenums="1" hl_lines="9-17"
{! docs_src/sqs/ack/dead_letter.py !}
```

!!! warning
    Without a redrive policy, a message that always fails is retried until its retention period ends.

## Always ack (`AckPolicy.ACK`)

The message is deleted after the handler ran, whether it succeeded or failed. Nothing is retried.

## Retry at once (`AckPolicy.NACK_ON_ERROR`)

On error the message is made visible again immediately instead of waiting out its visibility timeout. It still counts as a receive.

## Ack before processing (`AckPolicy.ACK_FIRST`)

The message is deleted before the handler runs. A handler that fails loses it.

## Manual (`AckPolicy.MANUAL`)

Settle the message yourself. `nack(delay=...)` is how you ask SQS for a backoff:

```python linenums="1" hl_lines="15 20 22"
{! docs_src/sqs/ack/manual.py !}
```

A message the handler leaves unsettled reappears after its visibility timeout.

You can also raise `AckMessage`, `NackMessage` or `RejectMessage` from `faststream.exceptions` to settle a message from anywhere in the call stack ([acknowledgement docs](../getting-started/acknowledgement.md){.internal-link}).

## Visibility timeout

A handler has to finish within the visibility timeout of its message; after that SQS delivers the message to another consumer while the first one is still working on it.

When the `SQSQueue` of a subscriber sets `visibility_timeout`, FastStream requests it on every receive and **extends** it while handlers run: twice per timeout, every message a handler still holds is hidden for a full timeout again. A handler may then run longer than the timeout, and a consumer that crashes still frees its messages one timeout later.

Without `visibility_timeout`, the timeout the queue has in SQS applies and nothing extends it.
