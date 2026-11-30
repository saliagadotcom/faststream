---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Consuming

Each subscriber long-polls its queue with `ReceiveMessage` and hands what it receives to your handler.

| Option | Role |
| ------ | ---- |
| `wait_time_seconds` | Seconds one receive waits for a message, `1` to `20` (default `20`). |
| `max_messages` | Messages one receive asks for, `1` to `10` (default `10`). |
| `max_workers` | Messages handled at once (default `1`). |
| `batch` | Hand the messages of each receive to the handler as one list. |

Values outside these limits raise `SetupError` when the subscriber is declared.

## Concurrency

With `max_workers`, a subscriber runs up to that many handlers at once:

```python linenums="1" hl_lines="9-10"
{! docs_src/sqs/consuming/concurrent.py !}
```

A receive never asks for more messages than there are free workers. A message is therefore not received until a handler can take it: it stays in the queue for other consumers instead of waiting in memory while its visibility timeout runs out. With the default single worker, the subscriber receives one message at a time.

A [FIFO](fifo.md){.internal-link} or batch subscriber handles one message or batch at a time; `max_workers` above `1` raises `SetupError` for them.

## Batches

With `batch=True`, the handler takes the messages of each receive together — up to `max_messages`, and as few as one:

```python linenums="1" hl_lines="8-9"
{! docs_src/sqs/consuming/batch.py !}
```

The body is a list, and `SQSBatchMessage` carries the received messages in `raw_message` and their headers in `batch_headers`. Settling the batch settles every message in it.

## Reading without a handler

A subscriber without a handler can be read directly, with `get_one()` or by iterating it:

```python linenums="1" hl_lines="7 12-15"
{! docs_src/sqs/consuming/dynamic.py !}
```

No acknowledgement policy applies here: `ack()` the message yourself, or it reappears after its visibility timeout.

## Receive errors

When a receive fails — a network error, throttling, expired credentials — the subscriber logs the error and polls again after a second, doubling the wait up to 30 seconds while the failures last.

## Shutdown

On `broker.stop()`, a subscriber stops receiving and waits up to `graceful_timeout` for its running handlers.

An open long poll is given `poll_stop_timeout` seconds (default `1`) to return before it is cancelled. Cancelling drops a response that is already on its way, and SQS has hidden its messages by then: they would stay hidden for their visibility timeout with no handler seeing them. Messages that arrive during shutdown are made visible again at once, so another consumer can take them.
