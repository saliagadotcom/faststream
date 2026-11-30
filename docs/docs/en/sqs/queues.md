---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Queues

A subscriber or publisher takes its queue as a **name**, a **queue URL**, or an `SQSQueue` declaration.

## Existing queues

By default FastStream expects the queue to exist. A name is resolved to its URL once, with `GetQueueUrl`; a URL is used as given, which also reaches a queue of another account or region:

```python linenums="1" hl_lines="8 12"
{! docs_src/sqs/queues/existing.py !}
```

When a subscriber's queue does not exist, `broker.start()` raises the `QueueDoesNotExist` error of the client. A publisher finds out on its first publish.

## Declaring queues

`SQSQueue(..., declare=True)` creates the queue when its subscriber or publisher starts:

```python linenums="1" hl_lines="7-16"
{! docs_src/sqs/queues/declare.py !}
```

| Option | Role |
| ------ | ---- |
| `name` | The queue name or URL. A name ending in `.fifo` is a [FIFO queue](fifo.md){.internal-link}. |
| `declare` | Create the queue on start. Only a name can be declared, not a URL. |
| `visibility_timeout` | Seconds a received message stays hidden. When set, it is also requested on every receive, and extended while a handler runs (see [Acknowledgement](ack.md#visibility-timeout){.internal-link}). |
| `message_retention_period` | Seconds SQS keeps a message. |
| `delay_seconds` | Seconds a new message stays hidden before its first delivery. |
| `content_based_deduplication` | For a FIFO queue, deduplicate by a hash of the body. |
| `redrive_policy` | The dead-letter queue and the receive count that moves a message there. |
| `attributes` | Any other queue attribute, by the name SQS gives it. |
| `tags` | Tags for the created queue. |

`CreateQueue` succeeds when the queue already exists with the same attributes. When it exists with other attributes, SQS refuses the request and the broker fails to start, so a declaration never changes a queue silently.

You can also create a queue yourself: `await broker.declare_queue(queue)` takes a name or an `SQSQueue` and returns the queue URL.

## Dead-letter queues

`RedrivePolicy` names the queue SQS moves a message to after it was received `max_receive_count` times without being deleted:

- a **name** is created together with the source queue. It keeps messages for 14 days, the SQS maximum, because a dead-lettered message keeps the time it was first sent. A FIFO queue needs a FIFO dead-letter queue, so give it a name ending in `.fifo`.
- a **URL** or an **ARN** is used as given and must exist.

## Router prefix

A router prefix is prepended to queue names, and to a dead-letter queue given by name. URLs and ARNs are left alone:

```python linenums="1" hl_lines="7 10"
{! docs_src/sqs/queues/router.py !}
```

The handler above reads the queue `billing-orders`.
