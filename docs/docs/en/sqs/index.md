---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
description: >-
  FastStream Amazon SQS support built on aiobotocore: standard and FIFO queues, dead-letter
  queues, batches and visibility timeouts for asynchronous Python services.
search:
  boost: 10
---

# Amazon SQS routing

!!! note ""
    **FastStream** SQS support is implemented on top of [**aiobotocore**](https://aiobotocore.aio-aws.org/){.external-link target="_blank"} — the `asyncio` client for AWS services. The client it creates is one annotation away in your handlers when you need an SQS action FastStream does not wrap (see [Message object](message.md#the-sqs-client){.internal-link}).

## Why SQS

[Amazon SQS](https://aws.amazon.com/sqs/){.external-link target="_blank"} is a managed message queue. There is no broker to run: producers send messages to a **queue**, and consumers **receive** them over HTTPS by long polling. A received message is not removed — it is hidden for its **visibility timeout**, and the consumer deletes it once it is handled. A message that is not deleted reappears and is delivered again.

Choose SQS when your services already run on AWS and you want durable point-to-point queues with dead-letter handling, without operating a broker.

## FastStream `SQSBroker`

Install the extra and import the broker from `#!python faststream.sqs`:

```console
pip install "faststream[sqs]"
```

```python linenums="1" hl_lines="2 4 8-9 19"
{! docs_src/sqs/basic.py !}
```

The constructor only records the configuration. `connect()` or `start()` creates the client, and `stop()` closes it.

### Connection parameters

| Parameter | Role |
| --------- | ---- |
| `region_name` | The AWS region. When omitted, the region the session is configured with. |
| `endpoint_url` | Another SQS endpoint, such as a local emulator. |
| `session` | An `aiobotocore` session, to choose a profile or credentials. When omitted, the default credentials chain applies: environment variables, the shared config files, or the role of the instance or container. |
| `client_config` | An `aiobotocore.config.AioConfig` with client settings such as retries and timeouts. The default raises the connection pool from botocore's 10 to 100, because each subscriber holds one connection for its long poll. |
| `graceful_timeout` | Seconds `stop()` waits for running handlers. |
| `poll_stop_timeout` | Seconds `stop()` waits for each subscriber's open receive before cancelling it (default `1`), never longer than `graceful_timeout`. See [Consuming](consuming.md#shutdown){.internal-link}. |

Routers reuse the same API via `SQSRouter` / `SQSRoute` (see [routers](../getting-started/routers/index.md){.internal-link}).

### Credentials

FastStream takes no credentials of its own. In AWS, give the service a role and construct the broker with a region only. To pick a named profile, or to pass credentials you fetched yourself, build the session and hand it to the broker.

### Local emulators

`endpoint_url` points the broker at anything that speaks the SQS API. FastStream's own test suite runs against a [moto](https://docs.getmoto.org/){.external-link target="_blank"} server. An emulator accepts any credentials, but botocore refuses to sign a request without some:

```python linenums="1" hl_lines="6-7 9-13"
{! docs_src/sqs/emulator.py !}
```

### Health check

`await broker.ping()` calls `ListQueues`. An answer counts as alive even when it denies access, since the endpoint is reachable; a connection failure or a timeout does not.

## Request / response

SQS has no reply channel, so `broker.request()` raises `FeatureNotSupportedException`. Publish with `reply_to` naming a queue your service consumes, and read the reply there (see [Publishing](publishing.md#replies){.internal-link}).

## Testing

`TestSQSBroker` runs the broker in memory: a publish reaches a subscriber of its queue before `publish()` returns, and a queue nobody handles keeps its messages for `get_one()` and iteration. `request()` works under the test broker, so you can assert on what a handler returns.

Messages are encoded as they are for SQS, so a publish fails in a test as it would in production for too many attributes, an empty header, a FIFO queue without a message group, and a delay on a FIFO queue. What only SQS itself checks passes in memory: attribute names, the message size, and whether the queue exists.

## Where to read next

- [Queues](queues.md){.internal-link} — names and URLs, declaring queues, dead-letter queues
- [Consuming](consuming.md){.internal-link} — long polling, concurrency, batches, shutdown
- [Publishing](publishing.md){.internal-link} — headers, delays, batches and replies
- [Message object](message.md){.internal-link} — body, headers, receive count, the SQS client
- [Acknowledgement](ack.md){.internal-link} — `AckPolicy`, visibility timeout and redelivery
- [FIFO queues](fifo.md){.internal-link} — message groups and deduplication
