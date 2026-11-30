from faststream import FastStream
from faststream.sqs import SQSBroker, SQSMessage, SQSQueue

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

events = SQSQueue(
    "account-events.fifo",
    declare=True,
    content_based_deduplication=True,
)


@broker.subscriber(events)
async def on_event(event: str, message: SQSMessage) -> None:
    print(message.message_group_id, message.sequence_number)


@app.after_startup
async def publish_demo() -> None:
    await broker.publish("opened", "account-events.fifo", message_group_id="acc-1")
    await broker.publish("credited", "account-events.fifo", message_group_id="acc-1")
