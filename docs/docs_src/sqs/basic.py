from faststream import FastStream, Logger
from faststream.sqs import SQSBroker, SQSMessage, SQSQueue

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber(
    SQSQueue("orders", declare=True),
    # max_workers=4,   # optional: concurrent handler tasks
    # batch=True,      # optional: handle each receive as one list
)
async def on_order(order_id: int, message: SQSMessage, logger: Logger) -> None:
    logger.info("Order %s, delivery %s", order_id, message.receive_count)


@app.after_startup
async def publish_demo() -> None:
    await broker.publish(1, "orders")
