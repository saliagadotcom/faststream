from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

audit = broker.publisher("audit.fifo", message_group_id="orders")


@broker.subscriber("orders")
async def on_order(order_id: int) -> None:
    await audit.publish(
        f"order {order_id} received",
        message_deduplication_id=f"received-{order_id}",
    )


@broker.subscriber("audit.fifo")
async def on_audit(record: str) -> None: ...
