from faststream import FastStream, Logger
from faststream.sqs import SQSBroker
from faststream.sqs.exceptions import SQSBatchError

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def on_order(order_id: int) -> None: ...


async def publish_orders(order_ids: list[int], logger: Logger) -> list[str]:
    try:
        results = await broker.publish_batch(*order_ids, queue="orders")
    except SQSBatchError as e:
        for entry in e.failed:
            logger.error("Order %s: %s", order_ids[entry.index], entry.code)
        raise
    return [result["MessageId"] for result in results]
