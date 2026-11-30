from faststream import FastStream, Logger
from faststream.sqs import SQSBroker
from faststream.sqs.annotations import Client

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def on_order(order_id: int, client: Client, logger: Logger) -> None:
    queues = await client.list_queues(QueueNamePrefix="orders")
    logger.info("Queues: %s", queues.get("QueueUrls", []))
