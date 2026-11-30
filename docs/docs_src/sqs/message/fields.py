from faststream import FastStream, Logger
from faststream.sqs import SQSBroker, SQSMessage

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def on_order(order_id: int, message: SQSMessage, logger: Logger) -> None:
    logger.info(
        "Message %s, delivery %s, headers %s",
        message.message_id,
        message.receive_count,
        message.headers,
    )
