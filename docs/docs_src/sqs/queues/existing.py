from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def by_name(order_id: int) -> None: ...


@broker.subscriber("https://sqs.us-east-1.amazonaws.com/123456789012/payments")
async def by_url(payment_id: int) -> None: ...
