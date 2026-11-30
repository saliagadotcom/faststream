from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
@broker.publisher("invoices")
async def on_order(order_id: int) -> dict[str, int]:
    return {"order_id": order_id}


@broker.subscriber("invoices")
async def on_invoice(invoice: dict[str, int]) -> None: ...
