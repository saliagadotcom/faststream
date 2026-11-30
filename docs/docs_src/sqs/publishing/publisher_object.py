from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

invoices = broker.publisher("invoices", headers={"source": "orders"})


@broker.subscriber("orders")
async def on_order(order_id: int) -> None:
    await invoices.publish({"order_id": order_id})


@broker.subscriber("invoices")
async def on_invoice(invoice: dict[str, int]) -> None: ...
