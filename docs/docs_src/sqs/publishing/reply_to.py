from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("prices")
async def get_price(product_id: int) -> float:
    return 9.99


@broker.subscriber("price-replies")
async def on_price(price: float) -> None: ...


@app.after_startup
async def publish_demo() -> None:
    await broker.publish(1, "prices", reply_to="price-replies")
