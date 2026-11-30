from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def on_order(order: dict[str, int]) -> None: ...


@app.after_startup
async def publish_demo() -> None:
    response = await broker.publish(
        {"id": 1},
        "orders",
        headers={"source": "demo", "attempt": 1},
        delay_seconds=5,
    )
    print(response["MessageId"])
