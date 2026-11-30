from faststream import FastStream
from faststream.sqs import SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

subscriber = broker.subscriber("reports")


@app.after_startup
async def read_one() -> None:
    message = await subscriber.get_one(timeout=3.0)
    if message is not None:
        print(await message.decode())
        await message.ack()
