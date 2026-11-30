from faststream import FastStream
from faststream.sqs import SQSBatchMessage, SQSBroker

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber("clicks", batch=True, max_messages=10)
async def store(clicks: list[dict[str, str]], message: SQSBatchMessage) -> None:
    print(len(clicks), len(message.raw_message))
