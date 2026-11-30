from faststream import FastStream
from faststream.sqs import SQSBroker, SQSQueue

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber(
    SQSQueue("thumbnails", visibility_timeout=120),
    max_workers=8,
)
async def render(image_id: int) -> None: ...
