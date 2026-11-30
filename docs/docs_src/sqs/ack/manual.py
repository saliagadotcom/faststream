from faststream import AckPolicy, FastStream
from faststream.sqs import SQSBroker, SQSMessage

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


class RateLimited(Exception):
    pass


async def charge(order_id: int) -> None: ...


@broker.subscriber("payments", ack_policy=AckPolicy.MANUAL)
async def pay(order_id: int, message: SQSMessage) -> None:
    try:
        await charge(order_id)
    except RateLimited:
        await message.nack(delay=30)
    else:
        await message.ack()
