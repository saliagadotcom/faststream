from faststream import FastStream
from faststream.sqs import SQSBroker, SQSQueue, SQSRouter

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

router = SQSRouter(prefix="billing-")


@router.subscriber(SQSQueue("orders", declare=True))
async def on_order(order_id: int) -> None: ...


broker.include_router(router)
