from faststream import FastStream
from faststream.sqs import RedrivePolicy, SQSBroker, SQSQueue

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)

orders = SQSQueue(
    "orders",
    declare=True,
    visibility_timeout=60,
    redrive_policy=RedrivePolicy(
        dead_letter_queue="orders-dlq",
        max_receive_count=5,
    ),
    tags={"team": "billing"},
)


@broker.subscriber(orders)
async def on_order(order_id: int) -> None: ...


@broker.subscriber("orders-dlq")
async def on_dead_letter(order_id: int) -> None: ...
