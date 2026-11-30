from faststream import FastStream
from faststream.sqs import RedrivePolicy, SQSBroker, SQSQueue

broker = SQSBroker(region_name="us-east-1")
app = FastStream(broker)


@broker.subscriber(
    SQSQueue(
        "payments",
        declare=True,
        visibility_timeout=30,
        redrive_policy=RedrivePolicy(
            dead_letter_queue="payments-dlq",
            max_receive_count=3,
        ),
    ),
)
async def pay(order_id: int) -> None:
    if order_id < 0:
        msg = "Unknown order"
        raise ValueError(msg)
