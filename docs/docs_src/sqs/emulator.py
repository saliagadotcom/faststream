from aiobotocore.session import get_session

from faststream import FastStream
from faststream.sqs import SQSBroker

session = get_session()
session.set_credentials("test", "test")

broker = SQSBroker(
    session=session,
    region_name="us-east-1",
    endpoint_url="http://localhost:4566",
)
app = FastStream(broker)
