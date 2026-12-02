"""billing-worker: may only read the `orders` stream."""
import asyncio
from datetime import timedelta

from apache_iggy import PollingStrategy, PollOptions

from common import STREAM, TOPIC, connect_with_token


async def main() -> None:
    client = connect_with_token()
    await client.connect()
    consumer = await client.consumer_group(
        "billing", STREAM, TOPIC,
        polling_strategy=PollingStrategy.Next(), poll_options=PollOptions(max_wait=timedelta(seconds=1)))

    async def handle(message):
        print("billing", message.offset(), message.payload().decode())

    await consumer.consume_messages(handle, None)


asyncio.run(main())
