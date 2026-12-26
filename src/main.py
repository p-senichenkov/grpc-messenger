import asyncio
import sys
import typing as tp

from src.message_processor import FakeMessageProcessor
from src.rpc.client import client_connect
from src.rpc.server import server_listen

from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def _make_message_processor() -> FakeMessageProcessor:
    async def _messages() -> tp.AsyncGenerator[Message]:
        for text in ("Hello", "there", "Bye!"):
            yield Message(user_text=UserTextMessage(text=text))

    return FakeMessageProcessor(_messages())


async def _main():
    if len(sys.argv) >= 2:
        server_port = int(sys.argv[1])
        message_processor = _make_message_processor()
        async with client_connect("localhost", server_port, message_processor) as client:
            await client.run()
    else:
        async with server_listen("localhost", 10041, _make_message_processor) as (_, port):
            print(f"Listening on port {port}")
    print("Finished")


def main():
    asyncio.run(_main())
