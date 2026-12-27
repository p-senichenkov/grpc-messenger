import asyncio
import sys

from src.messenger.message_processor import IMessageProcessor, IRemoteProcessor, MessageProcessor
from src.messenger.messenger_holder import IMessengerHolder
from src.rpc.client import client_connect
from src.rpc.server import server_listen

from messenger_rpc.control_message_pb2 import ControlMessage, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


class FakeMessenger:
    def __init__(self, processor: IRemoteProcessor, messages: list[str]) -> None:
        self._processor = processor
        self._messages = messages

    async def _send(self) -> None:
        await self._processor.send_response(Message(init_info=InitInfo(username="Fake")))
        for message in self._messages:
            print(f"Sending {message}")
            await self._processor.send_response(Message(user_text=UserTextMessage(text=message)))
        await self._processor.send_response(
            Message(control=ControlMessage(graceful_shutdown=GracefulShutdown(reason="Bye!")))
        )
        self._processor.no_more_responses()

    async def _receive(self) -> None:
        async for req in self._processor.requests:
            print(req)

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._send())
            tg.create_task(self._receive())
        self._processor.no_more_responses()
        print("Fake messenger finished")


class FakeMessengerHolder(IMessengerHolder):
    def __init__(self, messages: list[str]) -> None:
        self._processor = MessageProcessor()
        self._messenger = FakeMessenger(self._processor, messages)

    @property
    def processor(self) -> IMessageProcessor:
        return self._processor

    async def run(self) -> None:
        await self._messenger.run()


async def _main():
    try:
        if len(sys.argv) >= 2:
            server_port = int(sys.argv[1])
            async with client_connect(
                "localhost", server_port, lambda: FakeMessengerHolder(["Hello", "world!"])
            ) as client:
                await client.run()
        else:
            async with server_listen(
                "localhost", 10041, lambda: FakeMessengerHolder(["Hi", "there"])
            ) as (_, port):
                print(f"Listening on port {port}")
        print("Finished")
    except KeyboardInterrupt:
        print("Interrupted")


def main():
    asyncio.run(_main())
