import asyncio
import sys

from src.logger import logger, setup_logger
from src.messenger.message_processor import IMessageProcessor, IRemoteProcessor, MessageProcessor
from src.messenger.messenger_holder import IMessengerHolder
from src.messenger.protocol_handler import ProtocolHandler
from src.rpc.client import client_connect
from src.rpc.server import server_listen

from messenger_rpc.init_pb2 import InitInfo


class FakeMessenger:
    def __init__(self, processor: IRemoteProcessor, messages: list[str]) -> None:
        INIT_INFO = InitInfo(username="Kuno")

        self._protocol_handler = ProtocolHandler(processor, INIT_INFO)
        self._messages = messages

    async def _send(self) -> None:
        for message in self._messages:
            print(f"Sending {message}")
            await self._protocol_handler.send_message(message)
        await self._protocol_handler.send_finish("Kuno doesn't give a fuck!")

    async def _receive(self) -> None:
        async for msg in self._protocol_handler.incoming_messages():
            print(msg)

    async def run(self) -> None:
        logger().info("Starting fake messenger...")
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._protocol_handler.run())
            tg.create_task(self._send())
            tg.create_task(self._receive())
        logger().info("Fake messenger finished")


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
    setup_logger()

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
