import asyncio
import typing as tp
from contextlib import asynccontextmanager

import grpc

from src.logger import logger
from src.messenger.message_processor import IMessageProcessor
from src.messenger.messenger_holder import MessengerFactory as OldMessengerFactory
from src.rpc.chat_rpc import IChatRPC, MessengerFactory

from messenger_rpc.message_pb2 import Message
from messenger_rpc.messenger_pb2_grpc import MessengerStub


class ProcessorBasedClient:
    def __init__(self, channel: grpc.aio.Channel, messenger_factory: OldMessengerFactory) -> None:
        self._stream = MessengerStub(channel).Chat()
        self._messenger_factory = messenger_factory

    async def _receive(self, processor: IMessageProcessor) -> None:
        async for req in self._stream:
            await processor.on_request(req)
        processor.no_more_requests()

    async def _send(self, processor: IMessageProcessor) -> None:
        async for resp in processor.responses:
            await self._stream.write(resp)
        logger().info("Client done writing")
        await self._stream.done_writing()

    async def run(self) -> None:
        messenger = self._messenger_factory()

        async with asyncio.TaskGroup() as tg:
            tg.create_task(messenger.run())
            tg.create_task(self._receive(messenger.processor))
            tg.create_task(self._send(messenger.processor))


class ClientChatRpc(IChatRPC):
    def __init__(self, stream: grpc.aio.StreamStreamCall[Message, Message]) -> None:
        self._stream = stream

    async def receive(self) -> tp.AsyncGenerator[Message]:
        async for req in self._stream:
            yield req

    async def send(self, msg: Message) -> None:
        await self._stream.write(msg)

    async def done_sending(self) -> None:
        await self._stream.done_writing()


class RpcClient:
    def __init__(self, channel: grpc.aio.Channel, messenger_factory: MessengerFactory) -> None:
        self._stream = MessengerStub(channel).Chat()
        self._messenger_factory = messenger_factory

    async def run(self) -> None:
        chat_rpc = ClientChatRpc(self._stream)
        messenger = self._messenger_factory(chat_rpc)

        await messenger.run()


# TODO: Remove and rename new to client_connect
@asynccontextmanager
async def client_connect(
    hostname: str, port: int, messenger_factory: OldMessengerFactory
) -> tp.AsyncGenerator[ProcessorBasedClient]:
    async with grpc.aio.insecure_channel(f"{hostname}:{port}") as channel:
        yield ProcessorBasedClient(channel, messenger_factory)


@asynccontextmanager
async def new_client_connect(
    hostname: str, port: int, messenger_factory: MessengerFactory
) -> tp.AsyncGenerator[RpcClient]:
    async with grpc.aio.insecure_channel(f"{hostname}:{port}") as channel:
        yield RpcClient(channel, messenger_factory)
