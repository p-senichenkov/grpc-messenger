import typing as tp
from contextlib import asynccontextmanager

import grpc

from src.rpc.chat_rpc import IChatRPC, MessengerFactory

from messenger_rpc.message_pb2 import Message
from messenger_rpc.messenger_pb2_grpc import MessengerStub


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


@asynccontextmanager
async def client_connect(
    hostname: str, port: int, messenger_factory: MessengerFactory
) -> tp.AsyncGenerator[RpcClient]:
    async with grpc.aio.insecure_channel(f"{hostname}:{port}") as channel:
        yield RpcClient(channel, messenger_factory)
