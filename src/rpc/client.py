import asyncio
import typing as tp
from contextlib import asynccontextmanager
from datetime import timedelta

import grpc

from src.messenger.message_processor import IMessageProcessor
from src.messenger.messenger_holder import MessengerFactory

from messenger_rpc.message_pb2 import Message
from messenger_rpc.messenger_pb2_grpc import MessengerStub


class RpcClient:
    def __init__(
        self,
        channel: grpc.aio.Channel,
        messenger_factory: MessengerFactory,
        rpc_timeout: timedelta,
    ) -> None:
        self._stream = MessengerStub(channel).Chat(timeout=rpc_timeout.total_seconds())
        self._messenger_factory = messenger_factory

    async def _receive(self, processor: IMessageProcessor) -> None:
        async for req in self._stream:
            await processor.on_request(req)
        processor.no_more_requests()

    async def _send(self, processor: IMessageProcessor) -> None:
        async for resp in processor.responses:
            await self._stream.write(resp)
        await self._stream.done_writing()

    async def run(self) -> None:
        messenger = self._messenger_factory()

        async with asyncio.TaskGroup() as tg:
            tg.create_task(messenger.run())
            tg.create_task(self._receive(messenger.processor))
            tg.create_task(self._send(messenger.processor))


# TODO: Either use it or remove
class ClientChatRpc:
    def __init__(self, stream: grpc.aio.StreamStreamCall[Message, Message]) -> None:
        self._stream = stream

    async def read(self) -> tp.AsyncGenerator[Message]:
        async for req in self._stream:
            yield req

    async def write(self, msg: Message) -> None:
        await self._stream.write(msg)

    async def done_writing(self) -> None:
        await self._stream.done_writing()


@asynccontextmanager
async def client_connect(
    hostname: str,
    port: int,
    messenger_factory: MessengerFactory,
    rpc_timeout: timedelta = timedelta(seconds=10),
) -> tp.AsyncGenerator[RpcClient]:
    async with grpc.aio.insecure_channel(f"{hostname}:{port}") as channel:
        yield RpcClient(channel, messenger_factory, rpc_timeout)
