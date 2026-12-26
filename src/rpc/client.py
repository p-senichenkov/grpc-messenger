import asyncio
import typing as tp
from contextlib import asynccontextmanager
from datetime import timedelta

import grpc

from src.message_processor import IMessageProcessor

from messenger_rpc.messenger_pb2_grpc import MessengerStub


class RpcClient:
    def __init__(
        self,
        channel: grpc.aio.Channel,
        message_processor: IMessageProcessor,
        rpc_timeout: timedelta,
    ) -> None:
        self._stream = MessengerStub(channel).Chat(timeout=rpc_timeout.total_seconds())
        self._message_processor = message_processor

    async def _receive(self) -> None:
        async for req in self._stream:
            await self._message_processor.on_request(req)

    async def _send(self) -> None:
        async for resp in self._message_processor.responses():
            await self._stream.write(resp)
        await self._stream.done_writing()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._receive())
            tg.create_task(self._send())


@asynccontextmanager
async def client_connect(
    hostname: str,
    port: int,
    message_processor: IMessageProcessor,
    rpc_timeout: timedelta = timedelta(seconds=10),
) -> tp.AsyncGenerator[RpcClient]:
    async with grpc.aio.insecure_channel(f"{hostname}:{port}") as channel:
        yield RpcClient(channel, message_processor, rpc_timeout)
