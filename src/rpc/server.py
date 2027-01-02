import asyncio
import typing as tp
from contextlib import asynccontextmanager

from grpc import aio

from src.logger import logger
from src.rpc.chat_rpc import IChatRPC, MessengerFactory

from messenger_rpc.message_pb2 import Message
from messenger_rpc.messenger_pb2_grpc import MessengerServicer, add_MessengerServicer_to_server


class ServerChatRpc(IChatRPC):
    def __init__(self, requests: tp.AsyncIterator[Message], context: aio.ServicerContext) -> None:
        self._requests = requests
        self._context = context
        self._finished = asyncio.Event()

    def receive(self) -> tp.AsyncIterator[Message]:
        return self._requests

    async def send(self, msg: Message) -> None:
        await self._context.write(msg)

    async def done_sending(self) -> None:
        self._finished.set()

    async def run(self) -> None:
        await self._finished.wait()


class RpcServer(MessengerServicer):
    def __init__(self, messenger_factory: MessengerFactory) -> None:
        self._messenger_factory = messenger_factory

    async def Chat(self, requests: tp.AsyncIterator[Message], context: aio.ServicerContext) -> None:
        chat_rpc = ServerChatRpc(requests, context)
        messenger = self._messenger_factory(chat_rpc)

        async with asyncio.TaskGroup() as tg:
            msgr = tg.create_task(messenger.run())
            await chat_rpc.run()

            msgr.cancel()

        # TODO: Should it be here?
        # It shouldn't, but I do really want to make everything (except for RPC) symmetric
        print("Client disconnected. Waiting for the next client. Ctrl+C to stop")


class OneShotRpcServer(MessengerServicer):
    def __init__(self, messenger_factory: MessengerFactory) -> None:
        self._rpc_server = RpcServer(messenger_factory)

        self._finished = asyncio.Event()

    async def Chat(self, requests: tp.AsyncIterator[Message], context: aio.ServicerContext) -> None:
        await self._rpc_server.Chat(requests, context)
        logger().info("One-shot server is done")
        self._finished.set()

    async def wait(self) -> None:
        await self._finished.wait()


# TODO: Merge some common code?
@asynccontextmanager
async def server_listen(
    hostname: str,
    port: int | None,
    messenger_factory: MessengerFactory,
) -> tp.AsyncGenerator[tuple[aio.Server, int]]:
    server = aio.server()
    add_MessengerServicer_to_server(RpcServer(messenger_factory), server)
    address = f"{hostname}:{port}" if port else f"{hostname}:0"
    port = server.add_insecure_port(address)
    await server.start()
    try:
        yield server, port
        await server.wait_for_termination()
    finally:
        await server.stop(None)


@asynccontextmanager
async def one_shot_server_listen(
    hostname: str, port: int | None, messenger_factory: MessengerFactory
) -> tp.AsyncGenerator[tuple[aio.Server, int]]:
    server = aio.server()
    service = OneShotRpcServer(messenger_factory)
    add_MessengerServicer_to_server(service, server)
    address = f"{hostname}:{port}" if port else f"{hostname}:0"
    port = server.add_insecure_port(address)
    await server.start()

    try:
        yield server, port
        await service.wait()
    finally:
        await server.stop(5)
