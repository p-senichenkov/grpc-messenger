import asyncio
import typing as tp
from contextlib import asynccontextmanager

from grpc import aio

from src.logger import logger
from src.messenger.message_processor import IMessageProcessor
from src.messenger.messenger_holder import MessengerFactory

from messenger_rpc.message_pb2 import Message
from messenger_rpc.messenger_pb2_grpc import MessengerServicer, add_MessengerServicer_to_server


class RpcServer(MessengerServicer):
    def __init__(self, messenger_factory: MessengerFactory) -> None:
        self._messenger_factory = messenger_factory

    @staticmethod
    async def _read_requests(
        requests: tp.AsyncIterator[Message], processor: IMessageProcessor
    ) -> None:
        async for req in requests:
            await processor.on_request(req)
        logger().info("Server requests are over")
        processor.no_more_requests()

    @staticmethod
    async def _write_responses(context: aio.ServicerContext, processor: IMessageProcessor) -> None:
        async for resp in processor.responses:
            await context.write(resp)
        logger().info("Server responses are over")

    async def Chat(self, requests, context) -> None:
        messenger = self._messenger_factory()

        async with asyncio.TaskGroup() as tg:
            read = tg.create_task(RpcServer._read_requests(requests, messenger.processor))
            msgr = tg.create_task(messenger.run())

            await RpcServer._write_responses(context, messenger.processor)

            read.cancel()
            msgr.cancel()

        # TODO: Should it be here?
        # It shouldn't, but I really want to make everything (except for RPC) symmetric
        print("Client disconnected. Waiting for the next client. Ctrl+C to stop")


@asynccontextmanager
async def server_listen(
    hostname: str, port: int | None, messenger_factory: MessengerFactory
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
