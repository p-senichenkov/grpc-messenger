import asyncio
import typing as tp
from contextlib import asynccontextmanager

from grpc import aio

from src.message_processor import IMessageProcessor

from messenger_rpc.messenger_pb2_grpc import MessengerServicer, add_MessengerServicer_to_server


class QueueServer(MessengerServicer):
    def __init__(self, processor_factory: tp.Callable[[], IMessageProcessor]) -> None:
        self._message_processor_factory = processor_factory

    async def Chat(self, requests, context) -> None:
        processor = self._message_processor_factory()

        async def _read_requests():
            while (req := await context.read()) is not aio.EOF:
                await processor.on_request(req)

        async def _send_responses():
            async for resp in processor.responses():
                await context.write(resp)

        async with asyncio.TaskGroup() as tg:
            tg.create_task(_read_requests())
            tg.create_task(_send_responses())


@asynccontextmanager
async def server_listen(
    hostname: str, port: int | None, processor_factory: tp.Callable[[], IMessageProcessor]
) -> tp.AsyncGenerator[tuple[aio.Server, int]]:
    server = aio.server()
    add_MessengerServicer_to_server(QueueServer(processor_factory), server)
    address = f"{hostname}:{port}" if port else hostname
    port = server.add_insecure_port(address)
    await server.start()
    try:
        yield server, port
        # TODO: Server won't shutdown automatically now (should it?)
        await server.wait_for_termination()
    finally:
        await server.stop(0)
