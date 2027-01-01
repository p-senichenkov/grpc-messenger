import abc
import asyncio
import typing as tp
from datetime import datetime

from src.logger import logger
from src.messenger.message_data import MessageData
from src.messenger.message_processor import IRemoteProcessor
from src.messenger.protocol_handler import ProtocolHandler


class IMessageIO(abc.ABC):
    @abc.abstractmethod
    def input(self) -> tp.AsyncIterator[str]: ...

    @abc.abstractmethod
    def output(self, msg: MessageData) -> None: ...


class Messenger:
    def __init__(
        self,
        message_io: IMessageIO,
        processor: IRemoteProcessor,
        username: str,
        *,
        echo_input: bool = False,
    ) -> None:
        self._message_io = message_io
        self._protocol_handler = ProtocolHandler(processor, username)

        self._echo_input = echo_input

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tg:
            read = tg.create_task(self._read_remote())
            send = tg.create_task(self._send_local())

            await self._protocol_handler.run()

            read.cancel()
            send.cancel()

    async def _read_remote(self) -> None:
        async for message_data in self._protocol_handler.incoming_messages():
            self._message_io.output(message_data)

    async def _send_local(self) -> None:
        async for text in self._message_io.input():
            await self._protocol_handler.send_message(self._now(), text)
            if self._echo_input:
                # TODO: It seems we have to construct messages here...
                # await self._message_io.output(text)
                pass
        logger().info("Messenger finished")
        await self._protocol_handler.send_finish()

    def _now(self) -> datetime:
        return datetime.now().astimezone(None)
