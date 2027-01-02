import abc
import asyncio
import typing as tp
from datetime import datetime

from src.messenger.message_data import MessageData
from src.messenger.message_processor import IRemoteProcessor
from src.messenger.protocol_handler import ProtocolHandler

from messenger_rpc.error_pb2 import Error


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
        dev_mode: bool = False,
    ) -> None:
        self._message_io = message_io
        self._protocol_handler = ProtocolHandler(processor, username)

        # TODO: Echo input!
        self._echo_input = echo_input
        self._dev_mode = dev_mode
        if self._dev_mode:
            # TODO: print? Shouldn't we ask MessageIO to show message?
            print("Dev mode is on. /help to show available commands")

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
            if self._dev_mode and await self._parse_dev_commands(text):
                continue

            await self._protocol_handler.send_message(self._now(), text)
            if self._echo_input:
                # TODO: It seems we have to construct messages here...
                # await self._message_io.output(text)
                print(f"TODO: echo messages! {text}")
        self._protocol_handler.done_sending()

    def _now(self) -> datetime:
        return datetime.now().astimezone(None)

    async def _parse_dev_commands(self, text: str) -> bool:
        """:return: True if dev command was executed, False -- if further processing is needed"""
        if text.startswith("/error "):
            await self._protocol_handler.send_error(
                Error.OTHER, text.removeprefix("/error "), Error.NON_FATAL
            )
            return True
        if text.startswith("/fatal "):
            await self._protocol_handler.send_error(
                Error.OTHER, text.removeprefix("/fatal "), Error.FATAL
            )
            return True
        if text.startswith("/init "):
            self._protocol_handler.send_init(text.removeprefix("/init "))
            return True
        if text.startswith("/help"):
            print("No help. Ha-ha")
            return True
        return False
