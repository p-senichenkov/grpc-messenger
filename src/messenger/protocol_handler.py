import asyncio
import typing as tp
from datetime import datetime

from src.logger import logger
from src.messenger.message_data import MessageData, from_message
from src.messenger.message_processor import IRemoteProcessor

from messenger_rpc.error_pb2 import Error
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


# Unfortunately, when working with network protocols, there *must* be The Great Switch and
# The Great State Machine. This class holds both
class ProtocolHandler:
    def __init__(self, processor: IRemoteProcessor, username: str) -> None:
        self._processor = processor

        self._peer_username: str | None = None

        self._outgoing_messages = asyncio.Queue[Message]()
        self._no_more_sends = False
        self._done_reading = True

        self.send_init(username)

    # TODO: Maybe do not mix everything here? :)
    # TODO: Seems like it's a good place for processor state
    async def incoming_messages(self) -> tp.AsyncIterator[MessageData]:
        async for msg in self._processor.requests:
            try:
                yield from_message(msg, self._peer_username)
            except ValueError as e:
                await self.send_error(Error.INVALID_MESSAGE, str(e))

            # TODO: Move this into state? Or separate function?
            # if msg.WhichOneof("msg") == "error" and msg.error.severity == Error.FATAL:
            #     break
            # TODO: Maybe it's messenger's business?
            if msg.WhichOneof("msg") == "init_info":
                self._peer_username = msg.init_info.username
        self._done_reading = True
        # TODO: Should synchronize
        self._no_more_sends = True
        self._outgoing_messages.shutdown()

    async def send_message(self, sent_at: datetime, message: str) -> None:
        logger().info(f"Sending {message}...")
        self._send(Message(user_text=UserTextMessage(text=message, sent_at=sent_at)))

    async def send_error(
        self, code: Error.Code, msg: str, severity: Error.Severity = Error.NON_FATAL
    ) -> None:
        self._send(Message(error=Error(code=code, err_msg=msg, severity=severity)))
        if severity == Error.Severity.FATAL:
            self.done_sending()

    def send_init(self, username: str) -> None:
        self._send(Message(init_info=InitInfo(username=username)))

    def done_sending(self) -> None:
        # TODO: Maybe there is a more Pythonic way?
        self._no_more_sends = True
        if self._done_reading:
            self._outgoing_messages.shutdown()

    async def run(self) -> None:
        while True:
            try:
                await self._processor.send_response(await self._outgoing_messages.get())
            except asyncio.QueueShutDown:
                break
        await self._processor.no_more_responses()

    def _send(self, message: Message) -> None:
        if not self._no_more_sends:
            self._outgoing_messages.put_nowait(message)
