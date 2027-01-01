import asyncio
import typing as tp
from datetime import datetime

from src.logger import logger
from src.messenger.message_data import (
    ErrorData,
    GracefulShutdownData,
    InitInfoData,
    MessageData,
    UserTextData,
)
from src.messenger.message_processor import IRemoteProcessor

from messenger_rpc.control_message_pb2 import ControlMessage, Error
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
        self._outgoing_messages.put_nowait(Message(init_info=InitInfo(username=username)))
        self._no_more_sends = False
        self._done_reading = True

    # TODO: Maybe do not mix everything here? :)
    # TODO: Seems like it's a good place for processor state
    async def incoming_messages(self) -> tp.AsyncIterator[MessageData]:
        async for msg in self._processor.requests:
            match msg_type := msg.WhichOneof("msg"):
                case "init_info":
                    self._peer_username = msg.init_info.username
                    yield InitInfoData.from_init_info(msg.init_info)
                case "user_text":
                    yield UserTextData.from_user_text(msg.user_text, self._peer_username)
                case "control":
                    control = msg.control
                    match control_type := control.WhichOneof("control"):
                        case "error":
                            yield ErrorData.from_error(control.error, self._peer_username)
                            if control.error.severity == Error.FATAL:
                                break
                        case "graceful_shutdown":
                            raise ValueError("Graceful shutdown is not supported anymore. Sorry")
                            yield GracefulShutdownData(sender=self._peer_username)
                            break
                        case _:
                            await self.send_error(
                                Error.INVALID_MESSAGE,
                                f"Unknown control message type: {control_type}",
                            )
                case _:
                    await self.send_error(
                        Error.INVALID_MESSAGE, f"Unknown message type: {msg_type}"
                    )
        self._done_reading = True
        # TODO: Should synchronize
        self._no_more_sends = True
        self._outgoing_messages.shutdown()

    def _send(self, message: Message) -> None:
        if not self._no_more_sends:
            self._outgoing_messages.put_nowait(message)

    async def send_message(self, sent_at: datetime, message: str) -> None:
        logger().info(f"Sending {message}...")
        self._send(Message(user_text=UserTextMessage(text=message, sent_at=sent_at)))

    async def send_error(
        self, code: Error.Code, msg: str, severity: Error.Severity = Error.NON_FATAL
    ) -> None:
        self._send(
            Message(control=ControlMessage(error=Error(code=code, err_msg=msg, severity=severity)))
        )
        if severity == Error.Severity.FATAL:
            self._finish()

    # TODO: Perhaps we don't need a separate finish message, and can simply close the stream?
    async def send_finish(self) -> None:
        # self._send(Message(control=ControlMessage(graceful_shutdown=GracefulShutdown())))
        self._finish()

    def _finish(self) -> None:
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
        self._processor.no_more_responses()
