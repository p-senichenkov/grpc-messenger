import asyncio
import typing as tp
from datetime import datetime

from src.messenger.message_processor import IRemoteProcessor
from src.util import aiter_queue

from messenger_rpc.control_message_pb2 import ControlMessage, Error, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


# Unfortunately, when working with network protocols, there *must* be The Great Switch. This is it
class ProtocolHandler:
    def __init__(self, processor: IRemoteProcessor, init_info: InitInfo) -> None:
        self._processor = processor

        self._their_init_info: InitInfo | None = None

        self._outgoing_messages = asyncio.Queue[Message]()
        self._outgoing_messages.put_nowait(Message(init_info=init_info))
        self._no_more_sends = False
        self._done_reading = True

    # TODO: Maybe do not mix everything here? :)
    # TODO: Maybe convert to message data here?
    # TODO: Seems like it's a good place for processor state
    async def incoming_messages(
        self,
    ) -> tp.AsyncIterator[UserTextMessage | Error | GracefulShutdown]:
        async for msg in self._processor.requests:
            match msg_type := msg.WhichOneof("msg"):
                case "init_info":
                    self._their_init_info = msg.init_info
                case "user_text":
                    # Processor state should have been checked this already
                    assert self._their_init_info is not None, msg
                    yield msg.user_text
                case "control":
                    control = msg.control
                    match control_type := control.WhichOneof("control"):
                        case "error":
                            error = control.error
                            yield error
                            if error.severity == Error.FATAL:
                                break
                        case "graceful_shutdown":
                            yield control.graceful_shutdown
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
        if self._no_more_sends:
            self._outgoing_messages.shutdown()

    async def send_message(self, sent_at: datetime, message: str) -> None:
        self._outgoing_messages.put_nowait(
            Message(user_text=UserTextMessage(text=message, sent_at=sent_at))
        )

    async def send_error(
        self, code: Error.Code, msg: str, severity: Error.Severity = Error.NON_FATAL
    ) -> None:
        self._outgoing_messages.put_nowait(
            Message(control=ControlMessage(error=Error(code=code, err_msg=msg, severity=severity)))
        )
        if severity == Error.Severity.FATAL:
            # TODO: Maybe there is a more Pythonic way?
            self._no_more_sends = True
            if self._done_reading:
                self._outgoing_messages.shutdown()

    # TODO: Perhaps we don't need a separate finish message, and can simply close the stream?
    async def send_finish(self, reason: str = "Bye!") -> None:
        self._outgoing_messages.put_nowait(
            Message(control=ControlMessage(graceful_shutdown=GracefulShutdown(reason=reason)))
        )
        # TODO: Maybe there is a more Pythonic way?
        self._no_more_sends = True
        if self._done_reading:
            self._outgoing_messages.shutdown()

    async def run(self) -> None:
        async for msg in aiter_queue(self._outgoing_messages):
            await self._processor.send_response(msg)
        self._processor.no_more_responses()
