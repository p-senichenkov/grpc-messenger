import abc
import asyncio
import typing as tp
from dataclasses import dataclass
from datetime import UTC, datetime

import grpc
from google.protobuf.timestamp import Timestamp

from src.logger import logger
from src.messenger.message_processor import IRemoteProcessor
from src.util import aiter_queue

from messenger_rpc.control_message_pb2 import ControlMessage, Error, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


@dataclass
class TextMessage:
    sender: str
    sent_at: datetime | None
    text: str


def _timestamp_to_datetime(ts: Timestamp):
    # Despite the name, astimezone(None) *converts* timezone-aware or native datetime to
    # timezone-aware local-time datetime
    return ts.ToDatetime(UTC).astimezone(None)


# Messenger-facing side of protocol
class IProtocolHandler(abc.ABC):
    @abc.abstractmethod
    def incoming_messages(self) -> tp.AsyncGenerator[TextMessage]: ...

    @abc.abstractmethod
    async def send_message(self, message: str) -> None: ...

    @abc.abstractmethod
    async def send_error(self, code: Error.Code, msg: str) -> None: ...

    @abc.abstractmethod
    async def send_fatal(self, code: grpc.Status, msg: str) -> None: ...

    # NOTE: Nothing can be sent after finish
    @abc.abstractmethod
    async def send_finish(self, reason: str = "Bye!") -> None: ...

    @abc.abstractmethod
    async def run(self) -> None: ...


class ProtocolHandler(IProtocolHandler):
    def __init__(self, processor: IRemoteProcessor, init_info: InitInfo) -> None:
        self._processor = processor

        self._their_init_info: InitInfo | None = None

        self._outgoing_messages = asyncio.Queue[Message]()
        self._outgoing_messages.put_nowait(Message(init_info=init_info))
        self._no_more_sends = False
        self._done_reading = True

    async def incoming_messages(self) -> tp.AsyncGenerator[TextMessage]:
        async for msg in self._processor.requests:
            match msg_type := msg.WhichOneof("msg"):
                case "init_info":
                    self._their_init_info = msg.init_info
                case "user_text":
                    # Processor state should have been check this already
                    assert self._their_init_info is not None, msg
                    user_text = msg.user_text
                    yield TextMessage(
                        sender=self._their_init_info.username,
                        sent_at=_timestamp_to_datetime(user_text.sent_at),
                        text=user_text.text,
                    )
                case "control":
                    control = msg.control
                    match control_type := control.WhichOneof("control"):
                        case "error":
                            error = control.error
                            logger().error(f"Error from peer: ({error.code}) {error.err_msg}")
                        case "graceful_shutdown":
                            logger().info(
                                "Peer requested graceful shutdown. "
                                f"Reason: {control.graceful_shutdown.reason}"
                            )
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

    async def send_message(self, message: str) -> None:
        now = Timestamp()
        now.GetCurrentTime()
        self._outgoing_messages.put_nowait(
            Message(user_text=UserTextMessage(text=message, sent_at=now))
        )

    async def send_error(self, code: Error.Code, msg: str) -> None:
        self._outgoing_messages.put_nowait(
            Message(control=ControlMessage(error=Error(code=code, err_msg=msg)))
        )

    async def send_fatal(self, code: grpc.Status, msg: str) -> None:
        # Effectively it's the same =)
        # TODO:
        raise NotImplementedError()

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
