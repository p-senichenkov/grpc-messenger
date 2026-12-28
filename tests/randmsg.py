from random import randint

from google.protobuf.timestamp import from_current_time

from messenger_rpc.control_message_pb2 import ControlMessage, Error, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def randstr(length: int | None = None) -> str:
    if length is None:
        length = randint(1, 10)
    return "".join(chr(randint(ord("A"), ord("z"))) for _ in range(length))


def init_info() -> Message:
    return Message(init_info=InitInfo(username=randstr()))


def user_text() -> Message:
    now = from_current_time()
    return Message(user_text=UserTextMessage(sent_at=now, text=randstr()))


def nonfatal_error() -> Message:
    return Message(
        control=ControlMessage(
            error=Error(code=Error.Code.OTHER, err_msg=randstr(), severity=Error.Severity.NON_FATAL)
        )
    )


def fatal_error() -> Message:
    return Message(
        control=ControlMessage(
            error=Error(code=Error.Code.OTHER, err_msg=randstr(), severity=Error.Severity.FATAL)
        )
    )


def graceful_shutdown() -> Message:
    return Message(control=ControlMessage(graceful_shutdown=GracefulShutdown(reason=randstr())))
