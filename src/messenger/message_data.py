from dataclasses import dataclass
from datetime import UTC, datetime

from google.protobuf.timestamp import Timestamp

from src.logger import logger

from messenger_rpc.control_message_pb2 import Error
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def _timestamp_to_datetime(ts: Timestamp) -> datetime:
    # Despite the name, astimezone(None) *converts* timezone-aware or native datetime to
    # timezone-aware local-time datetime
    return ts.ToDatetime(UTC).astimezone(None)


@dataclass(frozen=True, kw_only=True)
class InitInfoData:
    username: str

    @staticmethod
    def from_init_info(init_info: InitInfo) -> "InitInfoData":
        return InitInfoData(username=init_info.username)

    def __str__(self) -> str:
        return f"Connected to {self.username}"


@dataclass(frozen=True, kw_only=True)
class UserTextData:
    sender: str | None
    sent_at: datetime | None
    text: str

    @staticmethod
    def from_user_text(ut: UserTextMessage, sender: str | None) -> "UserTextData":
        sent_at = _timestamp_to_datetime(ut.sent_at) if ut.HasField("sent_at") else None
        return UserTextData(sender=sender, sent_at=sent_at, text=ut.text)

    @staticmethod
    def _format_datetime(dt: datetime) -> str:
        DATETIME_FORMAT = "%H:%M:%S"
        return dt.strftime(DATETIME_FORMAT)

    def __str__(self) -> str:
        if self.sender and self.sent_at:
            return f"{self.sender} at {UserTextData._format_datetime(self.sent_at)}: {self.text}"
        if self.sender:
            return f"{self.sender}: {self.text}"
        if self.sent_at:
            return f"{UserTextData._format_datetime(self.sent_at)}: {self.text}"
        return self.text


@dataclass(frozen=True, kw_only=True)
class ErrorData:
    severity: Error.Severity
    code: Error.Code
    msg: str
    sender: str | None

    @staticmethod
    def from_error(error: Error, sender: str | None) -> "ErrorData":
        return ErrorData(severity=error.severity, code=error.code, msg=error.err_msg, sender=sender)

    @staticmethod
    def _severity_to_str(severity: Error.Severity) -> str:
        try:
            return Error.Severity.Name(severity)  # type: ignore[attr-defined]
        except (TypeError, ValueError) as e:
            logger().error("Cannot convert error severity to string: %s", e)
            return str(severity)

    @staticmethod
    def _err_code_to_str(code: Error.Code) -> str:
        try:
            return Error.Code.Name(code)  # type: ignore[attr-defined]
        except (TypeError, ValueError) as e:
            logger().error("Cannot convert error code to string: %s", e)
            return str(code)

    def __str__(self) -> str:
        sender_str = f" from {self.sender}" if self.sender else ""
        return (
            f"Error{sender_str}: "
            f"(code: {ErrorData._err_code_to_str(self.code)}, "
            f"severity: {ErrorData._severity_to_str(self.severity)}) {self.msg}"
        )


@dataclass(frozen=True, kw_only=True)
class GracefulShutdownData:
    sender: str | None

    def __str__(self) -> str:
        msg = "Graceful shutdown"
        if self.sender:
            msg += f" from {self.sender}"
        return msg


type MessageData = InitInfoData | UserTextData | ErrorData | GracefulShutdownData


def from_message(message: Message, sender: str | None) -> MessageData:
    match message.WhichOneof("msg"):
        case "init_info":
            return InitInfoData.from_init_info(message.init_info)
        case "user_text":
            return UserTextData.from_user_text(message.user_text, sender)
        case "control":
            control = message.control
            match control.WhichOneof("control"):
                case "error":
                    return ErrorData.from_error(control.error, sender)
                case "graceful_shutdown":
                    assert False, "Graceful shutdown is not supported, sorry"
    assert False, "unreachable"
