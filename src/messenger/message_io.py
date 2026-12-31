import abc
from dataclasses import dataclass
from datetime import UTC, datetime

from google.protobuf.timestamp import Timestamp

from src.logger import logger

from messenger_rpc.control_message_pb2 import Error, GracefulShutdown
from messenger_rpc.user_text_pb2 import UserTextMessage


def _timestamp_to_datetime(ts: Timestamp) -> datetime:
    # Despite the name, astimezone(None) *converts* timezone-aware or native datetime to
    # timezone-aware local-time datetime
    return ts.ToDatetime(UTC).astimezone(None)


@dataclass(frozen=True, kw_only=True)
class TextMessageData:
    sender: str | None
    sent_at: datetime | None
    text: str

    @staticmethod
    def from_user_text(ut: UserTextMessage, sender: str | None) -> "TextMessageData":
        sent_at = _timestamp_to_datetime(ut.sent_at) if ut.HasField("sent_at") else None
        return TextMessageData(sender=sender, sent_at=sent_at, text=ut.text)

    @staticmethod
    def _format_datetime(dt: datetime) -> str:
        DATETIME_FORMAT = "%H:%M:%S"
        return dt.strftime(DATETIME_FORMAT)

    def __str__(self) -> str:
        if self.sender and self.sent_at:
            return f"{self.sender} at {TextMessageData._format_datetime(self.sent_at)}: {self.text}"
        if self.sender:
            return f"{self.sender}: {self.text}"
        if self.sent_at:
            return f"{TextMessageData._format_datetime(self.sent_at)}: {self.text}"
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
    reason: str
    sender: str | None

    @staticmethod
    def from_graceful_shutdown(
        graceful_shutdown: GracefulShutdown, sender: str | None
    ) -> "GracefulShutdownData":
        return GracefulShutdownData(reason=graceful_shutdown.reason, sender=sender)

    def __str__(self) -> str:
        msg = "Graceful shutdown"

        if self.sender:
            msg += f" from {self.sender}"

        if self.reason:
            msg += f": {self.reason}"

        return msg


type MessageData = TextMessageData | ErrorData | GracefulShutdownData


class IMessageIO(abc.ABC):
    @abc.abstractmethod
    async def input(self) -> MessageData: ...

    # TODO: async? For an async console?)
    @abc.abstractmethod
    async def output(self, msg: MessageData) -> None: ...
