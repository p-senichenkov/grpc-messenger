from datetime import datetime

import pytest

from src.messenger.message_io import ErrorData, GracefulShutdownData, TextMessageData

from messenger_rpc.control_message_pb2 import Error, GracefulShutdown
from messenger_rpc.user_text_pb2 import UserTextMessage


# def _time(time_str: str) -> datetime:
#     FORMAT = "%Y-%m-%d %H:%M:%S"
#     return datetime.strptime(f"1970-01-01 {time_str}", FORMAT)
#
#
def _time(h: int, m: int, s: int) -> datetime:
    return datetime(year=1970, month=1, day=1, hour=h, minute=m, second=s).astimezone(None)


@pytest.mark.parametrize(
    "user_text,sender,formatted",
    [
        (
            UserTextMessage(sent_at=_time(15, 43, 4), text="Hello!"),
            "Alice",
            "Alice at 15:43:04: Hello!",
        ),
        (UserTextMessage(sent_at=_time(12, 0, 0), text="bye"), None, "12:00:00: bye"),
        (UserTextMessage(text="foobar"), "Bob", "Bob: foobar"),
        (UserTextMessage(text="aaa"), None, "aaa"),
    ],
)
def test_user_text_data(user_text: UserTextMessage, sender: str | None, formatted: str) -> None:
    data = TextMessageData.from_user_text(user_text, sender)
    assert str(data) == formatted


@pytest.mark.parametrize(
    "error,sender,formatted",
    [
        (
            Error(severity=Error.NON_FATAL, code=Error.INVALID_MESSAGE, err_msg="Unknown type"),
            None,
            "Error: (code: INVALID_MESSAGE, severity: NON_FATAL) Unknown type",
        ),
        (
            Error(severity=Error.FATAL, code=Error.INVALID_STATE, err_msg="Go read manual!"),
            "Alice",
            "Error from Alice: (code: INVALID_STATE, severity: FATAL) Go read manual!",
        ),
    ],
)
def test_error_data(error: Error, sender: str | None, formatted: str) -> None:
    data = ErrorData.from_error(error, sender)
    assert str(data) == formatted


@pytest.mark.parametrize(
    "graceful_shutdown,sender,formatted",
    [
        (
            GracefulShutdown(reason="Kuno doesn't give a f*ck!"),
            "Kuno",
            "Graceful shutdown from Kuno: Kuno doesn't give a f*ck!",
        ),
        (GracefulShutdown(), "Kuna", "Graceful shutdown from Kuna"),
        (GracefulShutdown(reason="Bye-bye"), None, "Graceful shutdown: Bye-bye"),
        (GracefulShutdown(), None, "Graceful shutdown"),
    ],
)
def test_graceful_shutdown_data(
    graceful_shutdown: GracefulShutdown, sender: str | None, formatted: str
) -> None:
    data = GracefulShutdownData.from_graceful_shutdown(graceful_shutdown, sender)
    assert str(data) == formatted
