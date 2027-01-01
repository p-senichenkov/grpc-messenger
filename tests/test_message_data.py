from datetime import datetime

import pytest

from src.messenger.message_data import ErrorData, InitInfoData, UserTextData

from messenger_rpc.control_message_pb2 import Error
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.user_text_pb2 import UserTextMessage


@pytest.mark.parametrize("init_info,formatted", [(InitInfo(username="Peer"), "Connected to Peer")])
def test_init_info_data(init_info: InitInfo, formatted: str) -> None:
    data = InitInfoData.from_init_info(init_info)
    assert str(data) == formatted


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
    data = UserTextData.from_user_text(user_text, sender)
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
