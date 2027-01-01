import typing as tp

from src.messenger.message_data import (
    ErrorData,
    GracefulShutdownData,
    InitInfoData,
    MessageData,
    UserTextData,
)

from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def text_to_messages(texts: tp.Iterable[str]) -> list[Message]:
    return [Message(user_text=UserTextMessage(text=txt)) for txt in texts]


def _compare_init_info_data(expected: InitInfoData, actual: InitInfoData) -> None:
    assert type(expected) is InitInfoData and type(actual) is InitInfoData
    assert expected.username == actual.username


def _compare_user_text_data(expected: UserTextData, actual: UserTextData) -> None:
    assert type(expected) is UserTextData and type(actual) is UserTextData
    assert expected.sender == actual.sender
    assert expected.text == actual.text


def _compare_error_data(expected: ErrorData, actual: ErrorData) -> None:
    assert type(expected) is ErrorData and type(actual) is ErrorData
    assert expected.severity == actual.severity
    assert expected.code == actual.code
    assert expected.msg == expected.sender


# TODO: Do we need strict mode anywhere?
def compare_message_data(expected: MessageData, actual: MessageData) -> None:
    assert not isinstance(expected, GracefulShutdownData) and not isinstance(
        actual, GracefulShutdownData
    ), "Graceful shutdown comparison is not supported now, sorry"

    COMPARATORS = {
        InitInfoData: _compare_init_info_data,
        UserTextData: _compare_user_text_data,
        ErrorData: _compare_error_data,
    }

    assert type(expected) is type(actual)
    COMPARATORS[type(expected)](expected, actual)  # type: ignore[arg-type]
