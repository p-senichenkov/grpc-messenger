import typing as tp

import pytest

from src.messenger.message_processor import IRemoteProcessor
from src.messenger.protocol_handler import ProtocolHandler
from tests import randmsg

from messenger_rpc.control_message_pb2 import Error, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def _randinit() -> InitInfo:
    return randmsg.init_info().init_info


type InnerMessage = UserTextMessage | Error | GracefulShutdown


class MockedProcessor(IRemoteProcessor):
    def __init__(self, requests: tp.Iterable[Message]) -> None:
        self._requests = requests
        self._responses: list[Message] = []

    @property
    async def requests(self) -> tp.AsyncGenerator[Message]:
        for req in self._requests:
            yield req

    async def send_response(self, resp: Message) -> None:
        self._responses.append(resp)

    def no_more_responses(self) -> None:
        pass

    @property
    def responses(self) -> list[Message]:
        return self._responses


async def _check_messages(
    init_info: InitInfo, messages: tp.Iterable[Message], expected_messages: list[InnerMessage]
) -> None:
    processor = MockedProcessor([Message(init_info=init_info)] + list(messages))
    handler = ProtocolHandler(processor, init_info)

    expected_iter = iter(expected_messages)
    async for msg in handler.incoming_messages():
        expected = next(expected_iter, None)
        assert expected == msg
    assert next(expected_iter, None) is None


async def _feed_messages(
    init_info: InitInfo,
    messages: tp.Iterable[Message],
    shutdown_after: int = -1,
) -> None:
    inner_messages: list[InnerMessage] = []
    for msg in messages:
        if shutdown_after >= 0 and len(inner_messages) >= shutdown_after:
            break
        match msg.WhichOneof("msg"):
            case "user_text":
                inner_messages.append(msg.user_text)
            case "control":
                inner_messages.append(getattr(msg.control, msg.control.WhichOneof("control")))
    await _check_messages(init_info, messages, inner_messages)


@pytest.mark.parametrize(
    "messages",
    [
        (
            randmsg.user_text(),
            randmsg.user_text(),
            randmsg.user_text(),
            randmsg.graceful_shutdown(),
        ),
        (),
        (randmsg.user_text(), randmsg.nonfatal_error(), randmsg.user_text()),
    ],
)
async def test_protocol_handler_input(messages: tp.Iterable[Message]) -> None:
    await _feed_messages(_randinit(), messages)


@pytest.mark.parametrize(
    "messages,shutdown_after",
    [
        ((randmsg.user_text(), randmsg.fatal_error(), randmsg.user_text()), 2),
        ((randmsg.graceful_shutdown(), randmsg.user_text()), 1),
    ],
)
async def test_protocol_handler_early_shutdown(
    messages: tp.Iterable[Message], shutdown_after: int
) -> None:
    await _feed_messages(_randinit(), messages, shutdown_after)
