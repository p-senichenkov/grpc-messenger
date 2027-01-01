import typing as tp

import pytest

from src.messenger.message_data import MessageData, from_message
from src.messenger.message_processor import IRemoteProcessor
from src.messenger.protocol_handler import ProtocolHandler
from tests import randmsg

from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message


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

    async def no_more_responses(self) -> None:
        pass

    @property
    def responses(self) -> list[Message]:
        return self._responses


async def _check_messages(
    our_username: str, messages: tp.Iterable[Message], expected_messages: tp.Iterable[MessageData]
) -> None:
    processor = MockedProcessor(messages)
    handler = ProtocolHandler(processor, our_username)

    expected_iter = iter(expected_messages)
    async for msg in handler.incoming_messages():
        expected = next(expected_iter, None)
        assert expected == msg
    assert next(expected_iter, None) is None


async def _feed_messages(messages: list[Message], shutdown_after: int | None = None) -> None:
    our_username = randmsg.randstr()
    their_username = randmsg.randstr()

    messages.insert(0, Message(init_info=InitInfo(username=their_username)))
    message_data = [from_message(msg, their_username) for msg in messages]
    if shutdown_after is not None:
        message_data = message_data[: shutdown_after + 1]
    await _check_messages(our_username, messages, message_data)


@pytest.mark.parametrize(
    "messages",
    [
        [
            randmsg.user_text(),
            randmsg.user_text(),
            randmsg.user_text(),
        ],
        [],
        [randmsg.user_text(), randmsg.nonfatal_error(), randmsg.user_text()],
        [randmsg.user_text(), randmsg.fatal_error()],
    ],
)
async def test_protocol_handler_input(messages: list[Message]) -> None:
    await _feed_messages(messages)


@pytest.mark.parametrize(
    "messages,shutdown_after",
    [([randmsg.user_text(), randmsg.fatal_error(), randmsg.user_text()], 2)],
)
async def test_protocol_handler_early_shutdown(
    messages: list[Message], shutdown_after: int
) -> None:
    await _feed_messages(messages, shutdown_after)
