import typing as tp
from datetime import datetime

import pytest

from src.messenger.message_data import InitInfoData, MessageData, UserTextData
from src.messenger.message_processor import IMessageProcessor, MessageProcessor
from src.messenger.messenger import IMessageIO, Messenger
from src.messenger.messenger_holder import IMessengerHolder, MessengerFactory
from src.rpc.client import client_connect
from src.rpc.server import server_listen
from tests.util import compare_message_data


class MockedIO(IMessageIO):
    def __init__(self, inp: list[str], outp: list[MessageData]) -> None:
        self._input = inp
        self._expected_output_iter = iter(outp)

    async def input(self) -> tp.AsyncGenerator[str]:
        for inp in self._input:
            yield inp

    def output(self, message: MessageData) -> None:
        exp = next(self._expected_output_iter, None)
        assert exp is not None
        compare_message_data(exp, message)


class MockedHolder(IMessengerHolder):
    def __init__(
        self, inp: list[str], outp: list[MessageData], username: str, echo_input: bool = False
    ) -> None:
        self._processor = MessageProcessor()
        self._io = MockedIO(inp, outp)
        self._messenger = Messenger(self._io, self._processor, username, echo_input=echo_input)

    @property
    def processor(self) -> IMessageProcessor:
        return self._processor

    async def run(self) -> None:
        await self._messenger.run()


def _make_mocked_factory(
    inp: list[str], outp: list[MessageData], username: str, echo_input: bool = False
) -> MessengerFactory:
    return lambda: MockedHolder(inp, outp, username, echo_input)


def _user_text(text: str, sender: str) -> UserTextData:
    return UserTextData(text=text, sender=sender, sent_at=datetime.now())


@pytest.mark.parametrize(
    "a_inp,a_outp,b_inp,b_outp",
    [
        (
            ["Hello", "I'm Server"],
            [
                InitInfoData(username="Client"),
                _user_text("Hi!", "Client"),
                _user_text("My name is client", "Client"),
            ],
            ["Hi!", "My name is Client"],
            [
                InitInfoData(username="Server"),
                _user_text("Hello", "Server"),
                _user_text("I'm Server", "Server"),
            ],
        ),
        ([], [InitInfoData(username="Client")], [], [InitInfoData(username="Server")]),
    ],
)
async def test_e2e_simple(
    a_inp: list[str], a_outp: list[MessageData], b_inp: list[str], b_outp: list[MessageData]
) -> None:
    async with (
        server_listen("localhost", None, _make_mocked_factory(a_inp, a_outp, "Server")) as (
            server,
            port,
        ),
        client_connect("localhost", port, _make_mocked_factory(b_inp, b_outp, "Client")) as client,
    ):
        await client.run()
        await server.stop(1)
