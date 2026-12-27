import typing as tp
from contextlib import asynccontextmanager

import grpc

from src.messenger.message_processor import IMessageProcessor
from src.messenger.messenger_holder import IMessengerHolder, MessengerFactory
from src.rpc.client import RpcClient, client_connect
from src.rpc.server import server_listen

from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


class FakeProcessor(IMessageProcessor):
    def __init__(self, messages: list[Message], expected_messages: list[Message]) -> None:
        self._messages = messages
        self._expected_message = iter(expected_messages)

    async def on_request(self, message: Message) -> None:
        expected = next(self._expected_message, None)
        assert message == expected

    def no_more_requests(self) -> None:
        assert next(self._expected_message, None) is None

    @property
    async def responses(self) -> tp.AsyncGenerator[Message]:
        for message in self._messages:
            yield message


class FakeMessengerHolder(IMessengerHolder):
    def __init__(self, messages: list[Message], expected_messages: list[Message]) -> None:
        self._processor = FakeProcessor(messages, expected_messages)

    @property
    def processor(self) -> FakeProcessor:
        return self._processor

    async def run(self) -> None:
        pass


def _make_fake_messenger_factory(
    messages: list[Message], expected_messages: list[Message]
) -> MessengerFactory:
    return lambda: FakeMessengerHolder(messages, expected_messages)


@asynccontextmanager
async def _make_client(
    port: int, messages: list[Message], expected_messages: list[Message]
) -> tp.AsyncGenerator[RpcClient]:
    async with client_connect(
        "localhost", port, _make_fake_messenger_factory(messages, expected_messages)
    ) as client:
        yield client


@asynccontextmanager
async def _make_server(
    messages: list[Message], expected_messages: list[Message]
) -> tp.AsyncGenerator[tuple[grpc.aio.Server, int]]:
    async with server_listen(
        "localhost", None, _make_fake_messenger_factory(messages, expected_messages)
    ) as (server, port):
        yield server, port


def _text_to_messages(texts: list[str]) -> list[Message]:
    return [Message(user_text=UserTextMessage(text=txt)) for txt in texts]


async def test_client_server_simple():
    CLIENT_TO_SERVER = _text_to_messages(["Hello", "it's", "me", "client"])
    SERVER_TO_CLIENT = _text_to_messages(["Here", "is", "Jonny"])

    async with (
        _make_server(SERVER_TO_CLIENT, CLIENT_TO_SERVER) as (server, port),
        _make_client(port, CLIENT_TO_SERVER, SERVER_TO_CLIENT) as client,
    ):
        await client.run()
        await server.stop(1)
