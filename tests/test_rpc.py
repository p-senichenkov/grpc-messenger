import asyncio
import typing as tp

import pytest

from src.rpc.chat_rpc import IChatRPC, MessengerFactory
from src.rpc.client import client_connect
from src.rpc.server import server_listen, one_shot_server_listen

from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


class MockedProcessor:
    def __init__(
        self, messages: tp.Iterable[Message], expected_messages: tp.Iterable[Message], rpc: IChatRPC
    ) -> None:
        self._messages = messages
        self._expected_message = iter(expected_messages)

        self._rpc = rpc

    async def _read_requests(self) -> None:
        request_iter = iter(self._expected_message)
        async for request in self._rpc.receive():
            assert request == next(request_iter, None)

    async def _send_responses(self) -> None:
        for response in self._messages:
            await self._rpc.send(response)
        await self._rpc.done_sending()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._read_requests())
            tg.create_task(self._send_responses())


def _make_messenger_factory(
    messages: list[Message], expected_messages: list[Message]
) -> MessengerFactory:
    return lambda rpc: MockedProcessor(messages, expected_messages, rpc)


def _text_to_messages(texts: tp.Iterable[str]) -> list[Message]:
    return [Message(user_text=UserTextMessage(text=txt)) for txt in texts]


HOST = "localhost"


@pytest.mark.parametrize(
    "client_to_server,server_to_client,client_count",
    [
        (["Hello", "it's", "me", "client"], ["Here", "is", "Jonny"], 1),
        # Serer should be able to serve multiple clients
        (["Ping", "-c", "1"], ["Мужчина, вы не видите, у нас обед"], 5),
        # Not really our application's logic, but I don't wanna deal with non-Unicode installations of
        # Python. Who knows whatever may go wrong there?
        (["🖐️"], ["你好"], 1),
    ],
)
async def test_client_server(
    client_to_server: list[str], server_to_client: list[str], client_count: int
):

    c2s = _text_to_messages(client_to_server)
    s2c = _text_to_messages(server_to_client)

    async def _test_client(port: int):
        async with client_connect(HOST, port, _make_messenger_factory(c2s, s2c)) as client:
            await client.run()

    async with server_listen(HOST, None, _make_messenger_factory(s2c, c2s)) as (server, port):
        await _test_client(port)
        await server.stop(1)


async def test_one_shot_server():
    CLIENT_TO_SERVER = _text_to_messages(["1", "2"])
    SERVER_TO_CLIENT = _text_to_messages(["a", "b"])

    async with asyncio.timeout(2):
        async with (
            one_shot_server_listen(
                HOST, None, _make_messenger_factory(SERVER_TO_CLIENT, CLIENT_TO_SERVER)
            ) as (_, port),
            client_connect(
                HOST, port, _make_messenger_factory(CLIENT_TO_SERVER, SERVER_TO_CLIENT)
            ) as client,
        ):
            await client.run()
