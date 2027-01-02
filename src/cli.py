import asyncio
import typing as tp
from contextlib import contextmanager

import click
from prompt_toolkit import PromptSession
from prompt_toolkit.patch_stdout import patch_stdout

from src.logger import setup_logger
from src.messenger.message_data import MessageData
from src.messenger.message_processor import MessageProcessor
from src.messenger.messenger import IMessageIO, Messenger
from src.rpc.chat_rpc import MessengerFactory
from src.rpc.client import client_connect
from src.rpc.server import server_listen


class CliIO(IMessageIO):
    def __init__(self) -> None:
        self._session = PromptSession[str]("\n> ", erase_when_done=True)

    async def input(self) -> tp.AsyncGenerator[str]:
        while True:
            try:
                yield await self._session.prompt_async()
            except (EOFError, KeyboardInterrupt):
                return

    def output(self, message: MessageData) -> None:
        print(message)


@contextmanager
def prompt() -> tp.Generator[None]:
    with patch_stdout():
        setup_logger()
        yield


def make_messenger_factory(username: str, dev_mode: bool) -> MessengerFactory:
    return lambda rpc: Messenger(
        CliIO(), MessageProcessor(rpc), username, echo_input=True, dev_mode=dev_mode
    )


async def _server(host: str, port: int, username: str, dev_mode: bool) -> None:
    with prompt():
        async with server_listen(host, port, make_messenger_factory(username, dev_mode)) as (
            _,
            actual_port,
        ):
            print(f"Listening on port {actual_port}")


async def _client(host: str, port: int, username: str, dev_mode: bool) -> None:
    with prompt():
        async with client_connect(host, port, make_messenger_factory(username, dev_mode)) as client:
            await client.run()


@click.command()
@click.option("-h", "--host", type=str)
@click.option("-p", "--port", type=int)
@click.option("-c", "--client", is_flag=True)
@click.option("-H", "--listen-host", default="localhost")
@click.option("-P", "--listen-port", default=10041)
@click.option("-u", "--username", required=True)
@click.option("-d", "--dev-mode", is_flag=True)
def cli(
    host: str | None,
    port: int | None,
    client: bool,
    listen_host: str,
    listen_port: int,
    username: str,
    dev_mode: bool,
) -> None:
    if host or port or client:
        asyncio.run(_client(host or "localhost", port or 10041, username, dev_mode))
    else:
        asyncio.run(_server(listen_host, listen_port, username, dev_mode))
