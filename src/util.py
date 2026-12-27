import asyncio
import os
import sys
import typing as tp
from contextlib import asynccontextmanager


# Awaitable, cancellable input()
@asynccontextmanager
async def async_input() -> tp.AsyncGenerator[tp.Callable[..., tp.Awaitable[str]]]:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()

    fd = sys.stdin.fileno()
    blocking = os.get_blocking(fd)

    with os.fdopen(os.dup(fd), "rb") as stdin:
        transport, _ = await loop.connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader),
            stdin,
        )

        async def _ainput(prompt: str = "") -> str:
            if prompt:
                print(prompt, end="", flush=True)

            line = await reader.readline()
            if not line:
                raise EOFError

            return line.decode(sys.stdin.encoding or "utf-8").removesuffix("\n")

        try:
            yield _ainput
        finally:
            transport.close()
            os.set_blocking(fd, blocking)


async def aiter_queue[T](queue: asyncio.Queue[T]) -> tp.AsyncGenerator[T]:
    while True:
        try:
            yield await queue.get()
        except asyncio.QueueShutDown:
            return
