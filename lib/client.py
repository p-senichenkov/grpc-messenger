import asyncio
import sys
from collections.abc import AsyncIterator, Iterable

import grpc

from messenger_rpc import chat_pb2 as pb
from messenger_rpc import chat_pb2_grpc as rpc


async def chat(address: str, texts: Iterable[str]) -> AsyncIterator[str]:
    async def requests():
        for text in texts:
            yield pb.Message(text=text)

    async with grpc.aio.insecure_channel(address) as channel:
        stub = rpc.MessengerStub(channel)
        async for reply in stub.Chat(requests(), timeout=10):
            yield reply.text


async def run():
    texts = sys.argv[1:] or ["Hello", "Привет", "gRPC"]
    async for text in chat("127.0.0.1:50051", texts):
        print(text)


def main():
    asyncio.run(run())


if __name__ == "__main__":
    main()
