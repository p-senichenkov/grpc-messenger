import unittest

import grpc

from messenger.client import chat
from messenger.server import create_server

from messenger_rpc import chat_pb2 as pb
from messenger_rpc import chat_pb2_grpc as rpc


class ChatTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        server, port = create_server("127.0.0.1:0")
        await server.start()
        self.addAsyncCleanup(server.stop, 0)
        self.address = f"127.0.0.1:{port}"

    async def test_echo(self):
        messages = ["one", "", "Привет", "🍡"]
        replies = [text async for text in chat(self.address, messages)]
        self.assertEqual(replies, messages)

    async def test_empty_stream(self):
        self.assertEqual([text async for text in chat(self.address, [])], [])

    async def test_reply_before_half_close(self):
        async with grpc.aio.insecure_channel(self.address) as channel:
            call = rpc.MessengerStub(channel).Chat(timeout=5)
            for text in ("first", "second"):
                await call.write(pb.Message(text=text))
                self.assertEqual((await call.read()).text, text)
            await call.done_writing()
            self.assertIs(await call.read(), grpc.aio.EOF)
