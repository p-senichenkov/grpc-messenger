import asyncio

import grpc

from messenger_rpc import chat_pb2_grpc as rpc


class Echo(rpc.MessengerServicer):
    async def Chat(self, requests, context):
        async for message in requests:
            yield message


def create_server(address: str):
    server = grpc.aio.server()
    rpc.add_MessengerServicer_to_server(Echo(), server)
    port = server.add_insecure_port(address)
    return server, port


async def serve():
    server, port = create_server("127.0.0.1:50051")
    await server.start()
    try:
        print(f"Listening on 127.0.0.1:{port}", flush=True)
        await server.wait_for_termination()
    finally:
        await server.stop(0)


def main():
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
