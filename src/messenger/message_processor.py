import abc
import asyncio
import typing as tp

from src.logger import logger
from src.messenger.processor_state import IProcessorState, WaitingInitInfo

from messenger_rpc.control_message_pb2 import ControlMessage
from messenger_rpc.message_pb2 import Message


# RPC-facing side of processor
class IMessageProcessor(abc.ABC):
    @abc.abstractmethod
    async def on_request(self, message: Message) -> None: ...

    @abc.abstractmethod
    def no_more_requests(self) -> None: ...

    @property
    @abc.abstractmethod
    def responses(self) -> tp.AsyncIterator[Message]: ...


# Messenger-facing side of processor
class IRemoteProcessor(abc.ABC):
    @property
    @abc.abstractmethod
    def requests(self) -> tp.AsyncIterator[Message]: ...

    @abc.abstractmethod
    async def send_response(self, resp: Message) -> None: ...

    @abc.abstractmethod
    def no_more_responses(self) -> None: ...


async def _aiter_queue[T](queue: asyncio.Queue[T]) -> tp.AsyncGenerator[T]:
    while True:
        try:
            yield await queue.get()
        except asyncio.QueueShutDown:
            return


class MessageProcessor(IMessageProcessor, IRemoteProcessor):
    def __init__(self) -> None:
        self._request_queue = asyncio.Queue[Message]()
        self._response_queue = asyncio.Queue[Message]()

        self._finished = False

        self._state: IProcessorState = WaitingInitInfo()

    async def on_request(self, message: Message) -> None:
        if self._finished:
            return

        verdict = self._state.on_message(message)
        # TODO: That's kinda crutch-y
        if verdict.error and not self._finished:
            await self.send_response(Message(control=ControlMessage(error=verdict.error)))
        if verdict.new_state:
            self._state = verdict.new_state
        if not verdict.ignore:
            self._request_queue.put_nowait(message)

    def no_more_requests(self) -> None:
        self._request_queue.shutdown()

    @property
    def requests(self) -> tp.AsyncGenerator[Message]:
        return _aiter_queue(self._request_queue)

    async def send_response(self, resp: Message) -> None:
        self._response_queue.put_nowait(resp)

    def no_more_responses(self) -> None:
        logger().info("Stopping processor...")
        self._finished = True
        self._request_queue.shutdown()
        self._response_queue.shutdown()

    @property
    def responses(self) -> tp.AsyncGenerator[Message]:
        return _aiter_queue(self._response_queue)
