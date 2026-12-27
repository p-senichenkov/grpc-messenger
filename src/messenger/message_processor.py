import abc
import asyncio
import typing as tp

from src.messenger.processor_state import IProcessorState, WaitingInitInfo
from src.util import aiter_queue

from messenger_rpc.control_message_pb2 import ControlMessage
from messenger_rpc.message_pb2 import Message


# RPC-facing side of processor
class IMessageProcessor(abc.ABC):
    @abc.abstractmethod
    def on_request(self, message: Message) -> tp.Awaitable[None]: ...

    @abc.abstractmethod
    def no_more_requests(self) -> None: ...

    @property
    @abc.abstractmethod
    def responses(self) -> tp.AsyncGenerator[Message]: ...


# Messenger-facing side of processor
class IRemoteProcessor(abc.ABC):
    @property
    @abc.abstractmethod
    def requests(self) -> tp.AsyncGenerator[Message]: ...

    @abc.abstractmethod
    def send_response(self, resp: Message) -> tp.Awaitable[None]: ...

    @abc.abstractmethod
    def no_more_responses(self) -> None: ...


class MessageProcessor(IMessageProcessor, IRemoteProcessor):
    def __init__(self) -> None:
        self._request_queue = asyncio.Queue[Message]()
        self._response_queue = asyncio.Queue[Message]()

        self._done_writing = False

        self._state: IProcessorState = WaitingInitInfo()

    async def on_request(self, message: Message) -> None:
        err, new_state = self._state.on_message(message)
        if err:
            # TODO: That's kinda crutch-y
            if not self._done_writing:
                await self.send_response(Message(control=ControlMessage(error=err)))
        if new_state:
            self._state = new_state

        self._request_queue.put_nowait(message)


    def no_more_requests(self) -> None:
        self._request_queue.shutdown()

    @property
    def requests(self) -> tp.AsyncGenerator[Message]:
        return aiter_queue(self._request_queue)

    async def send_response(self, resp: Message) -> None:
        self._response_queue.put_nowait(resp)

    def no_more_responses(self) -> None:
        self._done_writing = True
        self._response_queue.shutdown()

    @property
    def responses(self) -> tp.AsyncGenerator[Message]:
        return aiter_queue(self._response_queue)
