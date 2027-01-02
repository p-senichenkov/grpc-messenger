import abc
import typing as tp

from src.messenger.processor_state import IProcessorState, WaitingInitInfo
from src.rpc.chat_rpc import IChatRPC

from messenger_rpc.message_pb2 import Message


# Messenger-facing side of processor
class IRemoteProcessor(abc.ABC):
    @property
    @abc.abstractmethod
    def requests(self) -> tp.AsyncIterator[Message]: ...

    @abc.abstractmethod
    async def send_response(self, resp: Message) -> None: ...

    @abc.abstractmethod
    async def no_more_responses(self) -> None: ...


# TODO: Get rid of processor at all
class MessageProcessor(IRemoteProcessor):
    def __init__(self, rpc: IChatRPC) -> None:
        self._rpc = rpc

        self._accepting_responses = True
        self._state: IProcessorState = WaitingInitInfo()

    # TODO: Maybe just bool? Doesn't sound good
    async def _on_request(self, message: Message) -> Message | None:
        verdict = self._state.on_message(message)
        # TODO: That's kinda crutch-y
        if verdict.error and self._accepting_responses:
            # TODO: I really dislike that Processor can produce messages itself
            await self.send_response(Message(error=verdict.error))
        if verdict.new_state:
            self._state = verdict.new_state
        if not verdict.ignore:
            return message

    @property
    async def requests(self) -> tp.AsyncGenerator[Message]:
        async for request in self._rpc.receive():
            req = await self._on_request(request)
            if req:
                yield req

    async def send_response(self, message: Message) -> None:
        await self._rpc.send(message)

    async def no_more_responses(self) -> None:
        await self._rpc.done_sending()
