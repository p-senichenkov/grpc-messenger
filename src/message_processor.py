import abc
import typing as tp

from messenger_rpc.message_pb2 import Message


class IMessageProcessor(abc.ABC):
    class EndResponses:
        pass

    @abc.abstractmethod
    async def on_request(self, message: Message) -> None: ...

    @abc.abstractmethod
    def responses(self) -> tp.AsyncGenerator[Message]: ...


# TODO: Either move or remove
class FakeMessageProcessor(IMessageProcessor):
    def __init__(self, responses: tp.AsyncGenerator[Message]) -> None:
        self._responses = responses

    async def on_request(self, message: Message) -> None:
        print(message)

    def responses(self) -> tp.AsyncGenerator[Message]:
        return self._responses
