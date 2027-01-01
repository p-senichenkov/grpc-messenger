import abc
import typing as tp

from messenger_rpc.message_pb2 import Message


class IChatRPC(abc.ABC):
    @abc.abstractmethod
    def receive(self) -> tp.AsyncIterator[Message]: ...

    @abc.abstractmethod
    async def send(self, msg: Message) -> None: ...

    @abc.abstractmethod
    async def done_sending(self) -> None: ...


class AsyncRunnable(tp.Protocol):
    async def run(self) -> None: ...


type MessengerFactory = tp.Callable[[IChatRPC], AsyncRunnable]
