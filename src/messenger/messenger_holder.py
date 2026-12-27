import abc
import typing as tp

from src.messenger.message_processor import IMessageProcessor


class IMessengerHolder(abc.ABC):
    @property
    @abc.abstractmethod
    def processor(self) -> IMessageProcessor: ...

    @abc.abstractmethod
    async def run(self) -> None: ...


type MessengerFactory = tp.Callable[[], IMessengerHolder]
