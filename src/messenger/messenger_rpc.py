import abc
import typing as tp

import grpc

from messenger_rpc.control_message_pb2 import Error
from messenger_rpc.user_text_pb2 import UserTextMessage


class IMessengerRpc(abc.ABC):
    @abc.abstractmethod
    def read(self) -> tp.Awaitable[UserTextMessage]: ...

    @abc.abstractmethod
    def write(self, msg: UserTextMessage) -> tp.Awaitable[None]: ...

    @abc.abstractmethod
    def finish(self, reason: str = "") -> tp.Awaitable[None]: ...

    @abc.abstractmethod
    def nonfatal_error(self, code: Error.Code, msg: str) -> tp.Awaitable[None]: ...

    @abc.abstractmethod
    def fatal_error(self, code: grpc.Status, msg: str) -> tp.Awaitable[None]: ...
