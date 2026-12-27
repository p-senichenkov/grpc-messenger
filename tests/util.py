import typing as tp

from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


def text_to_messages(texts: tp.Iterable[str]) -> list[Message]:
    return [Message(user_text=UserTextMessage(text=txt)) for txt in texts]


def make_init_info(username: str) -> Message:
    return Message(init_info=InitInfo(username=username))
