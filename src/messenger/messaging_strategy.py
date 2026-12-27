import abc
from dataclasses import dataclass

import grpc

from logger import logger

from messenger_rpc.control_message_pb2 import ControlMessage, Error, GracefulShutdown
from messenger_rpc.init_pb2 import InitInfo
from messenger_rpc.message_pb2 import Message
from messenger_rpc.user_text_pb2 import UserTextMessage


@dataclass(frozen=True)
class OnRequestAction:
    # At most one of fields must be set

    # Send a message (may be an error) to peer
    send_msg: Message | None = None
    # Send gRPC error and close the stream
    abort: grpc.Status | None = None
    # Yield user text message to messenger
    yield_user_message: UserTextMessage | None = None
    # Save peer's init info
    peer_init_info: InitInfo | None = None
    # Close the stream (*does not* send GracefulShutdown)
    finish: bool = False


def _emit_error(code: Error.Code, err_msg: str) -> OnRequestAction:
    return OnRequestAction(
        send_msg=Message(control=ControlMessage(error=Error(code=code, err_msg=err_msg)))
    )


class IMessagingStrategy(abc.ABC):
    @abc.abstractmethod
    def on_message(self, msg: Message) -> OnRequestAction: ...

    @abc.abstractmethod
    def on_connection(self) -> OnRequestAction: ...


# TODO: It's not actually a strategy
class MessagingStrategy(IMessagingStrategy):
    def __init__(self, init_info: InitInfo) -> None:
        self._init_info = init_info

    def on_connection(self) -> OnRequestAction:
        # Fortunately, server is not bound to answering client's requests, so we don't need a
        # proper handshake
        return OnRequestAction(send_msg=Message(init_info=self._init_info))

    def on_message(self, msg: Message) -> OnRequestAction:
        match msg_type := msg.WhichOneof("msg"):
            case "init_info":
                self.on_init_info(msg.init_info)
            case "user_text":
                self.on_user_text_message(msg.user_text)
            case "control":
                control = msg.control
                match control_type := control.WhichOneof("control"):
                    case "error":
                        return self.on_error(control.error)
                    case "graceful_shutdown":
                        return self.on_graceful_shutdown(control.graceful_shutdown)
                    case _:
                        return _emit_error(
                            Error.INVALID_MESSAGE, f"Unknown control message type: {control_type}"
                        )
            case _:
                return _emit_error(Error.INVALID_MESSAGE, f"Unknown message type: {msg_type}")
        assert False, "unreachable"

    def on_init_info(self, init_info: InitInfo) -> OnRequestAction:
        return OnRequestAction(peer_init_info=init_info)

    def on_user_text_message(self, user_text_message: UserTextMessage) -> OnRequestAction:
        return OnRequestAction(yield_user_message=user_text_message)

    def on_error(self, error: Error) -> OnRequestAction:
        logger().error(f"({error.code}) {error.err_msg}")
        return OnRequestAction()

    def on_graceful_shutdown(self, graceful_shutdown: GracefulShutdown) -> OnRequestAction:
        logger().info(f"Graceful shutdown requested. Reason: {graceful_shutdown.reason}")
        return OnRequestAction(finish=True)
