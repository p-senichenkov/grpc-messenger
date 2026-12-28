import abc

from src.logger import logger

from messenger_rpc.control_message_pb2 import ControlMessage, Error
from messenger_rpc.message_pb2 import Message


class IProcessorState(abc.ABC):
    @abc.abstractmethod
    def on_message(self, msg: Message) -> "tuple[Error | None, IProcessorState | None]": ...


def _invalid_state(err_msg: str) -> Error:
    return Error(code=Error.INVALID_STATE, err_msg=err_msg)


def _ignore_unexpected_control(control: ControlMessage) -> tuple[None, None]:
    """We ignore unexpected control messages not to flood the network"""
    logger().warning(f"Got {control.WhichOneof('control')} before init info")
    return None, None


class WaitingInitInfo(IProcessorState):
    def on_message(self, msg: Message) -> tuple[Error | None, IProcessorState | None]:
        msg_type = msg.WhichOneof("msg")
        match msg_type := msg.WhichOneof("msg"):
            case "init_info":
                return None, Working()
            case "control":
                if (
                    msg.control.WhichOneof("control") == "error"
                    and msg.control.error.severity == Error.FATAL
                ):
                    return None, Finished()
                return _ignore_unexpected_control(msg.control)
            case _:
                return _invalid_state(err_msg=f"Got {msg_type} before init info"), None


class Working(IProcessorState):
    def on_message(self, msg: Message) -> tuple[Error | None, IProcessorState | None]:
        match msg.WhichOneof("msg"):
            case "init_info":
                return _invalid_state("Got extra init info"), None
            case "control":
                control = msg.control
                match control.WhichOneof("control"):
                    case "graceful_shutdown":
                        return None, Finished()
                    case "error":
                        if control.error.severity == Error.FATAL:
                            return None, Finished()
                return None, None
            case _:
                return None, None


class Finished(IProcessorState):
    def on_message(self, msg: Message) -> tuple[Error | None, IProcessorState | None]:
        if msg.WhichOneof("msg") == "control":
            return _ignore_unexpected_control(msg.control)
        return _invalid_state("Finished"), None
