import abc
from dataclasses import dataclass

from src.logger import logger

from messenger_rpc.error_pb2 import Error
from messenger_rpc.message_pb2 import Message


@dataclass(frozen=True, kw_only=True)
class StateVerdict:
    error: Error | None = None
    new_state: "IProcessorState | None" = None
    ignore: bool = False
    # TODO: break (or finish)


class IProcessorState(abc.ABC):
    @abc.abstractmethod
    def on_message(self, msg: Message) -> StateVerdict: ...


def _invalid_state(err_msg: str) -> StateVerdict:
    return StateVerdict(
        error=Error(code=Error.INVALID_STATE, severity=Error.Severity.NON_FATAL, err_msg=err_msg),
        ignore=True,
    )


def _ignore_unexpected_error(error: Error) -> StateVerdict:
    """We ignore unexpected control messages to not flood the network"""

    logger().warning("Got error before init info")
    return StateVerdict(ignore=True)


class WaitingInitInfo(IProcessorState):
    def on_message(self, msg: Message) -> StateVerdict:
        msg_type = msg.WhichOneof("msg")
        match msg_type := msg.WhichOneof("msg"):
            case "init_info":
                return StateVerdict(new_state=Working())
            case "error":
                error = msg.error
                if error.severity == Error.FATAL:
                    return StateVerdict(new_state=Finished())
                return _ignore_unexpected_error(error)
            case _:
                return _invalid_state(f"Got {msg_type} before init info")


class Working(IProcessorState):
    def on_message(self, msg: Message) -> StateVerdict:
        match msg.WhichOneof("msg"):
            case "init_info":
                return _invalid_state("Got extra init info")
            case "error":
                if msg.error.severity == Error.FATAL:
                    return StateVerdict(new_state=Finished())
                return StateVerdict()
            case _:
                return StateVerdict()


class Finished(IProcessorState):
    def on_message(self, msg: Message) -> StateVerdict:
        logger().warning(f"Got {msg.WhichOneof('msg')} in Finished state, ignoring")
        return StateVerdict(ignore=True)
