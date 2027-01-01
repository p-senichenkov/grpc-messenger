import asyncio

import pytest

from src.messenger.message_processor import MessageProcessor
from src.messenger.processor_state import Finished, IProcessorState, WaitingInitInfo, Working
from tests import randmsg
from tests.util import text_to_messages

from messenger_rpc.control_message_pb2 import Error
from messenger_rpc.message_pb2 import Message


@pytest.mark.parametrize(
    "requests,responses",
    [
        ((), ()),
        (("Hello", "world"), ("Hi", "<username>")),
        (("Goodbye", "cruel", "world!"), ("...")),
        ((), ("1", "2", "3")),
        (("a", "b", "c"), ()),
    ],
)
async def test_processor_simple(
    requests: tuple[str, ...],
    responses: tuple[str, ...],
) -> None:
    request_messages = [randmsg.init_info()] + text_to_messages(requests)
    response_messages = text_to_messages(responses)

    processor = MessageProcessor()

    async def _send_requests() -> None:
        for request in request_messages:
            await processor.on_request(request)
        processor.no_more_requests()

    async def _read_requests() -> None:
        idx = 0
        async for request in processor.requests:
            assert idx < len(request_messages)
            assert request == request_messages[idx]
            idx += 1

    async def _send_responses() -> None:
        for response in response_messages:
            await processor.send_response(response)
        processor.no_more_responses()

    async def _read_responses() -> None:
        idx = 0
        async for response in processor.responses:
            assert idx < len(response_messages)
            assert response == response_messages[idx]
            idx += 1

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_send_requests())
        tg.create_task(_read_requests())
        tg.create_task(_send_responses())
        tg.create_task(_read_responses())


class MockedProcessor(MessageProcessor):
    def __init__(self, initial_state: IProcessorState) -> None:
        super().__init__()
        self._state = initial_state

    @property
    def state(self) -> IProcessorState:
        return self._state


@pytest.mark.parametrize(
    "state,req,ignore,error,new_state",
    [
        (WaitingInitInfo, randmsg.init_info(), False, None, Working),
        (WaitingInitInfo, randmsg.user_text(), True, Error.NON_FATAL, None),
        (WaitingInitInfo, randmsg.nonfatal_error(), True, None, None),
        (WaitingInitInfo, randmsg.fatal_error(), False, None, Finished),
        (WaitingInitInfo, randmsg.graceful_shutdown(), False, None, Finished),
        (Working, randmsg.init_info(), True, Error.NON_FATAL, None),
        (Working, randmsg.user_text(), False, None, None),
        (Working, randmsg.nonfatal_error(), False, None, None),
        (Working, randmsg.fatal_error(), False, None, Finished),
        (Working, randmsg.graceful_shutdown(), False, None, Finished),
        (Finished, randmsg.init_info(), True, None, None),
        (Finished, randmsg.user_text(), True, None, None),
        (Finished, randmsg.nonfatal_error(), True, None, None),
        (Finished, randmsg.fatal_error(), True, None, None),
        (Finished, randmsg.graceful_shutdown(), True, None, None),
    ],
)
async def test_processor_state(
    state: type[IProcessorState],
    req: Message,
    ignore: bool,
    error: Error.Severity | None,
    new_state: type[IProcessorState] | None,
) -> None:
    verdict = state().on_message(req)
    assert verdict.ignore == ignore
    if error is None:
        assert verdict.error is None
    else:
        assert verdict.error is not None
        assert verdict.error.severity == error
    if new_state is None:
        assert verdict.new_state is None
    else:
        assert verdict.new_state is not None
        assert isinstance(verdict.new_state, new_state)
