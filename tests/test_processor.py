import asyncio

import pytest

from src.messenger.message_processor import MessageProcessor
from src.messenger.processor_state import Finished, IProcessorState, WaitingInitInfo, Working
from tests import randmsg
from tests.util import text_to_messages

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
    "initial_state,req,expected_response,target_state",
    [
        (WaitingInitInfo, randmsg.init_info(), None, Working),
        (WaitingInitInfo, randmsg.user_text(), "control", WaitingInitInfo),
        (WaitingInitInfo, randmsg.nonfatal_error(), None, WaitingInitInfo),
        (WaitingInitInfo, randmsg.fatal_error(), None, Finished),
        (Working, randmsg.init_info(), "control", Working),
        (Working, randmsg.user_text(), None, Working),
        (Working, randmsg.nonfatal_error(), None, Working),
        (Working, randmsg.fatal_error(), None, Finished),
        (Finished, randmsg.init_info(), "control", Finished),
        (Finished, randmsg.user_text(), "control", Finished),
        (Finished, randmsg.nonfatal_error(), None, Finished),
        (Finished, randmsg.fatal_error(), None, Finished),
    ],
)
async def test_processor_state(
    initial_state: type[IProcessorState],
    req: Message,
    expected_response: str | None,
    target_state: type[IProcessorState],
) -> None:
    processor = MockedProcessor(initial_state())

    await processor.on_request(req)
    processor.no_more_requests()
    processor.no_more_responses()

    responses = processor.responses
    resp = await anext(responses, None)
    if expected_response is None:
        assert resp is None
    else:
        assert isinstance(resp, Message) and resp.WhichOneof("msg") == expected_response
        assert await anext(responses, None) is None

    assert isinstance(processor.state, target_state)
