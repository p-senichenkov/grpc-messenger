import asyncio

import pytest

from src.messenger.message_processor import MessageProcessor
from tests.util import make_init_info, text_to_messages


@pytest.mark.parametrize(
    "requests,responses",
    [
        ((), ()),
        (("Hello", "world"), ("Hi", "<username>")),
        (("Goodbye", "cruel", "world!"), ("...")),
    ],
)
async def test_processor(requests: tuple[str, ...], responses: tuple[str, ...]):
    request_messages = [make_init_info("requester")] + text_to_messages(requests)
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
