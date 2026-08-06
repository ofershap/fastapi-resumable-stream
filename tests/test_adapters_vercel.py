import json

import pytest

from fastapi_resumable_stream.adapters import (
    VERCEL_STREAM_HEADERS,
    to_vercel_ui_message_stream,
)


async def tokens():
    yield "Hello"
    yield " world"


@pytest.mark.asyncio
async def test_emits_full_start_delta_end_finish_sequence():
    lines = [
        line
        async for line in to_vercel_ui_message_stream(
            tokens(), message_id="msg_1", text_id="text_1"
        )
    ]
    assert len(lines) == 7
    assert lines[6] == "data: [DONE]\n\n"

    start = json.loads(lines[0].removeprefix("data: ").strip())
    assert start == {"type": "start", "messageId": "msg_1"}

    text_start = json.loads(lines[1].removeprefix("data: ").strip())
    assert text_start == {"type": "text-start", "id": "text_1"}

    delta_1 = json.loads(lines[2].removeprefix("data: ").strip())
    assert delta_1 == {"type": "text-delta", "id": "text_1", "delta": "Hello"}

    delta_2 = json.loads(lines[3].removeprefix("data: ").strip())
    assert delta_2["delta"] == " world"

    text_end = json.loads(lines[4].removeprefix("data: ").strip())
    assert text_end == {"type": "text-end", "id": "text_1"}

    finish = json.loads(lines[5].removeprefix("data: ").strip())
    assert finish == {"type": "finish"}


@pytest.mark.asyncio
async def test_ends_with_done_sentinel_not_json():
    async def one_token():
        yield "hi"

    lines = [line async for line in to_vercel_ui_message_stream(one_token())]
    assert lines[-1] == "data: [DONE]\n\n"


def test_vercel_stream_headers_constant():
    assert VERCEL_STREAM_HEADERS == {"x-vercel-ai-ui-message-stream": "v1"}


@pytest.mark.asyncio
async def test_resumable_stream_can_buffer_and_resume_vercel_output(stream):
    agen = await stream.start(
        "vercel-1",
        lambda: to_vercel_ui_message_stream(
            tokens(), message_id="msg_2", text_id="text_2"
        ),
    )
    received = [line async for line in agen]
    assert len(received) == 7

    resumed = await stream.resume("vercel-1", after=2)
    assert [line async for line in resumed] == received[2:]
