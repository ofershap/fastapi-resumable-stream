import json

import pytest

from fastapi_resumable_stream.adapters import to_ag_ui_text_message


async def tokens():
    yield "Hello"
    yield " world"


@pytest.mark.asyncio
async def test_emits_start_content_end_sequence():
    lines = [line async for line in to_ag_ui_text_message(tokens(), message_id="m1")]
    assert len(lines) == 4

    start = json.loads(lines[0].removeprefix("data: ").strip())
    assert start == {
        "type": "TEXT_MESSAGE_START",
        "messageId": "m1",
        "role": "assistant",
    }

    content_1 = json.loads(lines[1].removeprefix("data: ").strip())
    assert content_1 == {
        "type": "TEXT_MESSAGE_CONTENT",
        "messageId": "m1",
        "delta": "Hello",
    }

    content_2 = json.loads(lines[2].removeprefix("data: ").strip())
    assert content_2["delta"] == " world"

    end = json.loads(lines[3].removeprefix("data: ").strip())
    assert end == {"type": "TEXT_MESSAGE_END", "messageId": "m1"}


@pytest.mark.asyncio
async def test_generates_message_id_when_not_provided():
    lines = [line async for line in to_ag_ui_text_message(tokens())]
    start = json.loads(lines[0].removeprefix("data: ").strip())
    end = json.loads(lines[-1].removeprefix("data: ").strip())
    assert start["messageId"] == end["messageId"]
    assert start["messageId"].startswith("msg_")


@pytest.mark.asyncio
async def test_resumable_stream_can_buffer_and_resume_ag_ui_output(stream):
    agen = await stream.start(
        "ag-ui-1", lambda: to_ag_ui_text_message(tokens(), message_id="m2")
    )
    received = [line async for line in agen]
    assert len(received) == 4

    resumed = await stream.resume("ag-ui-1", after=1)
    assert [line async for line in resumed] == received[1:]
