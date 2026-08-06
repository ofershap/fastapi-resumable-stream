from types import SimpleNamespace

import pytest

from fastapi_resumable_stream.adapters import from_langchain_events


def _chat_model_stream_event(content: str) -> dict:
    return {
        "event": "on_chat_model_stream",
        "data": {"chunk": SimpleNamespace(content=content)},
    }


async def fake_astream_events():
    yield {"event": "on_chain_start", "data": {}}
    yield _chat_model_stream_event("Hel")
    yield _chat_model_stream_event("lo")
    yield _chat_model_stream_event("")
    yield {"event": "on_chain_end", "data": {}}


@pytest.mark.asyncio
async def test_extracts_only_chat_model_stream_content():
    chunks = [c async for c in from_langchain_events(fake_astream_events())]
    assert chunks == ["Hel", "lo"]


@pytest.mark.asyncio
async def test_empty_event_stream_yields_nothing():
    async def empty():
        return
        yield

    chunks = [c async for c in from_langchain_events(empty())]
    assert chunks == []


@pytest.mark.asyncio
async def test_resumable_stream_can_buffer_langchain_output(stream):
    agen = await stream.start(
        "lc-1", lambda: from_langchain_events(fake_astream_events())
    )
    assert [c async for c in agen] == ["Hel", "lo"]
