import pytest
from fastapi.responses import StreamingResponse

from fastapi_resumable_stream import (
    resume_conversation_stream,
    start_conversation_stream,
    stop_conversation_stream,
    streaming_response,
)


async def fast_producer():
    yield "a"
    yield "b"


@pytest.mark.asyncio
async def test_start_conversation_stream_returns_streaming_response(
    stream, registry, stop
):
    response = await start_conversation_stream(
        stream, registry, stop, "conv-1", "stream-1", fast_producer
    )
    assert isinstance(response, StreamingResponse)
    assert await registry.get_active("conv-1") == "stream-1"
    chunks = [c async for c in response.body_iterator]
    assert chunks == ["a", "b"]


@pytest.mark.asyncio
async def test_resume_conversation_stream_returns_none_without_active_stream(
    stream, registry
):
    resumed = await resume_conversation_stream(stream, registry, "conv-none")
    assert resumed is None


@pytest.mark.asyncio
async def test_resume_conversation_stream_uses_registry_mapping(stream, registry, stop):
    await start_conversation_stream(
        stream, registry, stop, "conv-2", "stream-2", fast_producer
    )
    resumed = await resume_conversation_stream(stream, registry, "conv-2", after=1)
    assert resumed is not None
    assert [c async for c in resumed] == ["b"]


@pytest.mark.asyncio
async def test_stop_conversation_stream_without_active_returns_false(registry, stop):
    assert await stop_conversation_stream(registry, stop, "conv-none") is False


@pytest.mark.asyncio
async def test_stop_conversation_stream_flags_active_stream(stream, registry, stop):
    await start_conversation_stream(
        stream, registry, stop, "conv-3", "stream-3", fast_producer
    )
    assert await stop_conversation_stream(registry, stop, "conv-3") is True
    assert await stop.is_stopped("stream-3") is True


def test_streaming_response_sets_sse_headers():
    async def gen():
        yield "x"

    response = streaming_response(gen())
    assert response.media_type == "text/event-stream"
    assert response.headers["Cache-Control"] == "no-cache"


def test_streaming_response_merges_extra_headers():
    async def gen():
        yield "x"

    response = streaming_response(
        gen(), extra_headers={"x-vercel-ai-ui-message-stream": "v1"}
    )
    assert response.headers["x-vercel-ai-ui-message-stream"] == "v1"
    assert response.headers["Cache-Control"] == "no-cache"


@pytest.mark.asyncio
async def test_start_conversation_stream_forwards_extra_headers(stream, registry, stop):
    response = await start_conversation_stream(
        stream,
        registry,
        stop,
        "conv-4",
        "stream-4",
        fast_producer,
        extra_headers={"x-vercel-ai-ui-message-stream": "v1"},
    )
    assert response.headers["x-vercel-ai-ui-message-stream"] == "v1"
