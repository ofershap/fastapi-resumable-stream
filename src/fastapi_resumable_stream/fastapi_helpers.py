from __future__ import annotations

from collections.abc import AsyncIterator, Callable

from fastapi_resumable_stream.context import ResumableStream
from fastapi_resumable_stream.registry import ActiveStreamRegistry
from fastapi_resumable_stream.stop import StopController

try:
    from fastapi.responses import StreamingResponse
except ImportError:  # pragma: no cover
    StreamingResponse = None  # type: ignore[misc, assignment]


def streaming_response(
    iterator: AsyncIterator[str],
    *,
    extra_headers: dict[str, str] | None = None,
) -> StreamingResponse:
    if StreamingResponse is None:
        raise ImportError(
            "fastapi is required for streaming_response. "
            "Install with: pip install fastapi-resumable-stream[fastapi]"
        )
    headers = {
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }
    if extra_headers:
        headers.update(extra_headers)
    return StreamingResponse(iterator, media_type="text/event-stream", headers=headers)


async def start_conversation_stream(
    ctx: ResumableStream,
    registry: ActiveStreamRegistry,
    stop: StopController,
    conversation_id: str,
    stream_id: str,
    producer: Callable[[], AsyncIterator[str]],
    *,
    extra_headers: dict[str, str] | None = None,
) -> StreamingResponse:
    await stop.clear(stream_id)
    await registry.set_active(conversation_id, stream_id)
    return streaming_response(
        await ctx.start(stream_id, producer), extra_headers=extra_headers
    )


async def resume_conversation_stream(
    ctx: ResumableStream,
    registry: ActiveStreamRegistry,
    conversation_id: str,
    *,
    after: int = 0,
) -> AsyncIterator[str] | None:
    stream_id = await registry.get_active(conversation_id)
    if stream_id is None:
        return None
    return await ctx.resume(stream_id, after=after)


async def stop_conversation_stream(
    registry: ActiveStreamRegistry,
    stop: StopController,
    conversation_id: str,
) -> bool:
    stream_id = await registry.get_active(conversation_id)
    if stream_id is None:
        return False
    await stop.request_stop(stream_id)
    return True
