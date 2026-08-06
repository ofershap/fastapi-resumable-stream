from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator

VERCEL_STREAM_HEADERS = {"x-vercel-ai-ui-message-stream": "v1"}


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def to_vercel_ui_message_stream(
    tokens: AsyncIterator[str],
    *,
    message_id: str | None = None,
    text_id: str | None = None,
) -> AsyncIterator[str]:
    mid = message_id or f"msg_{uuid.uuid4().hex}"
    tid = text_id or f"text_{uuid.uuid4().hex}"
    yield _sse({"type": "start", "messageId": mid})
    yield _sse({"type": "text-start", "id": tid})
    async for token in tokens:
        yield _sse({"type": "text-delta", "id": tid, "delta": token})
    yield _sse({"type": "text-end", "id": tid})
    yield _sse({"type": "finish"})
    yield "data: [DONE]\n\n"
