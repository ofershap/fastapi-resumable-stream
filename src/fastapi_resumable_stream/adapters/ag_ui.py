from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def to_ag_ui_text_message(
    tokens: AsyncIterator[str],
    *,
    message_id: str | None = None,
    role: str = "assistant",
) -> AsyncIterator[str]:
    mid = message_id or f"msg_{uuid.uuid4().hex}"
    yield _sse({"type": "TEXT_MESSAGE_START", "messageId": mid, "role": role})
    async for token in tokens:
        yield _sse({"type": "TEXT_MESSAGE_CONTENT", "messageId": mid, "delta": token})
    yield _sse({"type": "TEXT_MESSAGE_END", "messageId": mid})
