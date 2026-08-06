from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any


async def from_langchain_events(
    events: AsyncIterator[dict[str, Any]],
) -> AsyncIterator[str]:
    async for event in events:
        if event.get("event") != "on_chat_model_stream":
            continue
        chunk = event.get("data", {}).get("chunk")
        content = getattr(chunk, "content", None)
        if content:
            yield content
