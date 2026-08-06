from __future__ import annotations

from collections.abc import AsyncIterable, AsyncIterator
from typing import Any


async def from_crewai_stream(streaming: AsyncIterable[Any]) -> AsyncIterator[str]:
    async for chunk in streaming:
        content = getattr(chunk, "content", None)
        if content:
            yield content
