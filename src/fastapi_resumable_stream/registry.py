from __future__ import annotations

from redis.asyncio import Redis


class ActiveStreamRegistry:
    def __init__(
        self, redis: Redis, *, prefix: str = "fastapi-resumable-stream"
    ) -> None:
        self._redis = redis
        self._prefix = prefix

    def _key(self, conversation_id: str) -> str:
        return f"{self._prefix}:active:{conversation_id}"

    async def set_active(
        self,
        conversation_id: str,
        stream_id: str,
        *,
        ttl: int = 3600,
    ) -> None:
        await self._redis.set(self._key(conversation_id), stream_id, ex=ttl)

    async def get_active(self, conversation_id: str) -> str | None:
        value = await self._redis.get(self._key(conversation_id))
        if value is None:
            return None
        return value.decode() if isinstance(value, bytes) else str(value)

    async def clear(self, conversation_id: str) -> None:
        await self._redis.delete(self._key(conversation_id))
