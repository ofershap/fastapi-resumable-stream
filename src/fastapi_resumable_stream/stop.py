from __future__ import annotations

from redis.asyncio import Redis


class StopController:
    def __init__(
        self, redis: Redis, *, prefix: str = "fastapi-resumable-stream"
    ) -> None:
        self._redis = redis
        self._prefix = prefix

    def _key(self, stream_id: str) -> str:
        return f"{self._prefix}:stop:{stream_id}"

    async def request_stop(self, stream_id: str, *, ttl: int = 3600) -> None:
        await self._redis.set(self._key(stream_id), "1", ex=ttl)

    async def is_stopped(self, stream_id: str) -> bool:
        return await self._redis.get(self._key(stream_id)) is not None

    async def clear(self, stream_id: str) -> None:
        await self._redis.delete(self._key(stream_id))
