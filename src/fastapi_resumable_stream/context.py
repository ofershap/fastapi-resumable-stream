from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Literal

from redis.asyncio import Redis

from fastapi_resumable_stream.stop import StopController

Producer = Callable[[], AsyncIterator[str]]
StreamStatus = Literal["missing", "active", "done"]


class ResumableStream:
    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str = "fastapi-resumable-stream",
        ttl: int = 3600,
        poll_interval: float = 0.05,
        stop: StopController | None = None,
    ) -> None:
        self._redis = redis
        self._prefix = prefix
        self._ttl = ttl
        self._poll_interval = poll_interval
        self._stop = stop or StopController(redis, prefix=prefix)
        self._producers: dict[str, asyncio.Task[None]] = {}

    def _state_key(self, stream_id: str) -> str:
        return f"{self._prefix}:state:{stream_id}"

    def _buf_key(self, stream_id: str) -> str:
        return f"{self._prefix}:buf:{stream_id}"

    def _channel(self, stream_id: str) -> str:
        return f"{self._prefix}:pub:{stream_id}"

    async def status(self, stream_id: str) -> StreamStatus:
        raw = await self._redis.get(self._state_key(stream_id))
        if raw is None:
            return "missing"
        value = raw.decode() if isinstance(raw, bytes) else str(raw)
        if value == "DONE":
            return "done"
        return "active"

    async def start(
        self,
        stream_id: str,
        producer: Producer,
    ) -> AsyncIterator[str]:
        current = await self.status(stream_id)
        if current == "missing":
            await self._redis.set(self._state_key(stream_id), "1", ex=self._ttl)
            await self._redis.delete(self._buf_key(stream_id))
            await self._stop.clear(stream_id)
            self._producers[stream_id] = asyncio.create_task(
                self._run_producer(stream_id, producer),
                name=f"fastapi-resumable-stream:{stream_id}",
            )
        stream = await self.resume(stream_id, after=0)
        assert stream is not None
        return stream

    async def resume(
        self,
        stream_id: str,
        *,
        after: int = 0,
    ) -> AsyncIterator[str] | None:
        if await self.status(stream_id) == "missing":
            return None
        return self._consume(stream_id, after=after)

    async def _consume(
        self,
        stream_id: str,
        *,
        after: int,
    ) -> AsyncIterator[str]:
        index = after
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(self._channel(stream_id))
        try:
            while True:
                chunks = await self._redis.lrange(self._buf_key(stream_id), index, -1)
                if chunks:
                    for chunk in chunks:
                        text = (
                            chunk.decode() if isinstance(chunk, bytes) else str(chunk)
                        )
                        yield text
                        index += 1
                    continue

                state = await self.status(stream_id)
                if state == "done":
                    return
                if state == "missing":
                    return

                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=self._poll_interval,
                )
                if message is None:
                    await asyncio.sleep(self._poll_interval)
        finally:
            await pubsub.unsubscribe(self._channel(stream_id))
            await pubsub.aclose()

    async def _run_producer(self, stream_id: str, producer: Producer) -> None:
        state_key = self._state_key(stream_id)
        buf_key = self._buf_key(stream_id)
        channel = self._channel(stream_id)
        agen = producer()
        try:
            async for chunk in agen:
                if await self._stop.is_stopped(stream_id):
                    break
                await self._redis.rpush(buf_key, chunk)
                await self._redis.expire(buf_key, self._ttl)
                await self._redis.expire(state_key, self._ttl)
                await self._redis.publish(channel, "1")
        finally:
            aclose = getattr(agen, "aclose", None)
            if aclose is not None:
                await aclose()
            await self._redis.set(state_key, "DONE", ex=self._ttl)
            await self._redis.expire(buf_key, self._ttl)
            await self._redis.publish(channel, "done")
            self._producers.pop(stream_id, None)

    async def close(self) -> None:
        tasks = list(self._producers.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._producers.clear()
