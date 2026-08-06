import fakeredis.aioredis
import pytest

from fastapi_resumable_stream import (
    ActiveStreamRegistry,
    ResumableStream,
    StopController,
)


@pytest.fixture
async def redis():
    client = fakeredis.aioredis.FakeRedis()
    yield client
    await client.aclose()


@pytest.fixture
def stream(redis):
    return ResumableStream(redis, poll_interval=0.01)


@pytest.fixture
def registry(redis):
    return ActiveStreamRegistry(redis)


@pytest.fixture
def stop(redis):
    return StopController(redis)
