import asyncio

import pytest


async def slow_producer(chunks, delay=0.02):
    for chunk in chunks:
        await asyncio.sleep(delay)
        yield chunk


@pytest.mark.asyncio
async def test_start_yields_all_chunks_then_marks_done(stream):
    agen = await stream.start("s1", lambda: slow_producer(["a", "b", "c"], 0))
    received = [c async for c in agen]
    assert received == ["a", "b", "c"]
    assert await stream.status("s1") == "done"


@pytest.mark.asyncio
async def test_status_missing_before_start(stream):
    assert await stream.status("never-started") == "missing"


@pytest.mark.asyncio
async def test_resume_on_missing_stream_returns_none(stream):
    assert await stream.resume("nope") is None


@pytest.mark.asyncio
async def test_resume_after_done_replays_from_after(stream):
    agen = await stream.start("s2", lambda: slow_producer(["a", "b", "c"], 0))
    async for _ in agen:
        pass
    resumed = await stream.resume("s2", after=1)
    assert resumed is not None
    assert [c async for c in resumed] == ["b", "c"]


@pytest.mark.asyncio
async def test_consumer_disconnect_then_resume_gets_remaining(stream):
    received = []
    agen = await stream.start("s3", lambda: slow_producer(["a", "b", "c", "d"], 0.03))
    async for chunk in agen:
        received.append(chunk)
        if len(received) == 2:
            await agen.aclose()
            break

    await asyncio.sleep(0.3)

    resumed = await stream.resume("s3", after=len(received))
    assert resumed is not None
    remaining = [c async for c in resumed]
    assert received + remaining == ["a", "b", "c", "d"]
    assert await stream.status("s3") == "done"


@pytest.mark.asyncio
async def test_concurrent_consumers_both_get_all_chunks(stream):
    agen = await stream.start("s5", lambda: slow_producer(["a", "b"], 0.02))
    first = [c async for c in agen]
    resumed = await stream.resume("s5", after=0)
    second = [c async for c in resumed]
    assert first == second == ["a", "b"]
