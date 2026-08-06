import asyncio

import pytest


@pytest.mark.asyncio
async def test_is_stopped_defaults_false(stop):
    assert await stop.is_stopped("x") is False


@pytest.mark.asyncio
async def test_request_stop_sets_flag(stop):
    await stop.request_stop("x")
    assert await stop.is_stopped("x") is True


@pytest.mark.asyncio
async def test_clear_resets_flag(stop):
    await stop.request_stop("x")
    await stop.clear("x")
    assert await stop.is_stopped("x") is False


@pytest.mark.asyncio
async def test_stop_mid_produce_halts_further_chunks(stream, stop):
    async def producer():
        yield "a"
        await asyncio.sleep(0.05)
        yield "b"
        await asyncio.sleep(0.05)
        yield "c"

    received = []
    agen = await stream.start("s-stop", producer)
    async for chunk in agen:
        received.append(chunk)
        if chunk == "a":
            await stop.request_stop("s-stop")

    assert received == ["a"]
    assert await stream.status("s-stop") == "done"


@pytest.mark.asyncio
async def test_stop_closes_producer_generator(stream, stop):
    closed = []

    async def producer():
        try:
            yield "a"
            await asyncio.sleep(0.05)
            yield "b"
        finally:
            closed.append(True)

    agen = await stream.start("s-aclose", producer)
    received = []
    async for chunk in agen:
        received.append(chunk)
        if chunk == "a":
            await stop.request_stop("s-aclose")

    await asyncio.sleep(0.05)
    assert received == ["a"]
    assert closed == [True]
