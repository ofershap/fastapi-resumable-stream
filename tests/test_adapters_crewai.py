from types import SimpleNamespace

import pytest

from fastapi_resumable_stream.adapters import from_crewai_stream


async def fake_crew_streaming_output():
    yield SimpleNamespace(content="Researching")
    yield SimpleNamespace(content="")
    yield SimpleNamespace(content=" topic...")


@pytest.mark.asyncio
async def test_extracts_content_from_each_chunk():
    chunks = [c async for c in from_crewai_stream(fake_crew_streaming_output())]
    assert chunks == ["Researching", " topic..."]


@pytest.mark.asyncio
async def test_skips_chunks_without_content_attribute():
    async def stream_with_bare_objects():
        yield object()
        yield SimpleNamespace(content="ok")

    chunks = [c async for c in from_crewai_stream(stream_with_bare_objects())]
    assert chunks == ["ok"]


@pytest.mark.asyncio
async def test_resumable_stream_can_buffer_crewai_output(stream):
    agen = await stream.start(
        "crew-1", lambda: from_crewai_stream(fake_crew_streaming_output())
    )
    assert [c async for c in agen] == ["Researching", " topic..."]
