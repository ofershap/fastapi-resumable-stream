import pytest


@pytest.mark.asyncio
async def test_get_active_missing_returns_none(registry):
    assert await registry.get_active("conv-1") is None


@pytest.mark.asyncio
async def test_set_and_get_active(registry):
    await registry.set_active("conv-1", "stream-1")
    assert await registry.get_active("conv-1") == "stream-1"


@pytest.mark.asyncio
async def test_clear_removes_mapping(registry):
    await registry.set_active("conv-1", "stream-1")
    await registry.clear("conv-1")
    assert await registry.get_active("conv-1") is None


@pytest.mark.asyncio
async def test_set_active_overwrites_previous_stream(registry):
    await registry.set_active("conv-1", "stream-1")
    await registry.set_active("conv-1", "stream-2")
    assert await registry.get_active("conv-1") == "stream-2"
