"""Tests for the custom selector loop's virtual-time behavior."""

import asyncio
import time

import pytest

from lossylink.emulator.virtual_loop import VirtualTimeLoop, run


def test_virtual_sleep_advances_without_waiting_in_real_time() -> None:
    async def scenario() -> tuple[float, float]:
        loop = asyncio.get_running_loop()
        start = loop.time()
        await asyncio.sleep(1000)
        return start, loop.time()

    started = time.perf_counter()
    start, end = run(scenario())
    assert end - start == pytest.approx(1000.0)
    assert time.perf_counter() - started < 1.0


def test_wait_for_timeout_uses_virtual_time() -> None:
    async def scenario() -> float:
        start = asyncio.get_running_loop().time()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.Event().wait(), timeout=25.0)
        return asyncio.get_running_loop().time() - start

    assert run(scenario()) == pytest.approx(25.0)


def test_sleepers_wake_in_deadline_order() -> None:
    async def scenario() -> list[str]:
        order: list[str] = []

        async def sleeper(name: str, delay: float) -> None:
            await asyncio.sleep(delay)
            order.append(name)

        await asyncio.gather(
            sleeper("later", 5.0),
            sleeper("first", 1.0),
            sleeper("middle", 3.0),
        )
        return order

    assert run(scenario()) == ["first", "middle", "later"]


def test_nearby_timers_do_not_fire_early() -> None:
    async def scenario() -> list[float]:
        loop = asyncio.get_running_loop()
        observed: list[float] = []
        loop.call_later(0.010, lambda: observed.append(loop.time()))
        await asyncio.sleep(0.001)
        assert observed == []
        await asyncio.sleep(0.020)
        return observed

    assert run(scenario()) == pytest.approx([0.010])


def test_cancelled_timer_does_not_hide_the_next_live_timer() -> None:
    async def scenario() -> float:
        loop = asyncio.get_running_loop()
        cancelled = loop.call_later(1.0, lambda: None)
        cancelled.cancel()
        await asyncio.sleep(2.0)
        return loop.time()

    assert run(scenario()) == pytest.approx(2.0)


def test_loop_explicitly_uses_selector_event_loop() -> None:
    loop = VirtualTimeLoop()
    try:
        assert isinstance(loop, asyncio.SelectorEventLoop)
    finally:
        loop.close()
