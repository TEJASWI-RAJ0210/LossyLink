"""Asyncio selector loop that advances virtual time to pending timers."""

import asyncio
import heapq
from collections.abc import Coroutine
from typing import Any, TypeVar, cast

_Result = TypeVar("_Result")


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    """A selector loop that skips wall time while awaiting scheduled callbacks."""

    def __init__(self) -> None:
        super().__init__()
        self._vtime = 0.0
        # Virtual deadlines need not inherit the host clock's coarse resolution.
        self._clock_resolution = 1e-9

    def time(self) -> float:
        return self._vtime

    def _run_once(self) -> None:
        loop_state = cast(Any, self)
        scheduled = loop_state._scheduled
        while scheduled and scheduled[0].cancelled():
            cancelled_handle = heapq.heappop(scheduled)
            cancelled_handle._scheduled = False
            loop_state._timer_cancelled_count = max(
                0, loop_state._timer_cancelled_count - 1
            )
        if not loop_state._ready and scheduled:
            self._vtime = max(self._vtime, scheduled[0]._when)
        cast(Any, super())._run_once()


def run(coro: Coroutine[Any, Any, _Result]) -> _Result:
    """Run one coroutine to completion on a fresh virtual-time selector loop."""
    loop = VirtualTimeLoop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
