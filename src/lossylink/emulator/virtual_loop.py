"""Selector event loop that fast-forwards when only timers are pending."""

from __future__ import annotations

import asyncio
import concurrent.futures
import selectors
from collections.abc import Callable, Mapping
from typing import Any, TypeVar, TypeVarTuple, Unpack

_Ts = TypeVarTuple("_Ts")
_T = TypeVar("_T")


class _FastForwardSelector(selectors.BaseSelector):
    """Delegate I/O polling while advancing virtual time instead of waiting."""

    def __init__(self, delegate: selectors.BaseSelector, loop: VirtualTimeLoop) -> None:
        self._delegate = delegate
        self._loop = loop

    def register(
        self, fileobj: Any, events: int, data: Any = None
    ) -> selectors.SelectorKey:
        return self._delegate.register(fileobj, events, data)

    def unregister(self, fileobj: Any) -> selectors.SelectorKey:
        return self._delegate.unregister(fileobj)

    def modify(self, fileobj: Any, events: int, data: Any = None) -> selectors.SelectorKey:
        return self._delegate.modify(fileobj, events, data)

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        if timeout is not None and timeout > 0.0:
            if self._loop._pending_executor_calls:
                # File operations still run on real worker threads; wait for their
                # completion signal without allowing protocol timers to run ahead.
                return self._delegate.select(min(timeout, 0.01))
            self._loop.advance(timeout)
        return self._delegate.select(0.0)

    def get_map(self) -> Mapping[Any, selectors.SelectorKey]:
        return self._delegate.get_map()

    def close(self) -> None:
        self._delegate.close()


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    """An asyncio selector loop whose scheduled waits advance virtual time."""

    _selector: selectors.BaseSelector

    def __init__(self) -> None:
        self._virtual_time = 0.0
        self._pending_executor_calls = 0
        super().__init__()
        self._selector = _FastForwardSelector(self._selector, self)

    def run_in_executor(
        self,
        executor: concurrent.futures.Executor | None,
        func: Callable[[Unpack[_Ts]], _T],
        *args: *_Ts,
    ) -> asyncio.Future[_T]:
        """Pause simulated time while real executor work is outstanding."""
        self._pending_executor_calls += 1

        def invoke() -> _T:
            return func(*args)

        try:
            future = super().run_in_executor(executor, invoke)
            future.add_done_callback(lambda _: self._executor_call_finished())
            return future
        except BaseException:
            self._executor_call_finished()
            raise

    def _executor_call_finished(self) -> None:
        self._pending_executor_calls -= 1

    def time(self) -> float:
        """Return virtual monotonic time for timers and protocol clocks."""
        return self._virtual_time

    def advance(self, seconds: float) -> None:
        """Advance time by a finite, non-negative interval."""
        if seconds < 0.0:
            raise ValueError("virtual time cannot move backwards")
        self._virtual_time += seconds
