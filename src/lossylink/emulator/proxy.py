"""Real-time UDP proxy that applies the shared directional link model."""

from __future__ import annotations

import asyncio
import ctypes
import logging
import random
import socket
import sys
from typing import Any

from lossylink.emulator.link import LinkConfig, LinkModel
from lossylink.transport.base import Addr

logger = logging.getLogger(__name__)


class UdpProxy(asyncio.DatagramProtocol):
    """Forward one UDP client's traffic through two seeded link models."""

    def __init__(
        self,
        target: Addr,
        cfg_fwd: LinkConfig,
        cfg_rev: LinkConfig,
        seed: int,
    ) -> None:
        self._target = target
        self._fwd = LinkModel(cfg_fwd, random.Random(f"{seed}:fwd"))
        self._rev = LinkModel(cfg_rev, random.Random(f"{seed}:rev"))
        self._transport: asyncio.DatagramTransport | None = None
        self._local_addr: Addr | None = None
        self._client: Addr | None = None
        self._winmm: Any | None = None
        self._packets_dropped = 0
        self._packets_forwarded = 0

    @classmethod
    async def bind(
        cls,
        local_addr: Addr,
        target: Addr,
        cfg_fwd: LinkConfig,
        cfg_rev: LinkConfig,
        seed: int,
    ) -> UdpProxy:
        """Bind the proxy socket and return its protocol instance."""
        proxy = cls(target, cfg_fwd, cfg_rev, seed)
        proxy._begin_timer_resolution()
        try:
            addresses = await asyncio.get_running_loop().getaddrinfo(
                target[0],
                target[1],
                family=socket.AF_INET,
                type=socket.SOCK_DGRAM,
            )
            if not addresses:
                raise OSError(f"could not resolve UDP target: {target[0]}")
            target_sockaddr = addresses[0][4]
            proxy._target = (str(target_sockaddr[0]), int(target_sockaddr[1]))
            transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
                lambda: proxy,
                local_addr=local_addr,
                family=socket.AF_INET,
            )
        except BaseException:
            proxy._end_timer_resolution()
            raise
        proxy._transport = transport
        bound = transport.get_extra_info("sockname")
        proxy._local_addr = (str(bound[0]), int(bound[1]))
        return proxy

    @property
    def local_addr(self) -> Addr:
        """Return the bound listening address."""
        if self._local_addr is None:
            raise RuntimeError("UDP proxy is not bound")
        return self._local_addr

    @property
    def packets_dropped(self) -> int:
        return self._packets_dropped

    @property
    def packets_forwarded(self) -> int:
        return self._packets_forwarded

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        source = (str(addr[0]), int(addr[1]))
        loop = asyncio.get_running_loop()
        now = loop.time()

        if source == self._target:
            if self._client is None:
                return
            link = self._rev
            destination = self._client
        else:
            if self._client is None:
                self._client = source
            elif source != self._client:
                logger.warning("Ignoring UDP datagram from unexpected client %s", source)
                return
            link = self._fwd
            destination = self._target

        delivery_times = link.transmit(len(data), now)
        if not delivery_times:
            self._packets_dropped += 1
            return
        self._packets_forwarded += 1
        for delivery_time in delivery_times:
            delay = max(0.0, delivery_time - loop.time())
            loop.call_later(delay, self._send, bytes(data), destination)

    def error_received(self, exc: Exception) -> None:
        logger.warning("UDP proxy socket error: %s", exc)

    def connection_lost(self, exc: Exception | None) -> None:
        self._transport = None
        if exc is not None:
            logger.warning("UDP proxy closed with an error: %s", exc)
        self._end_timer_resolution()

    def close(self) -> None:
        """Close the socket and restore Windows timer resolution."""
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        self._end_timer_resolution()

    def _send(self, data: bytes, destination: Addr) -> None:
        if self._transport is not None:
            self._transport.sendto(data, destination)

    def _begin_timer_resolution(self) -> None:
        if sys.platform != "win32":
            return
        try:
            winmm = ctypes.windll.winmm
            if winmm.timeBeginPeriod(1) == 0:
                self._winmm = winmm
            else:
                logger.warning("Could not request 1 ms Windows timer resolution")
        except (AttributeError, OSError) as error:
            logger.warning("Could not request Windows timer resolution: %s", error)

    def _end_timer_resolution(self) -> None:
        if self._winmm is None:
            return
        try:
            self._winmm.timeEndPeriod(1)
        except OSError as error:
            logger.warning("Could not restore Windows timer resolution: %s", error)
        finally:
            self._winmm = None


async def run_proxy(
    listen: Addr,
    target: Addr,
    cfg_fwd: LinkConfig,
    cfg_rev: LinkConfig,
    seed: int,
) -> None:
    """Run a UDP proxy until the caller cancels the task or interrupts it."""
    proxy = await UdpProxy.bind(listen, target, cfg_fwd, cfg_rev, seed)
    print(f"UDP proxy listening on {proxy.local_addr}, forwarding to {target}")
    try:
        await asyncio.Event().wait()
    finally:
        proxy.close()
