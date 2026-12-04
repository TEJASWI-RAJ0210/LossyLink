"""Asyncio UDP endpoint with an optional seeded incoming-drop filter."""

import asyncio
import logging
import random
import socket

logger = logging.getLogger(__name__)

_SOCKET_BUFFER_SIZE = 4 * 1024 * 1024
_WIN_UDP_RESET = 10054
Address = tuple[str, int]
Datagram = tuple[bytes, Address]


class DropFilter:
    """Drop incoming datagrams using a reproducible random sequence."""

    def __init__(self, drop_rate: float, seed: int | None = None) -> None:
        if not 0.0 <= drop_rate <= 1.0:
            raise ValueError("drop_rate must be between 0.0 and 1.0")
        self.drop_rate = drop_rate
        self._rng = random.Random(seed)

    def should_drop(self) -> bool:
        """Return whether the next incoming datagram should be dropped."""
        return self._rng.random() < self.drop_rate


class UdpEndpoint(asyncio.DatagramProtocol):
    """An asyncio UDP socket with queued receive and optional packet dropping."""

    def __init__(self, drop_filter: DropFilter | None = None) -> None:
        self._drop_filter = drop_filter
        self._queue: asyncio.Queue[Datagram | None] = asyncio.Queue()
        self._transport: asyncio.DatagramTransport | None = None
        self._closed = False
        self._local_addr: Address | None = None

    @classmethod
    async def bind(
        cls,
        local_addr: Address = ("0.0.0.0", 0),
        *,
        drop_rate: float = 0.0,
        seed: int | None = None,
    ) -> "UdpEndpoint":
        """Bind an endpoint and request 4 MiB receive and send buffers."""
        if not 0.0 <= drop_rate <= 1.0:
            raise ValueError("drop_rate must be between 0.0 and 1.0")
        drop_filter = DropFilter(drop_rate, seed) if drop_rate > 0.0 else None
        endpoint = cls(drop_filter)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setblocking(False)
            cls._set_socket_buffer(sock, socket.SO_RCVBUF, "SO_RCVBUF")
            cls._set_socket_buffer(sock, socket.SO_SNDBUF, "SO_SNDBUF")
            sock.bind(local_addr)
            loop = asyncio.get_running_loop()
            transport, _ = await loop.create_datagram_endpoint(lambda: endpoint, sock=sock)
            endpoint._transport = transport
            bound_addr = transport.get_extra_info("sockname")
            endpoint._local_addr = (str(bound_addr[0]), int(bound_addr[1]))
            return endpoint
        except BaseException:
            sock.close()
            raise

    @staticmethod
    def _set_socket_buffer(sock: socket.socket, option: int, name: str) -> None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, option, _SOCKET_BUFFER_SIZE)
            actual_size = sock.getsockopt(socket.SOL_SOCKET, option)
            if actual_size < _SOCKET_BUFFER_SIZE:
                logger.warning(
                    "UDP %s is %d bytes, below the requested %d bytes",
                    name,
                    actual_size,
                    _SOCKET_BUFFER_SIZE,
                )
            else:
                logger.info("UDP %s set to %d bytes", name, actual_size)
        except OSError as error:
            logger.warning("Could not set or read UDP %s: %s", name, error)

    @property
    def local_addr(self) -> Address:
        """Return the bound local IPv4 address and port."""
        if self._local_addr is None:
            raise RuntimeError("UDP endpoint has not been bound")
        return self._local_addr

    async def send(self, data: bytes, addr: Address) -> None:
        """Send one datagram to the given IPv4 address and port."""
        if self._closed or self._transport is None:
            raise RuntimeError("UDP endpoint is closed")
        self._transport.sendto(data, addr)

    async def recv(self, timeout: float | None = None) -> Datagram | None:
        """Receive the next datagram, or return ``None`` on timeout or close."""
        if self._closed and self._queue.empty():
            return None
        if timeout is None:
            return await self._queue.get()
        if timeout < 0.0:
            raise ValueError("timeout cannot be negative")
        try:
            return await asyncio.wait_for(self._queue.get(), timeout)
        except TimeoutError:
            return None

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        if self._closed:
            return
        if self._drop_filter is not None and self._drop_filter.should_drop():
            logger.debug("Dropped incoming UDP datagram from %s", addr)
            return
        self._queue.put_nowait((data, (str(addr[0]), int(addr[1]))))

    def error_received(self, exc: Exception) -> None:
        # Windows can report this when a prior datagram reached a closed UDP port.
        if isinstance(exc, ConnectionResetError) or getattr(exc, "winerror", None) == _WIN_UDP_RESET:
            logger.debug("Ignoring UDP connection reset: %s", exc)
            return
        logger.warning("UDP transport error: %s", exc)

    def connection_lost(self, exc: Exception | None) -> None:
        self._closed = True
        if exc is not None:
            logger.warning("UDP connection closed with an error: %s", exc)
        self._queue.put_nowait(None)

    def close(self) -> None:
        """Close the UDP socket and wake any pending receive call."""
        if self._closed:
            return
        self._closed = True
        self._queue.put_nowait(None)
        if self._transport is not None:
            self._transport.close()
