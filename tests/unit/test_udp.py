"""Tests for the UDP endpoint and monotonic clock."""

import asyncio

import pytest

from lossylink.transport.clock import RealClock
from lossylink.transport.udp import DropFilter, UdpEndpoint


@pytest.mark.asyncio
async def test_loopback_endpoints_exchange_datagrams() -> None:
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    try:
        await sender.send(b"hello", receiver.local_addr)
        result = await receiver.recv(timeout=1.0)
        assert result is not None
        assert result[0] == b"hello"
        assert result[1] == sender.local_addr
    finally:
        sender.close()
        receiver.close()


@pytest.mark.asyncio
async def test_drop_filter_pattern_repeats_for_same_seed() -> None:
    async def receive_pattern() -> list[int]:
        sender = await UdpEndpoint.bind(("127.0.0.1", 0))
        receiver = await UdpEndpoint.bind(("127.0.0.1", 0), drop_rate=0.5, seed=1)
        try:
            for number in range(40):
                await sender.send(number.to_bytes(1, "big"), receiver.local_addr)

            received: list[int] = []
            while True:
                datagram = await receiver.recv(timeout=0.05)
                if datagram is None:
                    return received
                received.append(datagram[0][0])
        finally:
            sender.close()
            receiver.close()

    assert await receive_pattern() == await receive_pattern()


@pytest.mark.asyncio
async def test_close_wakes_waiting_receiver() -> None:
    endpoint = await UdpEndpoint.bind(("127.0.0.1", 0))
    pending_receive = asyncio.create_task(endpoint.recv())
    endpoint.close()
    assert await asyncio.wait_for(pending_receive, timeout=1.0) is None


def test_drop_filter_validates_rate() -> None:
    with pytest.raises(ValueError):
        DropFilter(1.1)


def test_real_clock_is_monotonic() -> None:
    clock = RealClock()
    first = clock.now()
    second = clock.now()
    assert second >= first
