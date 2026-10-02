import pytest

from torflake.config import parse_byte_count
from torflake.proxy import RateLimit, client_ip
from torflake.snowflake import relay_allowed

SDP = """v=0
c=IN IP4 0.0.0.0
a=candidate:1 1 udp 2122260223 192.168.1.5 50000 typ host
a=candidate:2 1 udp 1686052607 100.64.0.1 50001 typ srflx
a=candidate:3 1 udp 1686052607 8.8.8.8 50002 typ srflx
"""


def test_client_ip_skips_private_addresses():
    assert client_ip(SDP) == "8.8.8.8"
    assert client_ip("c=IN IP6 2001:4860::1\n") == "2001:4860::1"
    assert client_ip("c=IN IP4 10.0.0.1\n") is None


@pytest.mark.parametrize(
    ("url", "pattern", "allowed"),
    [
        ("wss://snowflake.torproject.net/", "snowflake.torproject.net", True),
        ("wss://01.snowflake.torproject.net/", "snowflake.torproject.net", True),
        ("wss://01.snowflake.torproject.net/", "^snowflake.torproject.net", False),
        ("ws://snowflake.torproject.net/", "snowflake.torproject.net", False),
        ("wss://evil.net/", "snowflake.torproject.net", False),
    ],
)
def test_relay_allowed(url, pattern, allowed):
    assert relay_allowed(url, pattern) is allowed


def test_parse_byte_count():
    assert parse_byte_count("100") == 100
    assert parse_byte_count("1.5k") == 1536
    assert parse_byte_count("2M") == 2 * 1024**2
    with pytest.raises(ValueError):
        parse_byte_count("10x")


async def test_rate_limit_sleeps_when_exceeded(monkeypatch):
    delays = []

    async def fake_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr("asyncio.sleep", fake_sleep)
    limit = RateLimit(rate=100, history=1)
    await limit.consume(50)
    assert delays == []
    await limit.consume(100)
    assert delays and delays[0] == pytest.approx(0.5, abs=0.01)
