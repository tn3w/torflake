import re
from dataclasses import dataclass

from aiortc import RTCConfiguration, RTCIceServer

BYTE_UNITS = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}


@dataclass
class Config:
    broker_url: str = "https://snowflake-broker.torproject.net/"
    probe_url: str = "https://snowflake-broker.torproject.net:8443/probe"
    relay_url: str = "wss://snowflake.torproject.net/"
    relay_pattern: str = "snowflake.torproject.net"
    stun_url: str = "stun:stun.l.google.com:19302"
    proxy_type: str = "standalone"
    rate_limit: float | None = None
    rate_limit_history: float = 5.0
    poll_interval: float = 60.0
    minimum_poll_interval: float = 1.0
    nat_check_interval: float = 2 * 24 * 60 * 60
    datachannel_timeout: float = 20.0
    message_timeout: float = 30.0
    relay_timeout: float = 5.0
    max_buffer: int = 10 * 1024 * 1024

    def ice_configuration(self) -> RTCConfiguration:
        return RTCConfiguration(iceServers=[RTCIceServer(urls=self.stun_url)])


def parse_byte_count(text: str) -> float:
    match = re.fullmatch(r"(\d+(?:\.\d*)?)([kmg]?)", text.strip().lower())
    if not match:
        raise ValueError(f"invalid byte count: {text}")
    return float(match[1]) * BYTE_UNITS[match[2]]
