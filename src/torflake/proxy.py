import asyncio
import ipaddress
import logging
import re
import time
from dataclasses import dataclass, field

import aiohttp
from aiortc import RTCDataChannel, RTCPeerConnection, RTCSessionDescription
from yarl import URL

from torflake.broker import wait_event
from torflake.config import Config

logger = logging.getLogger(__name__)

SDP_ADDRESS = re.compile(
    r"^(?:a=candidate:\S+ \d+ udp \d+|c=IN IP[46]) ([0-9a-f:.]+)",
    re.MULTILINE | re.IGNORECASE,
)


def is_global(address: str) -> bool:
    try:
        return ipaddress.ip_address(address).is_global
    except ValueError:
        return False


def client_ip(sdp: str) -> str | None:
    return next(filter(is_global, SDP_ADDRESS.findall(sdp)), None)


@dataclass
class RateLimit:
    rate: float
    history: float
    amount: float = 0.0
    updated: float = field(default_factory=time.monotonic)

    async def consume(self, size: int) -> None:
        now = time.monotonic()
        self.amount = max(0.0, self.amount - (now - self.updated) * self.rate) + size
        self.updated = now
        if (excess := self.amount - self.rate * self.history) > 0:
            await asyncio.sleep(excess / self.rate)


@dataclass(eq=False)
class ProxyPair:
    sid: str
    config: Config
    session: aiohttp.ClientSession
    rate_limit: RateLimit | None
    channel: RTCDataChannel | None = None
    opened: asyncio.Event = field(default_factory=asyncio.Event)
    messages: asyncio.Queue = field(default_factory=asyncio.Queue)

    def __post_init__(self):
        self.connection = RTCPeerConnection(self.config.ice_configuration())
        self.connection.on("datachannel", self.on_datachannel)

    def on_datachannel(self, channel: RTCDataChannel):
        self.channel = channel
        channel.on("message", self.messages.put_nowait)
        channel.on("close", lambda: self.messages.put_nowait(None))
        self.opened.set()

    async def answer(self, offer: RTCSessionDescription) -> RTCSessionDescription:
        if offer.type != "offer":
            raise ValueError(f"expected offer, got {offer.type}")
        await self.connection.setRemoteDescription(offer)
        await self.connection.addIceCandidate(None)
        await self.connection.setLocalDescription(await self.connection.createAnswer())
        return self.connection.localDescription

    async def wait_for_client(self) -> bool:
        return await wait_event(self.opened, self.config.datachannel_timeout)

    async def relay(self, relay_url: str, address: str | None) -> None:
        url = URL(relay_url).update_query(client_ip=address) if address else relay_url
        connect = self.session.ws_connect(url)
        websocket = await asyncio.wait_for(connect, self.config.relay_timeout)
        logger.info("%s relay connected", self.sid)
        async with websocket:
            await first_completed(
                self.client_to_relay(websocket), self.relay_to_client(websocket)
            )

    async def client_to_relay(self, websocket: aiohttp.ClientWebSocketResponse) -> None:
        while True:
            try:
                message = await asyncio.wait_for(
                    self.messages.get(), self.config.message_timeout
                )
            except TimeoutError:
                logger.info("%s closing stale connection", self.sid)
                return
            if message is None:
                return
            await self.throttle(len(message))
            await websocket.send_bytes(message)

    async def relay_to_client(self, websocket: aiohttp.ClientWebSocketResponse) -> None:
        async for message in websocket:
            if message.type != aiohttp.WSMsgType.BINARY:
                continue
            await self.throttle(len(message.data))
            while self.channel.bufferedAmount > self.config.max_buffer:
                await asyncio.sleep(0.1)
            self.channel.send(message.data)

    async def throttle(self, size: int) -> None:
        if self.rate_limit:
            await self.rate_limit.consume(size)

    async def close(self) -> None:
        await self.connection.close()


async def first_completed(*coroutines) -> None:
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    for task in done:
        if error := task.exception():
            raise error
