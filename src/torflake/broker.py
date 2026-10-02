import asyncio
import json
from dataclasses import dataclass

import aiohttp
from aiortc import RTCPeerConnection, RTCSessionDescription

from torflake.config import Config

BROKER_TIMEOUT = aiohttp.ClientTimeout(total=60)
PROBE_TIMEOUT = aiohttp.ClientTimeout(total=30)


def to_json(description: RTCSessionDescription) -> str:
    return json.dumps({"type": description.type, "sdp": description.sdp})


def from_json(text: str) -> RTCSessionDescription:
    return RTCSessionDescription(**json.loads(text))


@dataclass
class Broker:
    config: Config
    session: aiohttp.ClientSession

    async def post(self, url: str, payload: dict, timeout=BROKER_TIMEOUT) -> dict:
        async with self.session.post(url, json=payload, timeout=timeout) as response:
            response.raise_for_status()
            return await response.json(content_type=None)

    async def poll(self, sid: str, clients: int, nat_type: str) -> dict:
        payload = {
            "Version": "1.3",
            "Sid": sid,
            "Type": self.config.proxy_type,
            "NAT": nat_type,
            "Clients": clients // 8 * 8,
            "AcceptedRelayPattern": self.config.relay_pattern,
        }
        return await self.post(self.config.broker_url + "proxy", payload)

    async def answer(self, sid: str, answer: RTCSessionDescription) -> None:
        payload = {"Version": "1.0", "Sid": sid, "Answer": to_json(answer)}
        await self.post(self.config.broker_url + "answer", payload)

    async def probe_nat_type(self) -> str:
        connection = RTCPeerConnection(self.config.ice_configuration())
        opened = asyncio.Event()
        connection.createDataChannel("NAT test").on("open", opened.set)
        try:
            await connection.setLocalDescription(await connection.createOffer())
            offer = to_json(connection.localDescription)
            payload = {"Status": "client match", "Offer": offer}
            response = await self.post(self.config.probe_url, payload, PROBE_TIMEOUT)
            await connection.setRemoteDescription(from_json(response["Answer"]))
            connected = await wait_event(opened, self.config.datachannel_timeout)
            return "unrestricted" if connected else "restricted"
        finally:
            await connection.close()


async def wait_event(event: asyncio.Event, timeout: float) -> bool:
    try:
        await asyncio.wait_for(event.wait(), timeout)
        return True
    except TimeoutError:
        return False
