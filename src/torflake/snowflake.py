import asyncio
import logging
import secrets
from dataclasses import dataclass, field
from urllib.parse import urlparse

import aiohttp

from torflake.broker import Broker, from_json
from torflake.config import Config
from torflake.proxy import ProxyPair, RateLimit, client_ip

logger = logging.getLogger(__name__)


def relay_allowed(url: str, pattern: str) -> bool:
    parsed = urlparse(url)
    host = parsed.hostname or ""
    if parsed.scheme != "wss":
        return False
    if pattern.startswith("^"):
        return host == pattern[1:]
    return host.endswith(pattern)


@dataclass
class Snowflake:
    config: Config
    session: aiohttp.ClientSession
    nat_type: str = "unknown"
    max_clients: int = 1
    nat_failures: int = 0
    clients: int = 0
    pairs: set[ProxyPair] = field(default_factory=set)
    tasks: set[asyncio.Task] = field(default_factory=set)

    def __post_init__(self):
        self.broker = Broker(self.config, self.session)
        rate, history = self.config.rate_limit, self.config.rate_limit_history
        self.rate_limit = RateLimit(rate, history) if rate else None

    async def run(self) -> None:
        async with self.session.ws_connect(self.config.relay_url):
            logger.info("relay %s reachable", self.config.relay_url)
        self.spawn(self.check_nat_periodically())
        interval = self.config.poll_interval
        while True:
            if len(self.pairs) < self.max_clients:
                interval = await self.poll() or interval
            await asyncio.sleep(interval)

    async def poll(self) -> float | None:
        sid = secrets.token_urlsafe(8)
        logger.debug("polling broker as %s", sid)
        try:
            response = await self.broker.poll(sid, len(self.pairs), self.nat_type)
        except (aiohttp.ClientError, TimeoutError) as error:
            logger.warning("broker poll failed: %r", error)
            return None
        match response.get("Status"):
            case "client match":
                pair = ProxyPair(sid, self.config, self.session, self.rate_limit)
                self.spawn(self.serve(pair, response))
            case status:
                logger.debug("no client: %s", status)
        if (next_poll := response.get("NextPoll")) is None:
            return None
        return max(self.config.minimum_poll_interval, next_poll / 1000)

    async def serve(self, pair: ProxyPair, response: dict) -> None:
        self.pairs.add(pair)
        try:
            await self.connect(pair, response)
        except Exception as error:
            logger.warning("%s failed: %r", pair.sid, error)
        finally:
            self.pairs.discard(pair)
            await pair.close()

    async def connect(self, pair: ProxyPair, response: dict) -> None:
        relay_url = response.get("RelayURL") or self.config.relay_url
        if not relay_allowed(relay_url, self.config.relay_pattern):
            raise ValueError(f"relay not allowed: {relay_url}")
        offer = from_json(response["Offer"])
        await self.broker.answer(pair.sid, await pair.answer(offer))
        connected = await pair.wait_for_client()
        self.record_result(connected, response.get("NAT"))
        if not connected:
            return
        self.clients += 1
        logger.info("%s client connected, serving %d", pair.sid, self.clients)
        try:
            await pair.relay(relay_url, client_ip(offer.sdp))
        finally:
            self.clients -= 1
            logger.info("%s client disconnected, serving %d", pair.sid, self.clients)

    def record_result(self, connected: bool, client_nat: str | None) -> None:
        if connected:
            self.nat_failures = 0
            self.max_clients = 2 if self.nat_type == "unrestricted" else 1
            return
        logger.info("datachannel timed out")
        if client_nat == "restricted":
            self.nat_failures += 1
        if self.nat_failures >= 5:
            self.nat_failures = 0
            self.max_clients = 1
            self.spawn(self.update_nat_type())

    async def update_nat_type(self) -> None:
        try:
            self.nat_type = await self.broker.probe_nat_type()
            logger.info("NAT type: %s", self.nat_type)
        except Exception as error:
            logger.warning("NAT check failed: %r", error)

    async def check_nat_periodically(self) -> None:
        while True:
            await self.update_nat_type()
            await asyncio.sleep(self.config.nat_check_interval)

    def spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
