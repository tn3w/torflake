import argparse
import asyncio
import logging
from contextlib import suppress

import aiohttp

from torflake.config import Config, parse_byte_count
from torflake.snowflake import Snowflake


def parse_config() -> tuple[Config, bool]:
    parser = argparse.ArgumentParser(prog="torflake", description="Tor Snowflake proxy")
    parser.add_argument("--broker", default=Config.broker_url, help="broker URL")
    parser.add_argument("--relay", default=Config.relay_url, help="default relay URL")
    parser.add_argument("--relay-pattern", default=Config.relay_pattern)
    parser.add_argument("--stun", default=Config.stun_url, help="STUN server URL")
    parser.add_argument("--rate-limit", type=parse_byte_count, help="bytes/s, e.g. 500k")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    config = Config(
        broker_url=args.broker.rstrip("/") + "/",
        relay_url=args.relay,
        relay_pattern=args.relay_pattern,
        stun_url=args.stun,
        rate_limit=args.rate_limit,
    )
    return config, args.verbose


async def run(config: Config) -> None:
    async with aiohttp.ClientSession() as session:
        await Snowflake(config, session).run()


def main() -> None:
    config, verbose = parse_config()
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    with suppress(KeyboardInterrupt):
        asyncio.run(run(config))


if __name__ == "__main__":
    main()
