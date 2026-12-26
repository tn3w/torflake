<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://github.com/tn3w/torflake/releases/download/hero/hero-dark.webp">
    <img src="https://github.com/tn3w/torflake/releases/download/hero/hero-light.webp" alt="Censored user → your snowflake → Tor" width="640">
  </picture>
  <h1>torflake</h1>
  <p>Be a special snowflake. Help people escape surveillance.</p>
</div>

```sh
git clone https://github.com/tn3w/torflake.git && cd torflake
uv run torflake
```

Python port of [snowflake-webext](https://gitlab.torproject.org/tpo/anti-censorship/pluggable-transports/snowflake-webext),
the Tor Snowflake browser-extension proxy. Runs headless: ~400 lines vs ~2700 upstream JS.

```
Tor client ⇄ WebRTC ⇄ torflake ⇄ WebSocket ⇄ Snowflake relay ⇄ Tor
```

## Options

```sh
uv run torflake --rate-limit 500k  # cap bandwidth (bytes/s, k/m/g suffix)
uv run torflake --verbose
```

| Flag | Default |
| --- | --- |
| `--broker` | `https://snowflake-broker.torproject.net/` |
| `--relay` | `wss://snowflake.torproject.net/` |
| `--relay-pattern` | `snowflake.torproject.net` (`^` prefix = exact host) |
| `--stun` | `stun:stun.l.google.com:19302` |
| `--rate-limit` | unlimited |

## Behavior

- Poll broker every 60 s → match → validate relay → send SDP answer.
- Client connects within 20 s → relay traffic both ways, optional rate limit.
- NAT check at start, every 2 days, after 5 failures; 2 clients if unrestricted.
- Idle 30 s → close.

## Layout

| File | Role |
| --- | --- |
| `config.py` | defaults, byte-count parser |
| `broker.py` | broker poll/answer, NAT probe |
| `proxy.py` | `ProxyPair` (WebRTC ⇄ WebSocket), rate limit, SDP IP parse |
| `snowflake.py` | poll loop, capacity, NAT failure tracking |
| `__main__.py` | CLI |

## Dev

```sh
uv run pytest
uv run ruff check && uv run ruff format
```

