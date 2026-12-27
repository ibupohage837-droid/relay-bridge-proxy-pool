# relay-bridge-proxy-pool

An open-source relay bridge and proxy-pool system I built for routing AI model
requests through a pool of proxy nodes.

## What it does

- **Relay bridge** (`bridge/bridge.py`) — an OpenAI-compatible gateway that
  forwards chat/model requests to multiple upstream providers, with streaming
  support, per-route proxy enforcement (fail-closed when the proxy is down),
  usage accounting and an admin surface.
- **Proxy pool** (`bridge/watchdog.sh`, `proxy-pool/`) — keeps a pool of
  proxy nodes healthy: periodic health checks, automatic failover to the next
  healthy node, and rebuild/relay helpers for the upstream proxy config.

## Layout

- `bridge/bridge.py` — the relay bridge server
- `bridge/watchdog.sh` — proxy-pool health check and failover watchdog
- `bridge/start.sh` — bridge launcher
- `proxy-pool/rebuild_proxy.py` — rebuilds the proxy upstream configuration
- `proxy-pool/ur_relay.py` — proxy relay helper

Credentials, node subscriptions and runtime state are supplied locally via
files/environment and are not part of this repository.
