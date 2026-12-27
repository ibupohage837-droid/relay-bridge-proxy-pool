# model-api-gateway

An open-source API gateway I built for routing AI model requests across
multiple upstream providers and network nodes.

## What it does

- **Gateway** (`gateway/bridge.py`) — an OpenAI-compatible server that
  forwards chat/model requests to multiple upstream providers, with streaming
  support, per-route network enforcement (fail-closed when the route is down),
  usage accounting and an admin surface.
- **Node management** (`gateway/watchdog.sh`, `nodes/`) — keeps the set of
  egress nodes healthy: periodic health checks, automatic failover to the
  next healthy node, and helpers to rebuild the upstream node configuration.

## Layout

- `gateway/bridge.py` — the gateway server
- `gateway/watchdog.sh` — node health check and failover watchdog
- `gateway/start.sh` — gateway launcher
- `nodes/rebuild_proxy.py` — rebuilds the upstream node configuration
- `nodes/ur_relay.py` — node relay helper

Credentials, node subscriptions and runtime state are supplied locally via
files/environment and are not part of this repository.
