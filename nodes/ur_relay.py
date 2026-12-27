#!/usr/bin/env python3
"""Local relay 127.0.0.1:7891 -> VM egress -> UR edge -> target.

Why this exists (2026-12-04): Mihomo's http outbound chained through
dialer-proxy to the UR edge kept hitting its 5s dial deadline
("context deadline exceeded", TLS syscall errors), while the same
double-CONNECT chain done directly completes in ~0.4s. This relay
does the double CONNECT itself with generous timeouts and presents a
plain local HTTP proxy to Mihomo, which dials it without a dialer.

Chain: client CONNECT -> egress proxy (from https_proxy env, CONNECT
to UR edge) -> UR edge (CONNECT target, Basic auth token:x; the UR
edge ignores the password value) -> target. Plain absolute-form HTTP
requests are converted to a CONNECT tunnel plus origin-form request.

UR node parameters are read from the Mihomo source config entry named
by UR_NODE (default UR-US-尔湾家宽) in test-config.yaml. No credential
is printed or logged.
"""
import asyncio
import base64
import os
import sys
import urllib.parse

import yaml

LISTEN = ("127.0.0.1", 7891)
NODE_NAME = os.environ.get("UR_NODE", "UR-US-尔湾家宽")
CFG = os.path.expanduser("~/workspace/custom-connectors/custom.clash-subscribe/test-config.yaml")


def load_upstream():
    cfg = yaml.safe_load(open(CFG, encoding="utf-8"))
    for p in cfg.get("proxies", []):
        if p.get("name") == NODE_NAME and p.get("server") != "127.0.0.1":
            return p["server"], int(p["port"]), p["username"]
    # relay-backed entry stores the real upstream in ur-upstream.yaml
    up = yaml.safe_load(open(os.path.expanduser("~/workspace/ur-proxy/ur-upstream.yaml"), encoding="utf-8"))
    return up["server"], int(up["port"]), up["username"]


UR_SERVER, UR_PORT, UR_USER = load_upstream()
EG = urllib.parse.urlparse(os.environ["https_proxy"])
EG_HOST = "198.19.0.1"
EG_PORT = EG.port or 3128
EG_AUTH = base64.b64encode(
    f"{urllib.parse.unquote(EG.username or '')}:{urllib.parse.unquote(EG.password or '')}".encode()
).decode()
UR_AUTH = base64.b64encode(f"{UR_USER}:x".encode()).decode()


async def read_head(reader, timeout=30):
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = await asyncio.wait_for(reader.read(4096), timeout)
        if not chunk:
            break
        buf += chunk
        if len(buf) > 65536:
            break
    return buf


async def open_tunnel(target_host, target_port):
    reader, writer = await asyncio.wait_for(asyncio.open_connection(EG_HOST, EG_PORT), 15)
    writer.write(
        f"CONNECT {UR_SERVER}:{UR_PORT} HTTP/1.1\r\nHost: {UR_SERVER}:{UR_PORT}\r\n"
        f"Proxy-Authorization: Basic {EG_AUTH}\r\n\r\n".encode()
    )
    await writer.drain()
    head = await read_head(reader, 30)
    if b" 200" not in head.split(b"\r\n")[0]:
        writer.close()
        raise ConnectionError(f"egress CONNECT failed: {head[:80]!r}")
    writer.write(
        f"CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n"
        f"Proxy-Authorization: Basic {UR_AUTH}\r\nProxy-Connection: Keep-Alive\r\n\r\n".encode()
    )
    await writer.drain()
    head = await read_head(reader, 45)
    if b" 200" not in head.split(b"\r\n")[0]:
        writer.close()
        raise ConnectionError(f"UR CONNECT failed: {head[:120]!r}")
    return reader, writer


async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle(client_reader, client_writer):
    try:
        head = await read_head(client_reader, 30)
        if not head:
            client_writer.close()
            return
        first = head.split(b"\r\n")[0].decode(errors="replace")
        parts = first.split(" ")
        method, target = parts[0], parts[1]
        if method == "CONNECT":
            host, _, port = target.rpartition(":")
            up_reader, up_writer = await open_tunnel(host, int(port or 443))
            client_writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await client_writer.drain()
        else:
            u = urllib.parse.urlparse(target)
            host = u.hostname
            port = u.port or (443 if u.scheme == "https" else 80)
            up_reader, up_writer = await open_tunnel(host, port)
            path = u.path or "/"
            if u.query:
                path += "?" + u.query
            lines = head.split(b"\r\n")
            lines[0] = f"{method} {path} {parts[2] if len(parts) > 2 else 'HTTP/1.1'}".encode()
            up_writer.write(b"\r\n".join(lines))
            await up_writer.drain()
        await asyncio.gather(pipe(client_reader, up_writer), pipe(up_reader, client_writer))
    except Exception as e:
        try:
            client_writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            await client_writer.drain()
        except Exception:
            pass
        print(f"relay error: {type(e).__name__}: {e}", file=sys.stderr)
    finally:
        try:
            client_writer.close()
        except Exception:
            pass


async def main():
    server = await asyncio.start_server(handle, *LISTEN)
    print(f"ur relay listening on {LISTEN[0]}:{LISTEN[1]} -> {UR_SERVER}:{UR_PORT}", file=sys.stderr)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
