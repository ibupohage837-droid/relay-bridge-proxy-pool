#!/usr/bin/env python3
"""OpenAI-compatible bridge to `claude -p` stream-json, one fresh process per request (stdlib only).

Listens on 127.0.0.1:8787 (override with CC_BRIDGE_PORT).
  GET  /health                    -> {"ok": true}
  GET  /v1/models                 -> unified model list across channels (owned_by/channel = channel name)
  POST /v1/chat/completions       -> routed by model channel (claude/muse/agy); chat.completion or SSE
  POST /muse/v1/chat/completions  -> queued to the Muse agent, answered as Si (CORS added)
  GET  /muse/v1/models            -> lists the muse agent model (CORS added)
  POST /muse-api/v1/chat/completions -> forwarded to Meta Model API (Muse Spark, CORS added)
  GET  /muse-api/v1/models        -> forwarded to Meta Model API (CORS added)
  GET  /img/v1/models             -> forwarded to xiebanle.xyz (image relay, CORS added)
  POST /img/v1/images/generations -> forwarded to xiebanle.xyz (image relay, CORS added)
  GET  /agy/v1/models             -> agy model list (official agy CLI, direct)
  POST /agy/v1/chat/completions   -> agy stream-json turn, true SSE deltas when stream=true

The chat route runs only while the user's Claude proxy (127.0.0.1:7890) is in
effect; without it the chat route answers 503 and the image relay keeps
serving, so GPT drawing never needs the proxy running.

Every request runs in a brand-new CC session: a claude process is started only
when a request arrives, gets the whole flattened prompt as a single user message,
is read until its `result` event, and is then shut down. Requests are serialized
with a lock; on failure the process is killed and the request retried once on
another fresh process. No conversation history is kept between requests.
"""
import collections
import dataclasses
import hashlib
import json
import os
import queue
import re
import signal
import socket
import select
import http.client
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HOST = "127.0.0.1"
PORT = int(os.environ.get("CC_BRIDGE_PORT") or 8787)
TIMEOUT = 180
CLAUDE_BIN = os.path.expanduser("~/workspace/claude-code/node_modules/.bin/claude")
CLAUDE_ARGS = [
    "-p",
    "--input-format", "stream-json",
    "--output-format", "stream-json",
    "--verbose",  # required by claude for stream-json output in -p mode
    "--model", "opus",
    "--effort", "medium",
]
CLEANROOM = os.path.expanduser("~/workspace/cc-bridge/cleanroom")
MODEL_NAME = "claude-code"
BRIDGE_DIR = os.path.dirname(os.path.abspath(__file__))
TOKEN_FILE = os.path.join(BRIDGE_DIR, "token.txt")
PG_KEY_FILE = os.path.join(BRIDGE_DIR, "pg-key.txt")


USER_PROXY_HOST = "127.0.0.1"
USER_PROXY_PORT = 7890

# Image relay: the page's GPT image backend cannot call xiebanle.xyz directly
# (the provider sends no CORS headers), so the bridge forwards two fixed paths
# and adds CORS. The page's own Authorization header passes through untouched;
# the bridge holds no image key. Forwarding uses CC_BRIDGE_IMG_PROXY (the VM
# egress proxy), never the user's Claude proxy, which serves CC traffic only.
IMG_UPSTREAM = "https://xiebanle.xyz"
IMG_PROXY = (os.environ.get("CC_BRIDGE_IMG_PROXY") or "").strip()
IMG_ROUTES = {"/img/v1/models": "/v1/models", "/img/v1/images/generations": "/v1/images/generations"}

# Muse route: OpenAI-compatible forwarding to the Meta Model API, which serves
# muse-spark-1.3 (the model behind Muse). Auth comes from the Secure Vault
# connector custom.meta-model-api; MUSE_API_KEY is a test-only override.
MUSE_UPSTREAM = os.environ.get("MUSE_UPSTREAM") or "https://api.meta.ai"
MUSE_ROUTES = {"/muse-api/v1/chat/completions": "/v1/chat/completions", "/muse-api/v1/models": "/v1/models"}

# PG (AIStudio2API) route: forwards to the local PG service on 2048 and
# injects its API key server-side (read from PG's own .env, never sent to
# the page). PG's upstream rides the user's proxy, so this route follows
# the chat hard rule: no user proxy in effect -> 503, never a fallback.
PG_ROUTES = {"/pg/v1/chat/completions": "/v1/chat/completions", "/pg/v1/models": "/v1/models"}
PG_UPSTREAM = "http://127.0.0.1:2048"
PG_ENV_FILE = os.path.expanduser("~/workspace/gemini-reverse/pg/aistudio2api-v0.3.17-linux-amd64/.env")
PG_MODELS = [
    "gemini-4-neon", "gemini-helium", "gemini-4-hydrogen", "gemini-4-argon",
    "gemini-4-neon-search", "gemini-helium-search",
    "gemini-4-hydrogen-search", "gemini-4-argon-search",
]


def _pg_api_key():
    try:
        with open(PG_ENV_FILE, encoding="utf-8") as f:
            for line in f:
                if line.startswith("PROXY_API_KEY="):
                    return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return ""

# Robin (gemini-app2api) route: forwards to the local Robin service on
# 18989 and injects its local API key server-side (read from the Robin
# state dir, never sent to the page). Robin's upstream rides the user's
# proxy, so this route follows the chat hard rule: no user proxy in
# effect -> 503, never a fallback. gemini-carbon is excluded: Pro
# accounts get MODEL_DOWNGRADE_REJECTED for it (verified 2026-12-04).
ROBIN_ROUTES = {"/robin/v1/chat/completions": "/v1/chat/completions", "/robin/v1/models": "/v1/models"}
ROBIN_UPSTREAM = "http://127.0.0.1:18989"
ROBIN_KEY_FILE = os.path.expanduser("~/workspace/gemini-reverse/robin-state/api-key.txt")
ROBIN_MODELS = [
    "gemini-neon", "gemini-hydrogen", "gemini-flash-lite",
]


def _robin_api_key():
    try:
        with open(ROBIN_KEY_FILE, encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


# Arena (official API) route: forwards to https://api.arena.ai with the
# custom.arena connector credential. The bridge never holds the real key:
# it asks authd for an hsurr: surrogate (dynamic_credentials) and Sentinel
# swaps in the real credential on the outbound request to the registered
# host. Direct VM egress (no user proxy) so the swap can apply; this is
# her own Arena API account, not Google/Claude account traffic.
ARENA_ROUTES = {"/arena/v1/chat/completions": "/v1/chat/completions", "/arena/v1/models": "/v1/models"}
XEG_ROUTES = {"/xeg/v1/chat/completions": "/v1/chat/completions", "/xeg/v1/models": "/v1/models"}
XEG_UPSTREAM = "http://127.0.0.1:18910"
XEG_KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "xeg-key.txt")
XEG_MODELS = ["claude-fable-5-2", "claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5", "gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-luna", "gpt-5.4-mini", "gpt-5.4-nano", "gemini-3.8-flash", "gemini-3.5-flash-lite", "grok-4.7", "kimi-k3"]
ARENA_UPSTREAM = "https://api.arena.ai"
ARENA_MODELS = [
    "coding-router-preview",
]


def _arena_apply_credential(req):
    """Attach the custom.arena surrogate; False when no key is configured."""
    try:
        import sys as _sys
        if "/opt/muse/skills/custom-connector-setup/bin" not in _sys.path:
            _sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
        from dynamic_credentials import add_surrogate_to_request
        add_surrogate_to_request(req, "custom.arena", allowed_hosts=["api.arena.ai"])
        return True
    except Exception:
        return False


MUSE_QUEUE_ROUTES = {"/muse/v1/chat/completions", "/muse/v1/models"}
MUSE_QUEUE_DIR = os.path.expanduser("~/workspace/cc-bridge/muse-queue")
MUSE_QUEUE_TIMEOUT = int(os.environ.get("MUSE_QUEUE_TIMEOUT") or 600)
MUSE_MODELS = {"muse-spark-1.3", "muse-wonder-1.0"}
MUSE_DEFAULT_MODEL = "muse-spark-1.3"

# AGY route: OpenAI-compatible front for the official Antigravity CLI (agy),
# unmodified binary. Each request runs one agy turn over the official
# stream-json stdin protocol and forwards text_delta events as SSE chunks.
# A pre-warmed spare process hides the ~4s CLI init; the spare is used for a
# single turn and then replaced, so no conversation state leaks between
# requests (the page sends the full history every time). AGY hard-rides the
# user's 7890 proxy (user rule, 2026-12-04 late: proxy only, stop without
# it, superseding the earlier prefer-proxy-direct-if-none rule): with
# agy-mode.txt set to "proxy" the route returns 503 when the proxy is not
# healthy and never retries direct. The chat route keeps its proxy hard
# guard unchanged.
AGY_BIN = os.environ.get("AGY_BIN") or os.path.expanduser("~/workspace/agy-bridge/bin/agy")


def _ensure_rp_lite_agent():
    """Install the rp-lite custom agent definition if missing (idempotent)."""
    dest = os.path.expanduser("~/.gemini/config/agents/rp-lite.md")
    if os.path.exists(dest):
        return
    src = os.path.join(os.path.dirname(os.path.abspath(__file__)), "rp-lite-agent.md")
    try:
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(src, encoding="utf-8") as f:
            content = f.read()
        with open(dest, "w", encoding="utf-8") as f:
            f.write(content)
        log("rp-lite agent definition installed")
    except OSError as e:
        log(f"rp-lite agent install failed: {e}")
AGY_TIMEOUT = int(os.environ.get("AGY_TIMEOUT") or 300)
AGY_ROUTES = {"/agy/v1/chat/completions", "/agy/v1/models"}
AGY_DEFAULT_MODEL = "gemini-4-neon-medium"
# Models eligible for pre-warming so their first token skips CLI cold
# start. Only the most recently used model is kept warm (default neon at
# startup); a spare idle longer than the TTL is reaped and re-warmed
# lazily by the next request, so an idle bridge holds no spare processes
# (each agy spare costs ~130MB RSS; three resident spares pushed VM
# MemAvailable under its 256MB line, 2026-12-07).
# 2026-12-23: Sakiko ordered disabling AGY pre-warmed spares (bridge-spawned
# spares were repeatedly killed by the 5s monitor hook). Flip to True to
# re-enable pre-warming; cold-start requests via _spawn() are unaffected.
AGY_SPARE_ENABLED = False
AGY_WARM_MODELS = ["gemini-4-neon-medium", "gemini-4-carbon-medium", "claude-opus-5-5-medium"]
# 2026-12-10 neon chores (her order: chores to neon, carbon too slow):
# neon keeps 3 concurrent spares so background chore/agent calls run in
# parallel without cold starts; other warm models keep 1 slot.
AGY_WARM_SLOTS = {"gemini-4-neon-medium": 3}
AGY_SPARE_CAP = 5
AGY_SPARE_IDLE_TTL = 600  # seconds a spare may sit unused before reaping
# Families hidden from model lists (user dropped hydrogen, 2026-12-04).
# Routing still resolves them if typed by hand; they just stop showing up.
AGY_HIDDEN_PREFIXES = ("gemini-4-hydrogen",)
AGY_MODEL_ALIASES = {
    "gemini-4-hydrogen": "gemini-4-hydrogen-high",
    "gemini-4-carbon": "gemini-4-carbon-high",
    "gemini-4-neon": "gemini-4-neon-high",
    "claude-opus-5-5": "claude-opus-5-5-high",
    "claude-sonnet-5-5": "claude-sonnet-5-5-high",
}
AGY_FALLBACK_MODELS = [
    "gemini-4-neon-high", "gemini-4-neon-xhigh", "gemini-4-neon-medium", "gemini-4-neon-low",
    "gemini-4-carbon-high", "gemini-4-carbon-medium", "gemini-4-carbon-low",
    "gemini-4-hydrogen-high", "gemini-4-hydrogen-xhigh", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low",
    "gemini-pro-orchestrator-neon", "gemini-pro-orchestrator", "gemini-pro-orchestrator-argon",
    "claude-opus-5-5-high", "claude-opus-5-5-medium", "claude-opus-5-5-low",
    "claude-sonnet-5-5-high", "claude-sonnet-5-5-medium", "claude-sonnet-5-5-low",
]
AGY_EFFORTS = {"low", "medium", "high", "xhigh", "max"}

# Unified /v1 surface: GET /v1/models aggregates every channel with the
# channel name in owned_by/channel; POST /v1/chat/completions routes by
# model name to the owning channel. Model ids stay exactly as each channel
# already uses them, so existing page settings keep working.
CLAUDE_MODELS = ["claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5", "claude-fable-5-2"]
IMG_FALLBACK_MODELS = ["gpt-image-2.6", "nai-diffusion-4-5-full", "nai-diffusion-4-5-curated"]
_IMG_MODELS_CACHE = (0.0, None)


def _proxy_url():
    return (os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or "").strip()


def _proxy_reachable():
    # Only the user's own proxy counts. The VM shell also carries a runtime
    # egress proxy in HTTPS_PROXY; that must never satisfy this check.
    proxy = _proxy_url()
    if not proxy:
        return False
    u = urlparse(proxy)
    if (u.hostname or "") not in (USER_PROXY_HOST, "localhost") or (u.port or 0) != USER_PROXY_PORT:
        return False
    try:
        with socket.create_connection((USER_PROXY_HOST, USER_PROXY_PORT), timeout=3):
            return True
    except OSError:
        return False


def _require_proxy():
    # Hard rule: Claude traffic goes through the user's proxy only.
    # Wrong proxy, no proxy env, or proxy down -> the chat route refuses,
    # never falls back. The image relay routes do not use the proxy and
    # keep serving, so GPT drawing never needs the proxy running.
    return _proxy_reachable()


def load_token():
    tok = os.environ.get("CC_BRIDGE_TOKEN", "").strip()
    if tok:
        return tok
    for path in (TOKEN_FILE, os.path.expanduser("~/workspace/cc-bridge/token.txt")):
        try:
            with open(path, encoding="utf-8") as f:
                val = f.read().strip()
                if val:
                    return val
        except OSError:
            pass
    return ""


def load_pg_key():
    key = os.environ.get("CC_BRIDGE_PG_KEY", "").strip()
    if key:
        return key
    try:
        with open(PG_KEY_FILE, encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


TOKEN = load_token()
PG_KEY = load_pg_key()


class BridgeError(Exception):
    pass


def content_to_text(content):
    """Accept a plain string or an OpenAI content-part array."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for part in content:
            if isinstance(part, str):
                parts.append(part)
            elif isinstance(part, dict):
                if part.get("type", "text") == "text" and isinstance(part.get("text"), str):
                    parts.append(part["text"])
        return "\n".join(parts)
    return str(content)


def build_prompt(messages):
    """System messages first, then the rest in original order."""
    system_parts, convo = [], []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role", "user"))
        text = content_to_text(msg.get("content"))
        if role in ("system", "developer"):
            if text:
                system_parts.append(text)
        else:
            convo.append(f"{role.capitalize()}: {text}")
    sections = []
    if system_parts:
        sections.append("System: " + "\n\n".join(system_parts))
    sections.extend(convo)
    return "\n\n".join(sections)


def log(msg):
    sys.stderr.write("[%s] %s\n" % (time.strftime("%d/%b/%Y %H:%M:%S"), msg))
    sys.stderr.flush()


class ClaudeSession:
    """Runs each request on a brand-new `claude -p --input-format stream-json` process.

    No conversation state is carried between requests: the process is started
    (lazily, only when a request arrives), sent the whole flattened prompt as one
    user message, read until its `result` event, and then shut down.
    """

    def __init__(self):
        self.lock = threading.Lock()  # one request at a time; also guards proc
        self.proc = None
        self.lines = None  # queue of stdout lines for the current proc; None = EOF
        self.stderr_tail = None

    # --- process lifecycle (call with self.lock held) ---

    def _start(self):
        if not _proxy_reachable():
            raise BridgeError("proxy unreachable; refusing to run claude without proxy")
        try:
            proc = subprocess.Popen(
                [CLAUDE_BIN] + CLAUDE_ARGS,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                bufsize=1,
                cwd=CLEANROOM,
            )
        except OSError as e:
            raise BridgeError(f"failed to start claude: {e}")
        lines = queue.Queue()
        tail = collections.deque(maxlen=50)

        def pump_stdout():
            for line in proc.stdout:
                lines.put(line)
            lines.put(None)

        def pump_stderr():
            for line in proc.stderr:
                tail.append(line)

        threading.Thread(target=pump_stdout, daemon=True).start()
        threading.Thread(target=pump_stderr, daemon=True).start()
        self.proc, self.lines, self.stderr_tail = proc, lines, tail
        log(f"claude started (pid {proc.pid})")

    def _stop(self, reason):
        proc = self.proc
        self.proc = self.lines = None
        if proc is None:
            return
        try:
            proc.stdin.close()
        except OSError:
            pass
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        log(f"claude stopped (pid {proc.pid}, {reason})")

    def _stderr_detail(self):
        return "".join(self.stderr_tail or ()).strip()[-2000:]

    # --- one request on one fresh process ---

    def _turn(self, prompt):
        self._start()
        msg = {"type": "user", "message": {"role": "user", "content": prompt}}
        try:
            self.proc.stdin.write(json.dumps(msg, ensure_ascii=False) + "\n")
            self.proc.stdin.flush()
        except (OSError, ValueError) as e:
            raise BridgeError(f"failed to write to claude: {e}; {self._stderr_detail()}")

        deadline = time.monotonic() + TIMEOUT
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise BridgeError(f"claude timed out after {TIMEOUT}s")
            try:
                line = self.lines.get(timeout=remaining)
            except queue.Empty:
                raise BridgeError(f"claude timed out after {TIMEOUT}s")
            if line is None:
                rc = self.proc.wait()
                raise BridgeError(f"claude exited with code {rc}: {self._stderr_detail()}")
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue  # ignore non-JSON noise
            if not isinstance(ev, dict) or ev.get("type") != "result":
                continue
            text = ev.get("result")
            if ev.get("is_error") or ev.get("subtype") != "success":
                detail = text if isinstance(text, str) and text else json.dumps(ev, ensure_ascii=False)[-2000:]
                raise BridgeError(f"claude returned error ({ev.get('subtype')}): {detail}")
            text = (text or "").strip() if isinstance(text, str) else ""
            if not text:
                raise BridgeError("claude returned empty output")
            return text

    def ask(self, prompt):
        with self.lock:
            for attempt in (1, 2):
                try:
                    text = self._turn(prompt)
                except BridgeError as e:
                    self._stop(f"error on attempt {attempt}: {str(e)[:200]}")
                    if attempt == 2:
                        raise
                    log("retrying request with a fresh claude process")
                    continue
                self._stop("request done")
                return text

    def shutdown(self):
        with self.lock:
            self._stop("bridge shutting down")


SESSION = ClaudeSession()


def run_claude(prompt):
    return SESSION.ask(prompt)


_PROXY_HEALTH = (0.0, False)


def _proxy_healthy():
    """True when traffic through the user's proxy actually exits (nodes up).

    A listening 7890 with dead nodes still accepts CONNECT and then drops
    TLS, so probe a real HTTPS request through it. Cached for 60 s.
    """
    global _PROXY_HEALTH
    now = time.time()
    cached_at, cached = _PROXY_HEALTH
    # A healthy result is trusted for 60 s; a failure only for 10 s, so one
    # flaky probe cannot block the route for a full minute.
    if now - cached_at < (60 if cached else 10):
        return cached
    healthy = False
    if _proxy_reachable():
        proxy = f"http://{USER_PROXY_HOST}:{USER_PROXY_PORT}"
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        # One retry: a single dropped connection through an otherwise
        # working node must not read as "proxy down".
        for _attempt in range(2):
            try:
                with opener.open("https://www.google.com/generate_204", timeout=5) as resp:
                    healthy = resp.status in (200, 204)
            except Exception:
                healthy = False
            if healthy:
                break
    _PROXY_HEALTH = (now, healthy)
    return healthy


AGY_MODE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agy-mode.txt")


def _agy_forced():
    """Forced AGY egress from agy-mode.txt: "proxy", "direct", or "" (auto)."""
    try:
        with open(AGY_MODE_FILE, encoding="utf-8") as f:
            forced = f.read().strip().lower()
    except OSError:
        forced = ""
    return forced if forced in ("proxy", "direct", "off") else ""


def _agy_mode():
    """AGY egress mode for one request.

    agy-mode.txt next to bridge.py can force "proxy" or "direct" (read per
    request, no restart needed); anything else means auto (proxy when
    healthy, direct otherwise). Forced "proxy" is the hard rule: no direct
    retry, and the handler returns 503 while the proxy is unhealthy.
    """
    forced = _agy_forced()
    if forced:
        return forced
    return "proxy" if _proxy_healthy() else "direct"


def _agy_modes():
    """Egress attempts for one AGY call, in order.

    Hard proxy (forced "proxy") never falls back to direct; auto mode keeps
    the one direct retry after a proxy-mode failure before any output.
    """
    mode = _agy_mode()
    if mode == "proxy" and not _agy_forced():
        return [mode, "direct"]
    return [mode]


def agy_env(mode=None):
    env = dict(os.environ)
    if mode is None:
        mode = _agy_mode()
    if mode == "proxy":
        proxy = f"http://{USER_PROXY_HOST}:{USER_PROXY_PORT}"
        env["HTTPS_PROXY"] = proxy
        env["HTTP_PROXY"] = proxy
        env["https_proxy"] = proxy
        env["http_proxy"] = proxy
    elif IMG_PROXY:
        # Direct: the bridge process runs with 7890 in its env for the chat
        # route, so override with the captured VM egress proxy. Raw TCP is
        # intercepted in this VM, so the egress proxy env is what makes
        # "direct" work.
        env["HTTPS_PROXY"] = IMG_PROXY
        env["HTTP_PROXY"] = IMG_PROXY
        env["https_proxy"] = IMG_PROXY
        env["http_proxy"] = IMG_PROXY
    else:
        for key in ("HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"):
            env.pop(key, None)
    env["NO_PROXY"] = "localhost,127.0.0.1"
    env["no_proxy"] = "localhost,127.0.0.1"
    return env


def _img_model_ids():
    global _IMG_MODELS_CACHE
    now = time.time()
    cached_at, cached = _IMG_MODELS_CACHE
    if cached and now - cached_at < 600:
        return cached
    ids = []
    if IMG_PROXY:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": IMG_PROXY, "https": IMG_PROXY}))
        try:
            with opener.open(IMG_UPSTREAM + "/v1/models", timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            for item in data.get("data") or []:
                mid = item.get("id") if isinstance(item, dict) else None
                if isinstance(mid, str) and mid:
                    ids.append(mid)
        except Exception:
            ids = []
    if not ids:
        ids = list(IMG_FALLBACK_MODELS)
    _IMG_MODELS_CACHE = (now, ids)
    return ids


def _v1_model_entries():
    created = int(time.time())
    entries = []

    def add(model_id, channel):
        entries.append({
            "id": f"{channel}/{model_id}",
            "object": "model",
            "created": created,
            "owned_by": channel,
            "channel": channel,
        })

    for m in CLAUDE_MODELS:
        add(m, "claude")
    add("muse-si", "muse")
    for m in AGY.list_models():
        if m.startswith(AGY_HIDDEN_PREFIXES):
            continue
        add(m, "agy")
    for m in PG_MODELS:
        add(m, "pg")
    for m in ROBIN_MODELS:
        add(m, "robin")
    for m in ARENA_MODELS:
        add(m, "arena")
    for m in XEG_MODELS:
        add(m, "xeg")
    for m in _img_model_ids():
        add(m, "xiebanle")
    return entries


# ---- Unified usage surface (quota panel) ---------------------------------
# GET /v1/usage aggregates AGY + Robin + PG quota/state for the quota
# panel Space. All sources are loopback services; Robin's admin password
# is read from its local .env here and never leaves the bridge.

ROBIN_BASE = "http://127.0.0.1:18989"
PG_BASE = "http://127.0.0.1:2048"
ROBIN_ENV_FILE = os.path.expanduser("~/workspace/gemini-reverse/gemini-app2api/.env")
_USAGE_CACHE = {}


def _cached_usage(key, ttl, producer):
    now = time.time()
    hit = _USAGE_CACHE.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    data = producer()
    _USAGE_CACHE[key] = (now, data)
    return data


def _http_json(url, timeout=12, method="GET", body=None, headers=None, opener=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    open_fn = opener.open if opener is not None else urllib.request.urlopen
    try:
        with open_fn(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            try:
                return resp.status, json.loads(raw)
            except ValueError:
                return resp.status, None
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8", "replace"))
        except Exception:
            return e.code, None
    except Exception as e:
        return 0, {"error": str(e)}


def _sanitize(obj):
    drop = ("token", "cookie", "secret", "password", "credential", "session", "csrf", "authorization", "apikey", "api_key")
    if isinstance(obj, dict):
        return {k: _sanitize(v) for k, v in obj.items() if not any(d in k.lower() for d in drop)}
    if isinstance(obj, list):
        return [_sanitize(v) for v in obj]
    return obj


_ENVELOPE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "usage-envelope.json")
try:
    with open(_ENVELOPE_FILE) as _f:
        _USAGE_ENVELOPE = {k: (v[0], v[1]) for k, v in json.load(_f).items()}
except Exception:
    _USAGE_ENVELOPE = {}


def _save_envelope():
    try:
        with open(_ENVELOPE_FILE, "w") as f:
            json.dump(_USAGE_ENVELOPE, f)
    except Exception:
        pass


def _agy_usage():
    # Disabled 2026-12-04 at the user's standing instruction: never query
    # AGY quota again. Return a static disabled marker without running
    # `agy usage`; the envelope code below stays for reference only.
    return {"ok": False, "error": "AGY quota queries disabled by user request"}

    def produce():
        modes = [_agy_mode()]
        if modes[0] == "proxy":
            modes.append("direct")
        last_err = "agy usage failed"
        for mode in modes:
            try:
                r = subprocess.run(
                    [AGY_BIN, "usage", "--json"], capture_output=True, text=True,
                    timeout=40, env=agy_env(mode), cwd=CLEANROOM,
                )
                parsed = json.loads(r.stdout or "{}")
                groups = (((parsed.get("command") or {}).get("data") or {}).get("groups")) or []
                if groups:
                    out_groups = []
                    for g in groups:
                        buckets = []
                        for b in g.get("buckets") or []:
                            buckets.append({
                                "id": b.get("id"),
                                "name": b.get("name"),
                                "window": b.get("window"),
                                "remaining_fraction": b.get("remaining_fraction"),
                                "reset_time": b.get("reset_time"),
                                "description": b.get("description"),
                            })
                        out_groups.append({
                            "name": g.get("name"),
                            "description": g.get("description"),
                            "buckets": buckets,
                        })
                    # Google's quota endpoint returns inconsistent snapshots
                    # across calls (remaining bounces ~0.5% up and down), so
                    # the panel looked like quota grew while using. Within
                    # one reset window, report the lowest remaining seen;
                    # a new reset_time starts a fresh envelope.
                    for g in out_groups:
                        for b in g["buckets"]:
                            frac = b.get("remaining_fraction")
                            if not isinstance(frac, (int, float)):
                                continue
                            key = b.get("id")
                            prev = _USAGE_ENVELOPE.get(key)
                            if prev and prev[0] == b.get("reset_time") and prev[1] < frac:
                                b["remaining_fraction"] = prev[1]
                            else:
                                _USAGE_ENVELOPE[key] = (b.get("reset_time"), frac)
                                _save_envelope()
                    return {"ok": True, "mode": mode, "groups": out_groups,
                            "fetched_at": int(time.time())}
                last_err = (r.stderr or r.stdout or last_err)[:300]
            except Exception as e:
                last_err = str(e)[:300]
        return {"ok": False, "error": last_err}

    return _cached_usage("agy", 60, produce)


def _robin_usage():
    def produce():
        result = {"ok": False, "service": {}, "accounts": []}
        st, health = _http_json(ROBIN_BASE + "/health")
        if st != 200 or not isinstance(health, dict):
            result["error"] = f"robin health HTTP {st}"
            return result
        result["service"] = {
            "version": health.get("version"),
            "mode": health.get("mode"),
        }
        st, ready = _http_json(ROBIN_BASE + "/ready")
        if isinstance(ready, dict):
            result["service"].update({
                "ready": ready.get("ready"),
                "eligibleAccounts": ready.get("eligibleAccounts"),
                "verifiedAccounts": ready.get("verifiedAccounts"),
                "reason": ready.get("reason"),
                "defaultModel": ready.get("defaultModel"),
            })
        password = ""
        try:
            with open(ROBIN_ENV_FILE, encoding="utf-8") as f:
                for ln in f:
                    if ln.startswith("GATEWAY_ADMIN_PASSWORD="):
                        password = ln.split("=", 1)[1].strip().strip('"').strip("'")
        except OSError:
            password = ""
        if password:
            import http.cookiejar
            jar = http.cookiejar.CookieJar()
            opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
            headers = {
                "Content-Type": "application/json",
                "Origin": ROBIN_BASE,
                "Referer": ROBIN_BASE + "/admin/",
            }
            st, login = _http_json(ROBIN_BASE + "/admin/api/login", method="POST",
                                   body={"password": password}, headers=headers, opener=opener)
            if st == 200:
                csrf = login.get("csrf") if isinstance(login, dict) else None
                auth_headers = dict(headers)
                if csrf:
                    auth_headers["X-CSRF-Token"] = csrf

                def fetch_accounts():
                    _st, payload = _http_json(ROBIN_BASE + "/admin/api/accounts", headers=auth_headers, opener=opener)
                    if isinstance(payload, dict):
                        return payload.get("accounts") or []
                    return []

                def stale(ts, max_age):
                    if not ts:
                        return True
                    try:
                        from datetime import datetime
                        parsed = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
                        return time.time() - parsed.timestamp() > max_age
                    except Exception:
                        return True

                accounts_list = fetch_accounts()
                if csrf and accounts_list:
                    needs_quota = any(
                        (a.get("quota") or {}).get("status") != "ok"
                        or stale((a.get("quota") or {}).get("updatedAt"), 600)
                        for a in accounts_list if isinstance(a, dict)
                    )
                    if needs_quota:
                        st, started = _http_json(
                            ROBIN_BASE + "/admin/api/accounts/quota-refresh",
                            method="POST", body={"trigger": "auto"},
                            headers=auth_headers, opener=opener, timeout=20)
                        job = (started.get("job") or {}) if isinstance(started, dict) else {}
                        if isinstance(job, dict) and job:
                            result["service"]["quotaRefresh"] = {
                                "status": job.get("status"),
                                "completed": job.get("completed"),
                                "updated": job.get("updated"),
                                "missing": job.get("missing"),
                                "failed": job.get("failed"),
                                "skipped": job.get("skipped"),
                            }
                        job_id = job.get("id") if isinstance(job, dict) else None
                        for _ in range(12):
                            if not job_id or job.get("status") != "running":
                                break
                            time.sleep(2)
                            st, polled = _http_json(
                                ROBIN_BASE + f"/admin/api/accounts/quota-refresh/{job_id}",
                                headers=auth_headers, opener=opener, timeout=20)
                            job = (polled.get("job") or {}) if isinstance(polled, dict) else {}
                            if isinstance(job, dict) and job:
                                result["service"]["quotaRefresh"] = {
                                    "status": job.get("status"),
                                    "completed": job.get("completed"),
                                    "updated": job.get("updated"),
                                    "missing": job.get("missing"),
                                    "failed": job.get("failed"),
                                    "skipped": job.get("skipped"),
                                }
                        accounts_list = fetch_accounts()
                    refreshed_subscription = False
                    for account in accounts_list:
                        if not isinstance(account, dict) or not account.get("id"):
                            continue
                        subscription = account.get("subscription") or {}
                        if subscription.get("status") != "ok" or stale(subscription.get("updatedAt"), 3600):
                            _http_json(
                                ROBIN_BASE + f"/admin/api/accounts/{account['id']}/subscription",
                                method="POST", body={}, headers=auth_headers,
                                opener=opener, timeout=30)
                            refreshed_subscription = True
                    if refreshed_subscription:
                        accounts_list = fetch_accounts()
                result["accounts"] = _sanitize(accounts_list)
                st, overview = _http_json(ROBIN_BASE + "/admin/api/overview", headers=auth_headers, opener=opener)
                if isinstance(overview, dict):
                    result["service"]["uptimeSeconds"] = overview.get("uptimeSeconds")
                    if overview.get("quotaRefresh") is not None:
                        result["service"]["quotaRefresh"] = overview.get("quotaRefresh")
        result["ok"] = True
        return result

    return _cached_usage("robin", 30, produce)


def _pg_usage(force=False):
    def produce():
        result = {"ok": False, "service": {}, "accounts": [], "today": {}}
        import http.cookiejar
        jar = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(jar),
        )
        headers = {"Origin": PG_BASE, "Referer": PG_BASE + "/"}
        env = {}
        try:
            with open(PG_ENV_FILE, encoding="utf-8") as f:
                for ln in f:
                    if "=" in ln and not ln.lstrip().startswith("#"):
                        key, value = ln.split("=", 1)
                        env[key.strip()] = value.strip().strip('"').strip("'")
        except OSError:
            env = {}
        if env.get("ADMIN_USERNAME") and env.get("ADMIN_PASSWORD"):
            login_headers = dict(headers)
            login_headers["Content-Type"] = "application/json"
            _http_json(
                PG_BASE + "/api/auth/login", method="POST",
                body={
                    "username": env.get("ADMIN_USERNAME", ""),
                    "password": env.get("ADMIN_PASSWORD", ""),
                    "remember": False,
                },
                headers=login_headers, opener=opener, timeout=20)
        st, status = _http_json(PG_BASE + "/api/status", headers=headers, opener=opener)
        if st != 200 or not isinstance(status, dict):
            result["error"] = f"pg status HTTP {st}"
            return result
        result["service"] = {
            "state": status.get("state"),
            "running": status.get("running"),
            "ready": status.get("ready"),
            "version": status.get("version"),
            "active_requests": status.get("active_requests"),
            "accounts": status.get("accounts"),
        }
        st, accounts = _http_json(PG_BASE + "/api/accounts", headers=headers, opener=opener)
        if isinstance(accounts, dict):
            result["accounts"] = _sanitize(accounts.get("accounts") or [])
        now = time.gmtime()
        day = time.strftime("%Y-%m-%d", now)
        nxt = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 86400))
        st, usage = _http_json(f"{PG_BASE}/api/usage?from={day}T00:00:00Z&to={nxt}T00:00:00Z", timeout=20, headers=headers, opener=opener)
        if isinstance(usage, dict):
            totals = usage.get("totals") or {}
            result["today"] = {
                "day_utc": day,
                "requests": totals.get("requests"),
                "succeeded": totals.get("succeeded"),
                "failed": totals.get("failed"),
                "rate_limited": totals.get("rate_limited"),
                "total_tokens": totals.get("total_tokens"),
                "input_tokens": totals.get("input_tokens"),
                "reasoning_tokens": totals.get("reasoning_tokens"),
                "reply_tokens": totals.get("reply_tokens"),
                "by_model": ((usage.get("groups") or {}).get("model")) or [],
                "recent": usage.get("recent"),
            }
        result["ok"] = True
        result["fetched_at"] = int(time.time())
        return result

    if force:
        _USAGE_CACHE.pop("pg", None)
    return _cached_usage("pg", 30, produce)


def _xeg_usage(force=False):
    def produce():
        cfg_path = "/opt/xeg-relay/config.json"
        admin_tok = ""
        try:
            with open(cfg_path, encoding="utf-8") as f:
                cfg = json.load(f)
            admin_tok = ((cfg.get("server") or {}).get("admin_token") or "").strip()
        except OSError:
            return {"ok": False, "error": "xeg-relay config not on this host"}
        except Exception as e:
            return {"ok": False, "error": f"xeg config read failed: {e}"}
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if admin_tok:
            st, data = _http_json(
                XEG_UPSTREAM + "/admin/state",
                timeout=15,
                headers={"X-Admin-Token": admin_tok},
                opener=opener,
            )
            if st == 200 and isinstance(data, dict):
                return {
                    "ok": True,
                    "account": data.get("account"),
                    "calls": data.get("calls"),
                    "last_call": data.get("last_call"),
                    "last_login": data.get("last_login"),
                    "usage": data.get("usage") or {},
                    "fetched_at": int(time.time()),
                }
            return {"ok": False, "error": f"xeg admin/state HTTP {st}"}
        st, health = _http_json(XEG_UPSTREAM + "/health", timeout=5, opener=opener)
        if st == 200 and isinstance(health, dict):
            return {
                "ok": True,
                "account": health.get("account"),
                "calls": health.get("calls"),
                "usage": {},
                "fetched_at": int(time.time()),
            }
        return {"ok": False, "error": f"xeg health HTTP {st}"}

    if force:
        _USAGE_CACHE.pop("xeg", None)
    return _cached_usage("xeg", 15, produce)


def flatten_for_agy(messages):
    system_parts, turns = [], []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role", "user"))
        text = content_to_text(msg.get("content"))
        if not text:
            continue
        if role in ("system", "developer"):
            system_parts.append(text)
        elif role == "assistant":
            turns.append(f"[assistant]\n{text}")
        else:
            turns.append(f"[user]\n{text}")
    parts = []
    if system_parts:
        parts.append("\n\n".join(system_parts))
    if turns:
        parts.append("以下是对话记录，请以 assistant 的身份继续回复最后一条 user 消息，只输出回复正文：\n\n" + "\n\n".join(turns))
    return "\n\n".join(parts)


class AgyRunner:
    """One agy turn per request over the official stream-json protocol.

    A spare process is kept pre-started so the CLI init (~4s) overlaps idle
    time instead of the request. The spare serves exactly one turn and is
    then replaced: a reused process would accumulate conversation context,
    which conflicts with the page sending the full history each request.
    Requests are serialized with a lock. Text deltas are forwarded to
    on_delta as they arrive (true streaming); tool steps are never forwarded.
    """

    # Model families whose tier is a name suffix. --effort conflicts with a
    # suffixed --model, so an effort request is mapped onto the suffix.
    TIER_FAMILIES = {
        "gemini-4-neon": ["low", "medium", "high", "xhigh"],
        "gemini-4-carbon": ["low", "medium", "high"],
        "gemini-4-hydrogen": ["low", "medium", "high", "xhigh"],
        "claude-opus-5-5": ["low", "medium", "high"],
        "claude-sonnet-5-5": ["low", "medium", "high"],
    }
    TIER_ORDER = ["low", "medium", "high", "xhigh", "max"]

    def __init__(self):
        self.lock = threading.Lock()
        self.spares = {}  # (model, mode) -> (proc, lines queue, stderr tail, mode)
        self._spare_since = {}  # (model, mode) -> spawn time, for idle reaping
        self._last_model = AGY_DEFAULT_MODEL
        self._models_cache = (0.0, None)
        threading.Thread(target=self._reap_loop, daemon=True).start()

    def _drop_spare(self, key):
        self._spare_since.pop(key, None)
        entry = self.spares.pop(key, None)
        if entry is not None:
            self._kill(entry)

    def _reap_loop(self):
        # Spares spawned while the proxy is still coming up (e.g. right
        # after a VM restart) exit immediately and sit as zombies until
        # the next request polls them. Reap dead spares promptly and
        # re-warm once the proxy is healthy. Spares idle past the TTL are
        # reaped without re-warming (lazy warm on the next request) so an
        # idle bridge frees their ~130MB each.
        while True:
            time.sleep(30)
            try:
                reaped_dead = False
                now = time.time()
                with self.lock:
                    for key, entry in list(self.spares.items()):
                        if entry[0].poll() is not None:
                            self._drop_spare(key)
                            log(f"agy spare reaped (model {key[0]}, mode {key[1]})")
                            reaped_dead = True
                        elif now - self._spare_since.get(key, now) > AGY_SPARE_IDLE_TTL:
                            self._drop_spare(key)
                            log(f"agy spare idle-reaped (model {key[0]}, mode {key[1]}, "
                                f"idle>{AGY_SPARE_IDLE_TTL}s)")
                if reaped_dead and _proxy_healthy():
                    self._warm_spare()
            except Exception:
                pass

    def _spawn(self, model, effort, mode=None):
        if mode is None:
            mode = _agy_mode()
        # rp-lite: custom agent with no tools (see rp-lite-agent.md beside
        # this file; installed to ~/.gemini/config/agents/). Cuts agy's
        # injected system context from ~9.1k to ~1.9k input tokens.
        _ensure_rp_lite_agent()
        cmd = [AGY_BIN, "--input-format", "stream-json", "--output-format", "stream-json",
               "--agent", "rp-lite"]
        if model:
            cmd += ["--model", model]
        if effort:
            cmd += ["--effort", effort]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
            cwd=CLEANROOM,
            env=agy_env(mode),
        )
        lines = queue.Queue()
        tail = collections.deque(maxlen=50)

        def pump_stdout():
            for line in proc.stdout:
                lines.put(line)
            lines.put(None)

        def pump_stderr():
            for line in proc.stderr:
                tail.append(line)

        threading.Thread(target=pump_stdout, daemon=True).start()
        threading.Thread(target=pump_stderr, daemon=True).start()
        log(f"agy started (pid {proc.pid}, model {model or 'default'}, mode {mode})")
        return proc, lines, tail, mode

    @staticmethod
    def _kill(entry):
        if entry is None:
            return
        proc = entry[0]
        try:
            proc.stdin.close()
        except OSError:
            pass
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def _warm_spare(self):
        if not AGY_SPARE_ENABLED or _agy_forced() == "off":
            return
        def warm():
            with self.lock:
                mode = _agy_mode()
                # Warm neon's slots plus the most recently used model.
                # Spares are keyed (model, mode, slot); idle spares are
                # reaped by TTL, so resident spares track recent use.
                targets = []
                for m, n in AGY_WARM_SLOTS.items():
                    targets += [(m, s) for s in range(n)]
                last = self._last_model or AGY_DEFAULT_MODEL
                if (last, 0) not in targets:
                    targets.append((last, 0))
                for target, slot in targets:
                    key = (target, mode, slot)
                    existing = self.spares.get(key)
                    if existing is not None and existing[0].poll() is None:
                        continue
                    if existing is not None:
                        self._drop_spare(key)
                    try:
                        self.spares[key] = self._spawn(target, None, mode)
                        self._spare_since[key] = time.time()
                    except OSError as e:
                        log(f"agy spare warm failed for {target}: {e}")
                while len(self.spares) > AGY_SPARE_CAP:
                    cands = [k for k in self.spares if k[0] not in AGY_WARM_SLOTS]
                    if not cands:
                        break
                    self._drop_spare(cands[0])

        threading.Thread(target=warm, daemon=True).start()

    def _take_spare(self, model, mode):
        """Pop a live spare for (model, mode) from any slot, else None."""
        with self.lock:
            for key in [k for k in self.spares if k[0] == model and k[1] == mode]:
                entry = self.spares.pop(key)
                self._spare_since.pop(key, None)
                if entry[0].poll() is None:
                    return entry
                self._kill(entry)
            return None

    def resolve_model(self, requested, effort=None):
        """Returns (model, effort_to_pass).

        Tiered families carry effort in the model-name suffix; --effort
        conflicts with a suffixed --model, so an effort request remaps the
        suffix (clamped to the family's available tiers) and no --effort
        flag is passed.
        """
        ids = self.list_models()
        family = None
        tier = None
        for fam, tiers in self.TIER_FAMILIES.items():
            if requested == fam:
                family, tier = fam, "high"
                break
            if requested.startswith(fam + "-"):
                suffix = requested[len(fam) + 1:]
                if suffix in tiers:
                    family, tier = fam, suffix
                    break
        if family is not None:
            if effort in self.TIER_ORDER:
                tiers = self.TIER_FAMILIES[family]
                if effort in tiers:
                    tier = effort
                else:
                    want = self.TIER_ORDER.index(effort)
                    below = [t for t in tiers if self.TIER_ORDER.index(t) <= want]
                    tier = below[-1] if below else tiers[0]
            return f"{family}-{tier}", None
        if requested in ids:
            return requested, effort
        if requested in AGY_MODEL_ALIASES:
            return AGY_MODEL_ALIASES[requested], None
        return AGY_DEFAULT_MODEL, None

    def list_models(self):
        now = time.time()
        cached_at, cached = self._models_cache
        if cached and now - cached_at < 600:
            return cached
        ids = []
        modes = _agy_modes()
        for mode in modes:
            try:
                r = subprocess.run(
                    [AGY_BIN, "models"], capture_output=True, text=True,
                    timeout=30, env=agy_env(mode), cwd=CLEANROOM,
                )
                for ln in (r.stdout or "").splitlines():
                    parts = ln.split()
                    if parts and "-" in parts[0] and "Fetching" not in ln:
                        ids.append(parts[0])
            except (OSError, subprocess.TimeoutExpired):
                ids = []
            if ids:
                break
        if not ids:
            ids = list(AGY_FALLBACK_MODELS)
        self._models_cache = (now, ids)
        return ids

    def _turn(self, entry, prompt, on_delta, state, timeout=None, cancel_event=None):
        proc, lines, tail, _mode = entry
        msg = {"event": "user", "message": {"role": "user", "content": prompt}}
        try:
            proc.stdin.write(json.dumps(msg, ensure_ascii=False) + "\n")
            proc.stdin.flush()
        except (OSError, ValueError) as e:
            raise BridgeError(f"failed to write to agy: {e}")
        effective_timeout = AGY_TIMEOUT if timeout is None else timeout
        deadline = time.monotonic() + effective_timeout
        parts = []
        while True:
            if cancel_event is not None and cancel_event.is_set():
                raise BridgeError("agy cancelled")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise BridgeError(f"agy timed out after {effective_timeout}s")
            wait_s = min(remaining, 0.5) if cancel_event is not None else remaining
            try:
                line = lines.get(timeout=wait_s)
            except queue.Empty:
                if cancel_event is not None and cancel_event.is_set():
                    raise BridgeError("agy cancelled")
                if time.monotonic() >= deadline:
                    raise BridgeError(f"agy timed out after {effective_timeout}s")
                continue
            if line is None:
                rc = proc.wait()
                detail = "".join(tail).strip()[-1000:]
                raise BridgeError(f"agy exited with code {rc}: {detail}")
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(ev, dict):
                continue
            if ev.get("event") == "step_update":
                su = ev.get("step_update") or {}
                delta = su.get("text_delta")
                if su.get("step_type") == "agent_response" and isinstance(delta, str) and delta:
                    parts.append(delta)
                    state["emitted"] = True
                    if on_delta is not None:
                        on_delta(delta)
            elif ev.get("event") == "result":
                result = ev.get("result") or {}
                usage = result.get("usage") or {}
                if result.get("status") == "ERROR":
                    err = str(result.get("error") or "agy error")
                    if "Eligibility" in err or "loadCodeAssist" in err or "Forbidden" in err:
                        err = "AGY 资格检查未通过（出口 IP 或账号验证问题）：" + err
                    raise BridgeError(err)
                text = result.get("response")
                if not isinstance(text, str) or not text:
                    text = "".join(parts)
                if not text.strip():
                    raise BridgeError("agy returned empty output")
                return text, usage

    def run(self, prompt, model, effort, on_delta=None, timeout=None, cancel_event=None):
        """Returns (text, usage). Raises BridgeError on failure.

        Hard proxy (agy-mode.txt "proxy"): proxy only, no direct retry.
        Auto mode: when a proxy-mode turn fails before any delta was
        emitted (eligibility/connection failures happen before
        generation), retries once direct.
        """
        # Turns run concurrently (each on its own agy process); the lock
        # only guards spare bookkeeping. 2026-12-10: serialized turns
        # would make neon's 3 spares useless for parallel chores.
        if _agy_forced() == "off":
            raise BridgeError("agy bridge disabled by owner")
        modes = _agy_modes()
        last_err = None
        for attempt_mode in modes:
            if cancel_event is not None and cancel_event.is_set():
                raise BridgeError("agy cancelled")
            entry = None
            if not effort:
                entry = self._take_spare(model, attempt_mode)
                if entry is not None:
                    log(f"agy spare hit (model {model}, mode {attempt_mode})")
            if entry is None:
                try:
                    entry = self._spawn(model, effort, attempt_mode)
                except OSError as e:
                    raise BridgeError(f"failed to start agy: {e}")
            state = {"emitted": False}
            try:
                return self._turn(entry, prompt, on_delta, state, timeout=timeout, cancel_event=cancel_event)
            except BridgeError as e:
                last_err = e
                if cancel_event is not None and cancel_event.is_set():
                    raise
                if attempt_mode == "proxy" and not state["emitted"] and len(modes) > 1:
                    log(f"agy proxy-mode turn failed before output ({e}); retrying direct")
                    continue
                raise
            finally:
                self._kill(entry)
                with self.lock:
                    self._last_model = model
                self._warm_spare()
        raise last_err or BridgeError("agy run failed")


AGY = AgyRunner()





# ---- Admin surface ---------------------------------------------------------
ADMIN_PASS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "admin-pass.txt")
MIHOMO_CTRL = "http://127.0.0.1:9090"
BRIDGE_STARTED_AT = time.time()

def _admin_key_ok(handler):
    try:
        with open(ADMIN_PASS_FILE, encoding="utf-8") as f:
            want = f.read().strip()
    except OSError:
        return False
    got = (handler.headers.get("X-Admin-Key") or "").strip()
    return bool(want) and got == want

def _mihomo_json(path, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(MIHOMO_CTRL + path, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=10) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}

class Handler(BaseHTTPRequestHandler):
    server_version = "cc-bridge/1.0"

    def log_message(self, fmt, *args):
        sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

    def _send_json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _error(self, status, message, etype):
        self._send_json(status, {"error": {"message": message, "type": etype}})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _is_pg_key(self):
        if not PG_KEY or PG_KEY == TOKEN:
            return False
        auth = (self.headers.get("Authorization") or "").strip()
        return auth == f"Bearer {PG_KEY}"

    def _authorized(self, allow_pg_key=False):
        if self._is_pg_key():
            return bool(allow_pg_key)
        if not TOKEN:
            return True
        auth = self.headers.get("Authorization") or ""
        if not auth:
            return True  # loopback-only listener; relayRun calls without token
        return auth == f"Bearer {TOKEN}"

    def _auth_error(self):
        if self._is_pg_key():
            self._error(403, "pg key is restricted to pg routes only", "permission_error")
        else:
            self._error(401, "unauthorized", "authentication_error")

    def _send_raw(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type or "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _img_forward(self, method):
        if self._is_pg_key():
            self._auth_error()
            return
        path = self.path.split("?", 1)[0]
        upstream_path = IMG_ROUTES.get(path)
        if upstream_path is None:
            self._error(404, "not found", "not_found")
            return
        if not IMG_PROXY:
            self._error(503, "image relay not configured", "relay_error")
            return
        body = None
        if method == "POST":
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            body = self.rfile.read(length) if length > 0 else b"{}"
        req = urllib.request.Request(IMG_UPSTREAM + upstream_path, data=body, method=method)
        auth = self.headers.get("Authorization")
        if auth:
            req.add_header("Authorization", auth)
        ctype = self.headers.get("Content-Type")
        if ctype:
            req.add_header("Content-Type", ctype)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": IMG_PROXY, "https": IMG_PROXY}))
        try:
            with opener.open(req, timeout=300) as resp:
                self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(502, f"image upstream unreachable: {e}", "upstream_error")



    def _muse_queue(self, method, payload=None):
        """Queue the request for the Muse agent and wait for its reply file.

        Same pattern as the Si live-presence system: the page posts RP text,
        the agent picks it up, answers as Si with memory, and the reply goes
        back to the page. Request and reply are JSON files in MUSE_QUEUE_DIR.
        """
        path = self.path.split("?", 1)[0]
        if not self._authorized():
            self._auth_error()
            return
        if method == "GET":
            self._send_json(200, {"data": [{"id": "muse-si", "object": "model"}]})
            return
        if payload is None:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                payload = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, json.JSONDecodeError):
                self._error(400, "invalid JSON body", "invalid_request_error")
                return
        messages = payload.get("messages") if isinstance(payload, dict) else None
        if not isinstance(messages, list) or not messages:
            self._error(400, "messages must be a non-empty array", "invalid_request_error")
            return
        os.makedirs(MUSE_QUEUE_DIR, exist_ok=True)
        rid = uuid.uuid4().hex
        req_path = os.path.join(MUSE_QUEUE_DIR, f"req-{rid}.json")
        resp_path = os.path.join(MUSE_QUEUE_DIR, f"resp-{rid}.json")
        with open(req_path, "w", encoding="utf-8") as f:
            json.dump({"id": rid, "created": int(time.time()), "request": payload}, f, ensure_ascii=False)
        log(f"muse queue request {rid} queued")
        deadline = time.time() + MUSE_QUEUE_TIMEOUT
        reply = None
        while time.time() < deadline:
            if os.path.exists(resp_path):
                try:
                    with open(resp_path, encoding="utf-8") as f:
                        reply = json.load(f).get("content")
                except (ValueError, OSError):
                    reply = None
                if reply is not None:
                    break
            time.sleep(0.5)
        for fp in (req_path, resp_path):
            try:
                os.remove(fp)
            except OSError:
                pass
        if reply is None:
            self._error(504, "muse agent did not answer in time", "upstream_error")
            return
        cid = "chatcmpl-" + rid
        created = int(time.time())
        model = payload.get("model") or "muse-si"
        if payload.get("stream"):
            self._send_sse_frames(cid, created, model, reply)
            return
        self._send_json(200, {
            "id": cid,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": reply},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        })

    def _muse_forward(self, method):
        path = self.path.split("?", 1)[0]
        upstream_path = MUSE_ROUTES.get(path)
        if upstream_path is None:
            self._error(404, "not found", "not_found")
            return
        if not self._authorized():
            self._auth_error()
            return
        body = None
        stream = False
        if method == "POST":
            try:
                length = int(self.headers.get("Content-Length") or 0)
                payload = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, json.JSONDecodeError):
                self._error(400, "invalid JSON body", "invalid_request_error")
                return
            if not isinstance(payload, dict):
                self._error(400, "body must be a JSON object", "invalid_request_error")
                return
            if payload.get("model") not in MUSE_MODELS:
                payload["model"] = MUSE_DEFAULT_MODEL
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            stream = bool(payload.get("stream"))
            body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(MUSE_UPSTREAM + upstream_path, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        test_key = os.environ.get("MUSE_API_KEY")
        if test_key:
            req.add_header("Authorization", f"Bearer {test_key}")
        else:
            try:
                sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
                from dynamic_credentials import add_surrogate_to_request
                add_surrogate_to_request(req, "custom.meta-model-api", allowed_hosts=["api.meta.ai"])
            except Exception as e:
                self._error(503, f"muse route not configured: {e}", "relay_error")
                return
        # The muse route rides the VM egress like the image relay, never the
        # user's Claude proxy (that proxy serves CC only).
        if IMG_PROXY:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": IMG_PROXY, "https": IMG_PROXY}))
        else:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=300) as resp:
                if stream:
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.headers.get("Content-Type") or "text/event-stream")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in resp:
                        self.wfile.write(line)
                        self.wfile.flush()
                else:
                    self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(502, f"muse upstream unreachable: {e}", "upstream_error")

    def _pg_forward(self, method, payload=None):
        path = self.path.split("?", 1)[0]
        upstream_path = PG_ROUTES.get(path, "/v1/chat/completions")
        if not self._authorized(allow_pg_key=True):
            self._auth_error()
            return
        if not _require_proxy():
            self._error(503, "user proxy not in effect; pg route disabled", "proxy_error")
            return
        body = None
        stream = False
        if method == "POST":
            if payload is None:
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    payload = json.loads(self.rfile.read(length) or b"{}")
                except (ValueError, json.JSONDecodeError):
                    self._error(400, "invalid JSON body", "invalid_request_error")
                    return
                if not isinstance(payload, dict):
                    self._error(400, "body must be a JSON object", "invalid_request_error")
                    return
            if str(payload.get("model") or "").startswith("gemini-helium") and not payload.get("reasoning_effort"):
                payload["reasoning_effort"] = "xhigh"
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            stream = bool(payload.get("stream"))
            body = json.dumps(payload).encode("utf-8")
        key = _pg_api_key()
        if not key:
            self._error(503, "pg route not configured", "relay_error")
            return
        req = urllib.request.Request(PG_UPSTREAM + upstream_path, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        req.add_header("Authorization", f"Bearer {key}")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=600) as resp:
                if stream:
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.headers.get("Content-Type") or "text/event-stream")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in resp:
                        self.wfile.write(line)
                        self.wfile.flush()
                else:
                    self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(502, f"pg upstream unreachable: {e}", "upstream_error")

    def _robin_forward(self, method, payload=None):
        path = self.path.split("?", 1)[0]
        upstream_path = ROBIN_ROUTES.get(path, "/v1/chat/completions")
        if not self._authorized():
            self._auth_error()
            return
        if not _require_proxy():
            self._error(503, "user proxy not in effect; robin route disabled", "proxy_error")
            return
        body = None
        stream = False
        if method == "POST":
            if payload is None:
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    payload = json.loads(self.rfile.read(length) or b"{}")
                except (ValueError, json.JSONDecodeError):
                    self._error(400, "invalid JSON body", "invalid_request_error")
                    return
                if not isinstance(payload, dict):
                    self._error(400, "body must be a JSON object", "invalid_request_error")
                    return
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            stream = bool(payload.get("stream"))
            body = json.dumps(payload).encode("utf-8")
        key = _robin_api_key()
        if not key:
            self._error(503, "robin route not configured", "relay_error")
            return
        req = urllib.request.Request(ROBIN_UPSTREAM + upstream_path, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        req.add_header("Authorization", f"Bearer {key}")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=600) as resp:
                if stream:
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.headers.get("Content-Type") or "text/event-stream")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in resp:
                        self.wfile.write(line)
                        self.wfile.flush()
                else:
                    self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(502, f"robin upstream unreachable: {e}", "upstream_error")

    def _arena_forward(self, method, payload=None):
        path = self.path.split("?", 1)[0]
        upstream_path = ARENA_ROUTES.get(path, "/v1/chat/completions")
        if not self._authorized():
            self._auth_error()
            return
        body = None
        stream = False
        if method == "POST":
            if payload is None:
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    payload = json.loads(self.rfile.read(length) or b"{}")
                except (ValueError, json.JSONDecodeError):
                    self._error(400, "invalid JSON body", "invalid_request_error")
                    return
                if not isinstance(payload, dict):
                    self._error(400, "body must be a JSON object", "invalid_request_error")
                    return
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            stream = bool(payload.get("stream"))
            body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(ARENA_UPSTREAM + upstream_path, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        if not _arena_apply_credential(req):
            self._error(503, "arena route not configured (no Arena API key yet)", "relay_error")
            return
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=600) as resp:
                if stream:
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.headers.get("Content-Type") or "text/event-stream")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in resp:
                        self.wfile.write(line)
                        self.wfile.flush()
                else:
                    self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(502, f"arena upstream unreachable: {e}", "upstream_error")

    def _xeg_forward(self, method, payload=None):
        path = self.path.split("?", 1)[0]
        upstream_path = XEG_ROUTES.get(path, "/v1/chat/completions")
        if not self._authorized():
            self._auth_error()
            return
        body = None
        stream = False
        if method == "POST":
            if payload is None:
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    payload = json.loads(self.rfile.read(length) or b"{}")
                except (ValueError, json.JSONDecodeError):
                    self._error(400, "invalid JSON body", "invalid_request_error")
                    return
                if not isinstance(payload, dict):
                    self._error(400, "body must be a JSON object", "invalid_request_error")
                    return
            try:
                with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                    json.dump({"path": self.path, "req": payload}, _f, ensure_ascii=False)
            except Exception:
                pass
            stream = bool(payload.get("stream"))
            body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(XEG_UPSTREAM + upstream_path, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        try:
            with open(XEG_KEY_FILE, encoding="utf-8") as f:
                _xk = f.read().strip()
            if _xk:
                req.add_header("Authorization", "Bearer " + _xk)
        except OSError:
            pass
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=600) as resp:
                if stream:
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.headers.get("Content-Type") or "text/event-stream")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in resp:
                        self.wfile.write(line)
                        self.wfile.flush()
                else:
                    self._send_raw(resp.status, resp.read(), resp.headers.get("Content-Type"))
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read(), e.headers.get("Content-Type") if e.headers else None)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self._error(503, f"xeg relay not running yet: {e}", "relay_error")


    def _admin(self, method):
        if self._is_pg_key():
            self._auth_error()
            return
        if not _admin_key_ok(self):
            self._error(401, "bad admin key", "authentication_error")
            return
        path = self.path.split("?", 1)[0]
        qs = {}
        if "?" in self.path:
            for pair in self.path.split("?", 1)[1].split("&"):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    qs[k] = urllib.parse.unquote(v)
        payload = {}
        if method == "POST":
            try:
                length = int(self.headers.get("Content-Length") or 0)
                payload = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, json.JSONDecodeError):
                self._error(400, "invalid JSON body", "invalid_request_error")
                return
        if path == "/admin/status":
            nodes = []
            current = None
            try:
                sel = _mihomo_json("/proxies/%E5%AE%9D%E5%8F%AF%E6%A2%A6")
                current = sel.get("now")
                for name in sel.get("all", []):
                    if name.startswith("UR-"):
                        info = _mihomo_json("/proxies/" + urllib.parse.quote(name))
                        hist = info.get("history") or []
                        nodes.append({"name": name, "alive": bool(info.get("alive")),
                                      "delay": hist[-1].get("delay") if hist else None})
            except Exception as e:
                nodes = []
            xeg_up = False
            try:
                s = socket.create_connection(("127.0.0.1", 18910), timeout=2)
                s.close()
                xeg_up = True
            except OSError:
                pass
            pg_up = False
            try:
                s = socket.create_connection(("127.0.0.1", 2048), timeout=2)
                s.close()
                pg_up = True
            except OSError:
                pass
            self._send_json(200, {
                "bridge_pid": os.getpid(),
                "uptime_s": int(time.time() - BRIDGE_STARTED_AT),
                "agy_mode": _agy_mode() or "auto",
                "current_node": current,
                "nodes": nodes,
                "xeg_relay_up": xeg_up,
                "pg_up": pg_up,
                "models": len(_v1_model_entries()),
            })
            return
        if path == "/admin/agy-mode":
            mode = str(payload.get("mode") or "").strip()
            if mode not in ("direct", "proxy", "auto"):
                self._error(400, "mode must be direct/proxy/auto", "invalid_request_error")
                return
            with open(AGY_MODE_FILE, "w", encoding="utf-8") as f:
                f.write(mode if mode != "auto" else "")
            self._send_json(200, {"ok": True, "agy_mode": mode})
            return
        if path == "/admin/node":
            name = str(payload.get("name") or "").strip()
            if not name:
                self._error(400, "name required", "invalid_request_error")
                return
            try:
                _mihomo_json("/proxies/%E5%AE%9D%E5%8F%AF%E6%A2%A6", "PUT", {"name": name})
            except Exception as e:
                self._error(502, f"mihomo switch failed: {e}", "upstream_error")
                return
            self._send_json(200, {"ok": True, "current_node": name})
            return
        if path == "/admin/restart":
            svc = str(payload.get("service") or "").strip()
            if svc not in ("bridge", "mihomo", "pg"):
                self._error(400, "service must be bridge/mihomo/pg", "invalid_request_error")
                return
            unit = {"bridge": "cc-bridge", "mihomo": "mihomo", "pg": "pg"}[svc]
            if os.path.exists(f"/etc/systemd/system/{unit}.service"):
                subprocess.Popen(["sudo", "-n", "systemctl", "restart", unit],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            elif svc == "bridge":
                subprocess.Popen(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "start.sh")],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            elif svc == "pg":
                pg_dir = os.path.dirname(PG_ENV_FILE)
                subprocess.Popen(["bash", os.path.join(pg_dir, "start.sh")],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            else:
                subprocess.Popen(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "watchdog.sh")],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            self._send_json(200, {"ok": True, "restarting": svc})
            return
        if path == "/admin/logs":
            svc = qs.get("service", "bridge")
            try:
                lines = max(1, min(300, int(qs.get("lines", "80"))))
            except ValueError:
                lines = 80
            text = ""
            if svc == "bridge":
                logf = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bridge.log")
                try:
                    with open(logf, encoding="utf-8", errors="replace") as f:
                        text = "".join(f.readlines()[-lines:])
                except OSError as e:
                    text = f"(no bridge.log: {e})"
            elif svc == "pg":
                logf = os.path.join(os.path.dirname(PG_ENV_FILE), "pg.log")
                try:
                    with open(logf, encoding="utf-8", errors="replace") as f:
                        text = "".join(f.readlines()[-lines:])
                except OSError as e:
                    text = f"(no pg.log: {e})"
            else:
                try:
                    out = subprocess.run(["journalctl", "-u", "mihomo", "-n", str(lines), "--no-pager"],
                                         capture_output=True, text=True, timeout=10)
                    text = out.stdout or out.stderr
                except Exception:
                    logf = os.path.expanduser("~/workspace/custom-connectors/custom.clash-subscribe/run/mihomo.log")
                    try:
                        with open(logf, encoding="utf-8", errors="replace") as f:
                            text = "".join(f.readlines()[-lines:])
                    except OSError as e:
                        text = f"(no mihomo log: {e})"
            self._send_json(200, {"service": svc, "lines": text})
            return
        if path == "/admin/usage":
            self._send_json(200, _agy_usage())
            return
        if path == "/admin/quota-pool":
            force = qs.get("refresh") in ("1", "true", "yes")
            pg = _pg_usage(force=force)
            # Keep accounts payload compact for the admin UI (drop huge models list)
            pg_compact = dict(pg)
            if isinstance(pg.get("accounts"), list):
                pg_compact["accounts"] = [
                    {
                        "id": a.get("id") or a.get("label"),
                        "state": a.get("state"),
                        "enabled": a.get("enabled"),
                        "models_count": len(a.get("models") or []),
                        "egress": a.get("egress"),
                    }
                    for a in pg["accounts"] if isinstance(a, dict)
                ]
            self._send_json(200, {
                "fetched_at": int(time.time()),
                "agy": _agy_usage(),
                "xeg": _xeg_usage(force=force),
                "pg": pg_compact,
            })
            return
        if path == "/admin/xeg-status":
            relay = None
            try:
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                with opener.open("http://127.0.0.1:18910/health", timeout=5) as resp:
                    relay = json.loads(resp.read().decode("utf-8", "ignore") or "{}")
            except Exception:
                relay = None
            proxy_mode = None
            try:
                with open("/opt/xeg-relay/config.json", encoding="utf-8") as f:
                    proxy_mode = "proxy" if (json.load(f).get("upstream") or {}).get("proxy") else "direct"
            except Exception:
                proxy_mode = None
            group = {"now": None, "auto_now": None, "nodes": []}
            try:
                sel = _mihomo_json("/proxies/XEG%E4%B8%93%E7%94%A8")
                group["now"] = sel.get("now")
                auto = _mihomo_json("/proxies/XEG%E8%87%AA%E5%8A%A8")
                group["auto_now"] = auto.get("now")
                for name in sel.get("all", []):
                    if name == "XEG自动":
                        continue
                    info = _mihomo_json("/proxies/" + urllib.parse.quote(name))
                    hist = info.get("history") or []
                    group["nodes"].append({"name": name, "alive": bool(info.get("alive")),
                                            "delay": hist[-1].get("delay") if hist else None})
            except Exception:
                pass
            self._send_json(200, {"relay": relay, "proxy_mode": proxy_mode, "group": group})
            return
        if path == "/admin/xeg-node":
            name = str(payload.get("name") or "").strip()
            if not name:
                self._error(400, "name required", "invalid_request_error")
                return
            try:
                _mihomo_json("/proxies/XEG%E4%B8%93%E7%94%A8", "PUT", {"name": name})
            except Exception as e:
                self._error(502, f"mihomo switch failed: {e}", "upstream_error")
                return
            self._send_json(200, {"ok": True, "xeg_node": name})
            return
        if path == "/admin/xeg-proxy":
            mode = str(payload.get("mode") or "").strip()
            if mode not in ("proxy", "direct"):
                self._error(400, "mode must be proxy/direct", "invalid_request_error")
                return
            cfg_path = "/opt/xeg-relay/config.json"
            if not os.path.exists(cfg_path):
                self._error(400, "xeg relay not on this host", "invalid_request_error")
                return
            try:
                with open(cfg_path, encoding="utf-8") as f:
                    cfg = json.load(f)
                cfg.setdefault("upstream", {})["proxy"] = "http://127.0.0.1:7890" if mode == "proxy" else ""
                with open(cfg_path, "w", encoding="utf-8") as f:
                    json.dump(cfg, f, ensure_ascii=False, indent=2)
                os.chmod(cfg_path, 0o600)
            except Exception as e:
                self._error(502, f"config write failed: {e}", "upstream_error")
                return
            subprocess.Popen(["sudo", "-n", "systemctl", "restart", "xeg-relay"],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self._send_json(200, {"ok": True, "proxy_mode": mode})
            return
        self._error(404, "unknown admin path", "not_found")

    def _v1_models(self):
        if not self._authorized(allow_pg_key=True):
            self._auth_error()
            return
        if self._is_pg_key():
            created = int(time.time())
            data = [{
                "id": f"pg/{m}",
                "object": "model",
                "created": created,
                "owned_by": "pg",
                "channel": "pg",
            } for m in PG_MODELS]
            self._send_json(200, {"object": "list", "data": data})
            return
        self._send_json(200, {"object": "list", "data": _v1_model_entries()})

    def _usage(self, kind):
        if not self._authorized():
            self._auth_error()
            return
        if kind == "agy":
            self._send_json(200, _agy_usage())
        elif kind == "robin":
            self._send_json(200, _robin_usage())
        elif kind == "pg":
            self._send_json(200, _pg_usage())
        else:
            self._send_json(200, {
                "fetched_at": int(time.time()),
                "agy": _agy_usage(),
                "robin": _robin_usage(),
                "pg": _pg_usage(),
            })

    def _agy(self, method, req=None):
        path = self.path.split("?", 1)[0]
        if not self._authorized():
            self._auth_error()
            return
        if _agy_forced() == "proxy" and not _proxy_healthy():
            self._error(503, "user proxy not in effect; agy route disabled", "proxy_error")
            return
        if method == "GET":
            data = [{"id": m, "object": "model", "owned_by": "agy"} for m in AGY.list_models()
                    if not m.startswith(AGY_HIDDEN_PREFIXES)]
            self._send_json(200, {"object": "list", "data": data})
            return
        if req is None:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                req = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, json.JSONDecodeError):
                self._error(400, "invalid JSON body", "invalid_request_error")
                return
        if not isinstance(req, dict):
            self._error(400, "body must be a JSON object", "invalid_request_error")
            return
        try:
            import time as _t
            with open(os.path.join(BRIDGE_DIR, "last-request.json"), "w") as _f:
                json.dump({"ts": _t.time(), "path": self.path, "req": req}, _f, ensure_ascii=False)
        except Exception:
            pass
        messages = req.get("messages")
        if not isinstance(messages, list) or not messages:
            self._error(400, "messages must be a non-empty array", "invalid_request_error")
            return
        prompt = flatten_for_agy(messages)
        if not prompt:
            self._error(400, "messages carry no text", "invalid_request_error")
            return
        effort = req.get("reasoning_effort") or req.get("effort")
        effort = effort if effort in AGY_EFFORTS else None
        model, effort = AGY.resolve_model(str(req.get("model") or ""), effort)
        cid = "chatcmpl-" + uuid.uuid4().hex
        created = int(time.time())

        if req.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()

            def sse(obj):
                self.wfile.write(("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8"))
                self.wfile.flush()

            def chunk(delta, finish, usage=None):
                obj = {
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                }
                if usage is not None:
                    obj["usage"] = usage
                return obj

            try:
                sse(chunk({"role": "assistant", "content": ""}, None))
                _text, usage = AGY.run(prompt, model, effort, on_delta=lambda d: sse(chunk({"content": d}, None)))
                usage_obj = {
                    "prompt_tokens": usage.get("input_tokens", 0),
                    "completion_tokens": usage.get("output_tokens", 0),
                    "total_tokens": usage.get("total_tokens", 0),
                }
                sse(chunk({}, "stop", usage_obj))
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                log("agy stream client disconnected")
            except BridgeError as e:
                try:
                    sse({"error": {"message": str(e), "type": "upstream_error"}})
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
            return

        try:
            text, usage = AGY.run(prompt, model, effort)
        except BridgeError as e:
            self._error(502, str(e), "upstream_error")
            return
        self._send_json(200, {
            "id": cid,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": text.strip()},
                "finish_reason": "stop",
            }],
            "usage": {
                "prompt_tokens": usage.get("input_tokens", 0),
                "completion_tokens": usage.get("output_tokens", 0),
                "total_tokens": usage.get("total_tokens", 0),
            },
        })


    def do_PUT(self):
        self._error(404, "not found", "not_found")

    def do_DELETE(self):
        self._error(404, "not found", "not_found")

    def do_PATCH(self):
        self._error(404, "not found", "not_found")

    def _relay_jobs_get(self, path):
        if self._is_pg_key():
            self._auth_error()
            return
        # GET /v1/relay/jobs/{id}?offset=N&waitMs=M
        job_id = path[len("/v1/relay/jobs/"):]
        with RELAY_JOBS_LOCK:
            job = RELAY_JOBS.get(job_id)
        if job is None:
            self._send_json(200, {"found": False, "id": job_id})
            return
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        try:
            offset = max(0, int((query.get("offset") or ["0"])[0]))
        except ValueError:
            offset = 0
        try:
            wait_ms = min(20000, max(0, int((query.get("waitMs") or ["0"])[0])))
        except ValueError:
            wait_ms = 0
        self._send_json(200, job.snapshot(offset, wait_ms))

    def do_GET(self):
        if self.path.split("?", 1)[0].startswith("/v1/relay/jobs/"):
            self._relay_jobs_get(self.path.split("?", 1)[0])
        elif self.path.split("?", 1)[0] == "/health":
            self._send_json(200, {"ok": True})
        elif self.path.split("?", 1)[0] == "/v1/models":
            self._v1_models()
        elif self.path.split("?", 1)[0] == "/v1/usage":
            self._usage("all")
        elif self.path.split("?", 1)[0] == "/agy/v1/usage":
            self._usage("agy")
        elif self.path.split("?", 1)[0] == "/robin/v1/usage":
            self._usage("robin")
        elif self.path.split("?", 1)[0] == "/pg/v1/usage":
            self._usage("pg")
        elif self.path.split("?", 1)[0] in AGY_ROUTES:
            self._agy("GET")
        elif self.path.split("?", 1)[0] in MUSE_QUEUE_ROUTES:
            self._muse_queue("GET")
        elif self.path.split("?", 1)[0] in PG_ROUTES:
            self._pg_forward("GET")
        elif self.path.split("?", 1)[0] in ROBIN_ROUTES:
            self._robin_forward("GET")
        elif self.path.split("?", 1)[0] in ARENA_ROUTES:
            self._arena_forward("GET")
        elif self.path.split("?", 1)[0] in XEG_ROUTES:
            self._xeg_forward("GET")
        elif self.path.split("?", 1)[0].startswith("/admin/"):
            self._admin("GET")
        elif self.path.split("?", 1)[0] in MUSE_ROUTES:
            self._muse_forward("GET")
        elif self.path.split("?", 1)[0] in IMG_ROUTES:
            self._img_forward("GET")
        else:
            self._error(404, "not found", "not_found")

    def do_POST(self):
        _p = self.path.split("?", 1)[0]
        if _p == "/v1/relay/jobs":
            if self._is_pg_key():
                self._auth_error()
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, json.JSONDecodeError):
                self._error(400, "invalid JSON body", "invalid_request_error")
                return
            payload = body.get("payload") if isinstance(body, dict) else None
            if not isinstance(payload, dict) or not payload.get("messages"):
                self._error(400, "payload.messages required", "invalid_request_error")
                return
            job = _relay_job_create(payload)
            self._send_json(200, {"jobId": job.id, "status": job.status})
            return
        if _p.startswith("/v1/relay/jobs/") and _p.endswith("/cancel"):
            if self._is_pg_key():
                self._auth_error()
                return
            job_id = _p[len("/v1/relay/jobs/"):-len("/cancel")]
            with RELAY_JOBS_LOCK:
                job = RELAY_JOBS.get(job_id)
            if job is not None:
                job.cancelled = True
                with job.cond:
                    job.cond.notify_all()
            self._send_json(200, {"ok": True, "found": job is not None})
            return
        if self.path.split("?", 1)[0] in AGY_ROUTES:
            self._agy("POST")
            return
        if self.path.split("?", 1)[0] in MUSE_QUEUE_ROUTES:
            self._muse_queue("POST")
            return
        if self.path.split("?", 1)[0] in PG_ROUTES:
            self._pg_forward("POST")
            return
        if self.path.split("?", 1)[0] in ROBIN_ROUTES:
            self._robin_forward("POST")
            return
        if self.path.split("?", 1)[0] in ARENA_ROUTES:
            self._arena_forward("POST")
            return
        if self.path.split("?", 1)[0] in XEG_ROUTES:
            self._xeg_forward("POST")
            return
        if self.path.split("?", 1)[0].startswith("/admin/"):
            self._admin("POST")
            return
            return
        if self.path.split("?", 1)[0] in MUSE_ROUTES:
            self._muse_forward("POST")
            return
        if self.path.split("?", 1)[0] in IMG_ROUTES:
            self._img_forward("POST")
            return
        if self.path.split("?", 1)[0] != "/v1/chat/completions":
            self._error(404, "not found", "not_found")
            return
        if not self._authorized(allow_pg_key=True):
            self._auth_error()
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, json.JSONDecodeError):
            self._error(400, "invalid JSON body", "invalid_request_error")
            return
        if not isinstance(req, dict):
            self._error(400, "body must be a JSON object", "invalid_request_error")
            return
        if self._is_pg_key():
            _raw_model = str(req.get("model") or "")
            _pchan, _prest = (_raw_model.split("/", 1) if "/" in _raw_model else ("", ""))
            if _pchan != "pg" or not _prest:
                self._auth_error()
                return
            if _prest not in PG_MODELS:
                self._error(404, f"model pg/{_prest} not found; GET /pg/v1/models lists PG models", "model_not_found")
                return
            messages = req.get("messages")
            if not isinstance(messages, list) or not messages:
                self._error(400, "messages must be a non-empty array", "invalid_request_error")
                return
            req["model"] = _prest
            self._pg_forward("POST", payload=req)
            return
        messages = req.get("messages")
        if not isinstance(messages, list) or not messages:
            self._error(400, "messages must be a non-empty array", "invalid_request_error")
            return

        # Unified /v1 routing: dispatch by the model's owning channel.
        # Exact Claude channel ids win over AGY aliases of the same name
        # (claude-opus-5-5 is the Claude channel's id; AGY's is
        # claude-opus-5-5-high). Aliases still resolve on /agy/v1 itself.
        model_name = str(req.get("model") or "")
        _chan = ""
        if "/" in model_name:
            _chan, _rest = model_name.split("/", 1)
            if _chan in ("claude", "muse", "agy", "pg", "robin", "arena", "xeg", "xiebanle") and _rest:
                model_name = _rest
                req["model"] = _rest
            else:
                _chan = ""
        if model_name == "muse-si" and _chan in ("", "muse"):
            self._muse_queue("POST", payload=req)
            return
        # An explicit channel prefix wins over name collisions: claude-*
        # ids exist in both the Claude and XEG channels, so xeg/claude-*
        # must reach XEG, not the Claude CLI route. A prefixed request is
        # validated inside its own channel only and never falls through
        # to bare-name matching in another channel.
        if _chan:
            if _chan == "xeg" and model_name in XEG_MODELS:
                self._xeg_forward("POST", payload=req)
                return
            if _chan == "agy" and (model_name in AGY_MODEL_ALIASES or model_name in set(AGY.list_models())):
                self._agy("POST", req=req)
                return
            if _chan == "pg" and model_name in PG_MODELS:
                self._pg_forward("POST", payload=req)
                return
            if _chan == "robin" and model_name in ROBIN_MODELS:
                self._robin_forward("POST", payload=req)
                return
            if _chan == "arena" and model_name in ARENA_MODELS:
                self._arena_forward("POST", payload=req)
                return
            if _chan == "claude" and model_name in CLAUDE_MODELS:
                pass  # Claude channel: fall through to the Claude route below
            elif _chan == "xiebanle":
                self._error(400, f"model {model_name} is an image model; use POST /img/v1/images/generations", "invalid_request_error")
                return
            else:
                self._error(404, f"model {_chan}/{model_name} not found; GET /v1/models lists every channel's models", "model_not_found")
                return
        if model_name in CLAUDE_MODELS:
            pass  # Claude channel: fall through to the Claude route below
        elif model_name in AGY_MODEL_ALIASES or model_name in set(AGY.list_models()):
            self._agy("POST", req=req)
            return
        elif model_name in PG_MODELS:
            self._pg_forward("POST", payload=req)
            return
        elif model_name in ROBIN_MODELS:
            self._robin_forward("POST", payload=req)
            return
        elif model_name in ARENA_MODELS:
            self._arena_forward("POST", payload=req)
            return
        elif model_name in XEG_MODELS:
            self._xeg_forward("POST", payload=req)
            return
        if model_name in _img_model_ids():
            self._error(400, f"model {model_name} is an image model; use POST /img/v1/images/generations", "invalid_request_error")
            return
        if model_name and model_name not in CLAUDE_MODELS:
            self._error(404, f"model {model_name} not found; GET /v1/models lists every channel's models", "model_not_found")
            return

        prompt = build_prompt(messages)
        if not _proxy_reachable():
            self._error(503, "user proxy not in effect; chat route disabled", "proxy_error")
            return
        try:
            reply = run_claude(prompt)
        except BridgeError as e:
            self._error(502, str(e), "upstream_error")
            return

        cid = "chatcmpl-" + uuid.uuid4().hex
        created = int(time.time())
        model = req.get("model") or MODEL_NAME

        if req.get("stream"):
            self._send_sse(cid, created, model, reply)
            return

        self._send_json(200, {
            "id": cid,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": reply},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        })

    def _send_sse_frames(self, cid, created, model, reply):
        # The muse agent answers in one whole piece, so streaming here means
        # slicing that finished reply into SSE frames for the page. The first
        # frame still waits for the full reply to exist; it only spares the
        # page a single giant chunk.
        def chunk(delta, finish):
            return {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()

        def sse(obj):
            self.wfile.write(("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8"))
            self.wfile.flush()

        try:
            sse(chunk({"role": "assistant", "content": ""}, None))
            step = 16
            for i in range(0, len(reply), step):
                sse(chunk({"content": reply[i:i + step]}, None))
            sse(chunk({}, "stop"))
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            log("muse stream client disconnected")

    def _send_sse(self, cid, created, model, reply):
        def chunk(delta, finish):
            return {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }

        events = [
            chunk({"role": "assistant", "content": reply}, None),
            chunk({}, "stop"),
        ]
        body = "".join(
            "data: " + json.dumps(ev, ensure_ascii=False) + "\n\n" for ev in events
        ) + "data: [DONE]\n\n"
        data = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


# --- Relay jobs: bridge-buffered streaming runs ---------------------------
# The page relay used to need a long-lived server action (relayRun) to keep
# an upstream generation alive while the wrapper polled. The bridge is a
# resident process, so it can own that lifetime instead: relaySubmit hands
# the payload to POST /v1/relay/jobs, a thread here runs the unified
# /v1/chat/completions route with stream:true and buffers the text, and
# relayGet reads deltas from GET /v1/relay/jobs/{id}. One slow-link round
# trip (the separate relayRun call) disappears from every chat turn.
RELAY_JOBS = {}
RELAY_JOBS_LOCK = threading.Lock()
RELAY_JOB_TTL_S = 1800


class RelayJob:
    def __init__(self, job_id, payload):
        self.id = job_id
        self.payload = payload
        self.text = ""
        self.status = "running"  # running | done | error | cancelled
        self.model = None
        self.usage = None
        self.finish_reason = None
        self.http_status = None
        self.error = None
        self.created = time.time()
        self.cond = threading.Condition()
        self.cancelled = False
        self.kind = "OTHER"      # MAIN_RP | HOUSEKEEPING | OTHER
        self.subtype = None      # e.g. stateAuto | maybeMem | recap | archiving | auxContext | mem-voice

    def snapshot(self, offset, wait_ms):
        deadline = time.time() + max(0, wait_ms) / 1000.0
        with self.cond:
            while True:
                if self.status != "running" or len(self.text) > offset:
                    break
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                self.cond.wait(timeout=min(remaining, 0.5))
            reset = offset > len(self.text)
            delta = self.text if reset else self.text[offset:]
            return {
                "found": True,
                "id": self.id,
                "status": self.status,
                "delta": delta,
                "length": len(self.text),
                "reset": reset,
                "model": self.model,
                "usage": self.usage,
                "finishReason": self.finish_reason,
                "httpStatus": self.http_status,
                "error": self.error,
            }


# 2026-12-10 neon chores (her order): page housekeeping calls (recap,
# archiving, state bar, memory extraction, option/dice helpers) carry
# stable instruction signatures from shu-page.txt and must not burn
# Claude quota. Relay jobs matching a marker are rerouted to neon;
# chat turns never contain these phrases. Offstage ("off") calls pass
# their own system text (no auxContext marker) and stay untouched.
CHORE_MARKERS = [
    ("auxContext", "你做的是文字整理"),
    ("state", "你是场记："),
    ("recap", "把 <对话> 记成一条小结"),
    ("archiving", "把这个已结束的场景连成一段概括"),
    ("mem-voice", "最近的几条回复写得像不像本人"),
]
CHORE_MODEL = "gemini-4-neon-medium"


def _chore_marker(payload):
    for m in payload.get("messages") or []:
        c = m.get("content")
        if not isinstance(c, str):
            continue
        for name, marker in CHORE_MARKERS:
            if marker in c:
                return name
    return None


# ---- Scheme 1: Undercurrent Engine (Step 1: Infra + Classify/Slice + Dry-Run) ----
# Strictly non-injecting in Step 1: runs after MAIN_RP finishes, slices with
# physical isolation, invokes the 3 neon background agents under Semaphore(2)
# with 3s yield delay and 90s timeout, synthesizes the director note, and logs
# it in dry-run format without ever mutating any outgoing request payload.

UNDERCURRENT_TOGGLE_FILE = os.path.join(BRIDGE_DIR, "undercurrent-enabled.txt")
UNDERCURRENT_DRY_RUN_LOG = os.path.join(BRIDGE_DIR, "undercurrent-dry-run.log")
UNDERCURRENT_MODEL = "gemini-4-neon-medium"
UNDERCURRENT_YIELD_DELAY_S = 3.0
UNDERCURRENT_AGENT_TIMEOUT_S = 90.0
UNDERCURRENT_NOTE_TTL_S = 1800.0
UNDERCURRENT_LEDGER_TTL_S = 21600.0  # 6 hours
UNDERCURRENT_CIRCUIT_THRESHOLD = 3
UNDERCURRENT_CIRCUIT_COOLDOWN_S = 600.0
UNDERCURRENT_MAX_NOTE_CHARS = 380
# Step 1 hard guard: never inject into upstream requests in Step 1.
UNDERCURRENT_FORCE_DRY_RUN = True

PROMPT_OFFSCREEN = """你是长篇群像文字冒险的「场外暗流推演员」。你的唯一职责，是推演此刻不在当前场景中的角色正在做什么、宅邸或外界有什么正在自然发酵的事情。

【核心事实】
- 故事为岁家群像（黍、祀、颉、夕、年、余、望、均、易、令、绩、重岳等）。
- 「祀」是玩家扮演的角色。严禁替祀编写任何心理、台词或行动。

【严格禁令】
1. 严禁剧透：场外发生的事情，如果缺少合理的物理或信息传递通道（如脚步声、信使、窗外异响、气味、刚好路过的下人），绝对不准让当前场景里的人知道。
2. 未到时机严禁写出场外信息：在 [蛛丝马迹] 栏中，若本轮没有自然、克制、不打断当前主线节奏的露出时机，必须直接输出「无」，严禁硬凑事件或强行让缺席角色闯入打断当前对话。
3. 严禁上帝视角：缺席角色不知道此刻主场景里刚说过的话和微表情，只能基于他们离场前已知的信息和自身性格行动。
4. 严禁文风污染：只用平实、客观、精炼的导演白话笔记，禁止使用古风辞藻、排比抒情、小说化描写。

【输出格式（严格遵守，不要任何多余寒暄）】
[台账]
（用1-2句记录1-2位缺席角色此刻的动向或暗线推进，需承接历史台账，总字数不超过150字）
[蛛丝马迹]
（若此刻存在极自然、极轻微且不抢戏的可感知迹象，如远处动静、物件异样、顺带递来的口信，用1句话写出，不超过90字；否则只写一个字：无）"""

PROMPT_SUBTEXT = """你是长篇群像文字冒险的「在场人物潜台词分析员」。你的职责是结合最新对话，提炼当前在场角色表面言行之下未说出口的真实情绪、顾虑或小心思，供主笔在下一轮通过微表情、停顿、动作细节自然流露。

【核心事实】
- 「祀」是玩家扮演的角色。严禁分析祀的心理，严禁替祀设定态度或动作。
- 只分析当前在场且参与互动的 2-3 位非玩家角色。

【严格禁令】
1. 严禁读心与上帝视角：角色只能依据自己亲眼所见、亲耳所闻以及既有记忆产生情绪，严禁引入任何场外信息或未发生的事。
2. 严禁用力过猛：日常闲聊就保持日常的分寸，不要强行制造黑化、阴谋、崩溃或狗血冲突；没有明显暗涌时，写清角色真实的放松、打趣或微小在意即可。
3. 严禁直接说破：你给出的「动作暗示」必须是克制的侧面细节（如捏紧杯沿、移开视线、话锋一转），绝不能建议角色直接把内心独白念出来。
4. 严禁文风污染：只用平实客观的白话短句，禁止华丽修辞和台词代写。

【输出格式（严格遵守，每人一行，总字数不超过160字，不要多余解释）】
角色名｜表面状态｜真实潜台词与可化入的微动作暗示"""

PROMPT_CONTINUITY = """你是长篇群像文字冒险的「连续性与伏笔场记」。你的职责是防止吃设定（时间、空间、物件、伤势、在场人物位置），并维护长线伏笔台账。

【严格禁令】
1. 不做剧情总结：不要复述发生了什么故事，只记录「容易写错的硬事实变化」和「未回收的伏笔」。
2. 严禁捏造事实：只记录已在对话中明确发生的内容，严禁猜测未发生的剧情。
3. 伏笔提醒必须克制：只有当某条旧伏笔与当前话题或场景存在自然关联时，才在 [伏笔] 中提醒；没有合适回收点时必须输出「无」，不要强行催促回收。
4. 平实白话输出，禁止修辞。

【输出格式（严格遵守，总字数不超过150字，不要多余解释）】
[硬事实]
（列出本轮新增或变化的物理状态：时间推移、位置移动、物品交接、伤势/疲态、明确约定；若无明显变化，只写：无）
[伏笔]
（最多列出2条值得记着或本轮可顺手呼应的未回收伏笔；若无，只写：无）"""

SUI_FAMILY_ROSTER = ["黍", "颉", "夕", "年", "余", "望", "均", "易", "令", "绩", "重岳", "方"]
PLAYER_ROLE_NAME = "祀"

_HOUSEKEEPING_EXTRA_MARKERS = [
    ("maybeMem", "【记忆整理任务说明】"),
    ("maybeMem", "你是严谨的剧情记忆整理员"),
]
_HOUSEKEEPING_USER_HINTS = (
    "把 <对话> 记成一条小结",
    "把这个已结束的场景连成一段概括",
    "你是场记：",
    "你做的是文字整理",
    "【记忆整理任务说明】",
    "你是严谨的剧情记忆整理员",
    "最近的几条回复写得像不像本人",
)
_MAYBE_MEM_HINTS = ("整理记忆", "记忆整理", "记忆候选", "maybeMem", "近况", "约定", "物品账", "已了结", "JSON")

_CONTINUITY_KEYWORD_RE = re.compile(
    r"(递给|交给|塞进|收好|放进|拿走|送给|借给|换上|脱下|戴上|摘下|捡起|遗落|藏起|拿着|带着|"
    r"钥匙|信封|玉佩|包袱|药瓶|伤药|茶盏|"
    r"约定|答应|说好|明天|明早|今晚|改日|回头|等会儿|不见不散|一言为定|别忘了|"
    r"受伤|流血|伤口|发烧|头晕|咳嗽|疲惫|累坏|包扎|上药|淤青|擦伤|昏迷|疼得|痛得|"
    r"离开|出门|进来|推门|回到|前往|起身走|关上门|告别|告辞|换了地方|去了院|出了门)"
)

_POST_DIRECTIVE_RE = re.compile(
    r"\n{1,2}(?:【(?:事件|暗骰|结尾|这一轮|提醒)】|【后台导演参考便签)[\s\S]*$"
)
_BG_WRAPPER_RE = re.compile(r"^（下面是背景，不是[^）]{1,20}说的话。）")
_CHAR_TAG_RE = re.compile(r'<character\s+name="([^"]+)">([\s\S]*?)</character>')
_FORMAT_TAG_RE = re.compile(r"<format>([\s\S]*?)</format>")
_ABSENT_SECTION_RE = re.compile(
    r"(?:【不在场的人】|不在场的人)[^\n]*\n([\s\S]*?)(?=\n\n(?:【|<|世界观：|家里的排行|设定集：)|</scene>|\Z)"
)
_MEMORY_BLOCK_RE = re.compile(
    r"(【(?:前情提要|往事|大家都知道的事|[^】]{1,16}心里记着的事|记忆·当前状态|此刻)】[\s\S]*?)"
    r"(?=\n\n【|\n\n（背景到这里为止|\Z)"
)
_WORLD_RULE_BLOCK_RE = re.compile(
    r"(【(?:世界观|格式与文风|回复长度|换个写法|写法提醒)】[\s\S]*?)(?=\n\n【|\Z)"
)


@dataclasses.dataclass
class UndercurrentDraft:
    anchor_hash: str
    epoch: int
    created_at: float = dataclasses.field(default_factory=time.time)
    offscreen_raw: str = ""
    offscreen_ledger_line: str = ""
    offscreen_clue: str = ""
    subtext_raw: str = ""
    continuity_raw: str = ""
    continuity_facts: str = ""
    continuity_foreshadow: str = ""
    completed_agents: set = dataclasses.field(default_factory=set)
    agent_timings: dict = dataclasses.field(default_factory=dict)
    agent_errors: dict = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class UndercurrentNote:
    anchor_hash: str
    epoch: int
    created_at: float
    text: str
    agents: list = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class StoryUndercurrentState:
    story_key: str
    epoch: int = 0
    active_cancel_events: list = dataclasses.field(default_factory=list)
    draft: object = None        # UndercurrentDraft | None
    pending_note: object = None # UndercurrentNote | None
    offscreen_ledger: object = dataclasses.field(default_factory=lambda: collections.deque(maxlen=4))
    foreshadow_ledger: object = dataclasses.field(default_factory=lambda: collections.deque(maxlen=5))
    latest_state_auto: str = ""
    latest_maybe_mem: str = ""
    turns_since_continuity: int = 0
    last_touched: float = dataclasses.field(default_factory=time.time)


UNDERCURRENT_STORE = {}
UNDERCURRENT_LOCK = threading.Lock()
UNDERCURRENT_SEM = threading.Semaphore(2)
UNDERCURRENT_LOG_LOCK = threading.Lock()
UNDERCURRENT_CIRCUIT = {
    "consecutive_failures": 0,
    "open_until": 0.0,
    "probe_in_flight": False,
}
_LAST_ACTIVE_STORY_KEY = None


def _undercurrent_enabled():
    """Global kill-switch (default OFF).

    Toggle file `undercurrent-enabled.txt` next to bridge.py takes precedence
    and is checked dynamically on every request (no restart needed):
      echo 1 > ~/workspace/cc-bridge/undercurrent-enabled.txt  # enable
      echo 0 > ~/workspace/cc-bridge/undercurrent-enabled.txt  # instant kill
    Falls back to env var UNDERCURRENT_ENABLED=0|1 (default 0 = OFF).
    """
    try:
        with open(UNDERCURRENT_TOGGLE_FILE, encoding="utf-8") as f:
            val = f.read().strip().lower()
        if val in ("1", "true", "on", "yes"):
            return True
        if val in ("0", "false", "off", "no"):
            return False
    except OSError:
        pass
    return os.environ.get("UNDERCURRENT_ENABLED", "0").strip().lower() in ("1", "true", "on", "yes")


def _undercurrent_dry_run():
    if UNDERCURRENT_FORCE_DRY_RUN:
        return True
    return os.environ.get("UNDERCURRENT_DRY_RUN", "1").strip().lower() not in ("0", "false", "off", "no")


def _strip_model_channel(model_name):
    s = str(model_name or "").strip()
    if "/" in s:
        chan, rest = s.split("/", 1)
        if chan in ("claude", "muse", "agy", "pg", "robin", "arena", "xeg", "xiebanle") and rest:
            return rest
    return s


def classify_relay_request(payload):
    """Classify POST /v1/relay/jobs payload into (kind, subtype).

    kind:
      - HOUSEKEEPING: page chores (stateAuto, maybeMem, recap, archiving, auxContext, mem-voice)
      - MAIN_RP: main RP conversation turn (Claude/GPT main model, >=3 messages, non-chore tail)
      - OTHER: single-turn QA / tests / other models
    """
    if not isinstance(payload, dict):
        return "OTHER", None
    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        return "OTHER", None

    # 1. Check existing CHORE_MARKERS + extra housekeeping signatures.
    marker = _chore_marker(payload)
    if marker == "state":
        return "HOUSEKEEPING", "stateAuto"
    if marker == "auxContext":
        full_text = "\n".join(content_to_text(m.get("content")) for m in messages if isinstance(m, dict))
        if any(h in full_text for h in _MAYBE_MEM_HINTS):
            return "HOUSEKEEPING", "maybeMem"
        return "HOUSEKEEPING", "auxContext"
    if marker:
        return "HOUSEKEEPING", marker

    for m in messages:
        if not isinstance(m, dict):
            continue
        text = content_to_text(m.get("content"))
        for sub, sig in _HOUSEKEEPING_EXTRA_MARKERS:
            if sig in text:
                return "HOUSEKEEPING", sub

    # 2. Check MAIN_RP criteria (plan §1.1).
    base_model = _strip_model_channel(payload.get("model")).lower()
    is_chore_model = base_model == CHORE_MODEL or base_model.startswith("gemini-4-neon-medium")
    is_main_model = (not is_chore_model) and (
        base_model == "" or base_model.startswith(("claude-", "gpt-"))
    )
    if not is_main_model:
        return "OTHER", None
    if len(messages) < 3:
        return "OTHER", None

    last_user_text = ""
    for m in reversed(messages):
        if isinstance(m, dict) and m.get("role") == "user":
            last_user_text = content_to_text(m.get("content"))
            break
    if not last_user_text:
        return "OTHER", None
    if any(h in last_user_text for h in _HOUSEKEEPING_USER_HINTS):
        return "HOUSEKEEPING", "tail-chore"
    return "MAIN_RP", None


def compute_story_key(messages):
    """First 800 chars of system text, whitespace stripped -> sha256[:12]."""
    sys_parts = []
    for m in messages or []:
        if isinstance(m, dict) and m.get("role") in ("system", "developer"):
            t = content_to_text(m.get("content"))
            if t:
                sys_parts.append(t)
    sys_text = "\n".join(sys_parts)
    if not sys_text:
        fallback = content_to_text((messages[0] if messages else {}).get("content"))[:400]
        return "nosys-" + hashlib.sha256(re.sub(r"\s+", "", fallback).encode("utf-8")).hexdigest()[:6]
    norm = re.sub(r"\s+", "", sys_text[:800])
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:12]


def compute_anchor_hash(text):
    """Normalized assistant reply: first 200 + last 200 chars -> sha256[:16]."""
    norm = re.sub(r"\n{3,}", "\n\n", (text or "").strip())
    if not norm:
        return ""
    sample = norm[:200] + norm[-200:]
    return hashlib.sha256(sample.encode("utf-8")).hexdigest()[:16]


def extract_last_assistant_anchor(messages):
    for m in reversed(messages or []):
        if isinstance(m, dict) and m.get("role") == "assistant":
            t = content_to_text(m.get("content")).strip()
            if t:
                return compute_anchor_hash(t)
    return ""


def _clean_user_turn(text):
    """Strip page v165 evNote/diceNote/ending/stageHints/tailNote directives."""
    if not text:
        return ""
    cleaned = _POST_DIRECTIVE_RE.sub("", text).strip()
    return cleaned


def _compact_char_block(body, max_chars=260):
    """Strip few-shot examples from a <character> block to keep slices lean."""
    body = re.sub(r"示范（[\s\S]*$", "", body).strip()
    body = re.sub(r"\n{3,}", "\n\n", body)
    if len(body) > max_chars:
        body = body[:max_chars].rstrip() + "…"
    return body


def slice_oa_body(messages, assistant_reply):
    """Parse page v165 oaBody messages + latest assistant_reply into isolated slices."""
    sys_parts = []
    bg_parts = []
    cleaned_turns = []

    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "user")
        text = content_to_text(m.get("content")).strip()
        if not text:
            continue
        if role in ("system", "developer"):
            sys_parts.append(text)
        elif role == "user" and _BG_WRAPPER_RE.match(text):
            bg_parts.append(text)
        elif role == "user":
            c = _clean_user_turn(text)
            if c:
                cleaned_turns.append({"role": "user", "content": c})
        elif role == "assistant":
            cleaned_turns.append({"role": "assistant", "content": text})

    reply_clean = (assistant_reply or "").strip()
    if reply_clean:
        cleaned_turns.append({"role": "assistant", "content": reply_clean})

    sys_text = "\n\n".join(sys_parts)
    bg_text = "\n\n".join(bg_parts)
    combined_meta = sys_text + ("\n\n" + bg_text if bg_text else "")

    # 1. Extract absent characters (from 【不在场的人】 or 不在场的人（...）：).
    absent_map = {}
    for m_abs in _ABSENT_SECTION_RE.finditer(combined_meta):
        block = m_abs.group(1).strip()
        for line in block.splitlines():
            line = line.strip().lstrip("-•· ")
            if not line:
                continue
            m_kv = re.match(r"^([^：:\s]{1,8})[：:]\s*(.+)$", line)
            if m_kv:
                name, brief = m_kv.group(1).strip(), m_kv.group(2).strip()
                if name and name != PLAYER_ROLE_NAME:
                    absent_map[name] = brief

    # 2. Extract character personas (group <character> tags + single-card headers).
    roster_profiles = {}
    for m_ch in _CHAR_TAG_RE.finditer(sys_text):
        cname = m_ch.group(1).strip()
        if cname and cname != PLAYER_ROLE_NAME:
            roster_profiles[cname] = _compact_char_block(m_ch.group(2))
    # Single-card fallback: 【名字（你的角色）】 & 【同在这一幕】
    m_main = re.search(r"【([^】（）]{1,8})（你的角色）】\n([\s\S]*?)(?=\n\n【|\Z)", sys_text)
    if m_main:
        cname = m_main.group(1).strip()
        if cname and cname != PLAYER_ROLE_NAME and cname not in roster_profiles:
            roster_profiles[cname] = _compact_char_block(m_main.group(2))
    m_same = re.search(r"【同在这一幕】\n([\s\S]*?)(?=\n\n【|\Z)", sys_text)
    if m_same:
        for line in m_same.group(1).splitlines():
            m_kv = re.match(r"^([^：:\s]{1,8})[：:]\s*(.+)$", line.strip())
            if m_kv:
                cname = m_kv.group(1).strip()
                if cname and cname != PLAYER_ROLE_NAME and cname not in roster_profiles:
                    roster_profiles[cname] = m_kv.group(2).strip()[:200]

    # 3. Extract memory_summary and world_rules.
    mem_blocks = [m.group(1).strip() for m in _MEMORY_BLOCK_RE.finditer(combined_meta)]
    memory_summary = "\n\n".join(mem_blocks)
    if len(memory_summary) > 1600:
        memory_summary = memory_summary[:1600].rstrip() + "…"

    rule_blocks = [m.group(1).strip() for m in _WORLD_RULE_BLOCK_RE.finditer(sys_text)]
    for m_fmt in _FORMAT_TAG_RE.finditer(sys_text):
        rule_blocks.append(m_fmt.group(1).strip())
    world_rules = "\n\n".join(rule_blocks)

    # 4. Resolve present vs absent names (with last-4-turns intersection check).
    absent_names = [n for n in absent_map.keys() if n != PLAYER_ROLE_NAME]
    absent_set = set(absent_names)

    if roster_profiles:
        present_candidates = [n for n in roster_profiles.keys() if n not in absent_set and n != PLAYER_ROLE_NAME]
    else:
        present_candidates = [n for n in SUI_FAMILY_ROSTER if n not in absent_set and n != PLAYER_ROLE_NAME]

    recent4_text = "\n".join(t["content"] for t in cleaned_turns[-4:])
    mentioned_recent = [n for n in present_candidates if n in recent4_text]
    if mentioned_recent:
        present_names = mentioned_recent
    else:
        present_names = present_candidates[:6]

    # If no explicit absent list was provided in a Sui-family card, infer from roster - present.
    if not absent_names and any(n in combined_meta for n in ("黍", "颉", "重岳")):
        present_set = set(present_names)
        for n in SUI_FAMILY_ROSTER:
            if n not in present_set and n != PLAYER_ROLE_NAME:
                absent_names.append(n)
                absent_map.setdefault(n, "（岁家成员，此刻未在当前场景）")

    return {
        "roster_profiles": roster_profiles,
        "absent_map": absent_map,
        "absent_names": absent_names,
        "present_names": present_names,
        "memory_summary": memory_summary,
        "world_rules": world_rules,
        "cleaned_turns": cleaned_turns,
    }


def _format_turns(turns, n):
    selected = turns[-n:] if n > 0 else []
    out = []
    for t in selected:
        role_label = "祀(玩家)" if t["role"] == "user" else "正文"
        out.append(f"[{role_label}]\n{t['content']}")
    return "\n\n".join(out)


def _filter_memory_for_present(memory_summary, absent_names):
    if not memory_summary:
        return ""
    if not absent_names:
        return memory_summary[:900]
    kept = []
    for line in memory_summary.splitlines():
        if any(a in line for a in absent_names) and ("不在场" in line or "幕后" in line):
            continue
        kept.append(line)
    res = "\n".join(kept).strip()
    return res[:900] + ("…" if len(res) > 900 else "")


def _build_offscreen_input(sliced, state):
    """Agent 1 input: strictly isolated (NO subtext, NO >4 turns, NO directives, NO world_rules)."""
    parts = []
    absent_lines = []
    for n in sliced["absent_names"][:10]:
        brief = sliced["absent_map"].get(n) or sliced["roster_profiles"].get(n) or "（岁家成员）"
        absent_lines.append(f"- {n}：{brief[:140]}")
    parts.append("【缺席人物名单与简介】\n" + ("\n".join(absent_lines) if absent_lines else "（暂无明确缺席名单，可按岁家未在场成员推演）"))
    if sliced["memory_summary"]:
        parts.append("【记忆摘要】\n" + sliced["memory_summary"][:1000])
    if state.offscreen_ledger:
        ledger_txt = "\n".join(f"- {entry}" for _ah, entry in state.offscreen_ledger)
        parts.append("【历史暗流台账（需承接）】\n" + ledger_txt)
    if state.latest_state_auto:
        parts.append("【当前状态栏时空锚点】\n" + state.latest_state_auto[:500])
    parts.append("【最近 4 轮对话（仅用于确认当前时间、地点、天气、谁刚离场）】\n" + _format_turns(sliced["cleaned_turns"], 4))
    parts.append("请按格式输出。")
    return "\n\n".join(parts)


def _build_subtext_input(sliced, state):
    """Agent 2 input: strictly isolated (NO offscreen_ledger, NO absent details, NO directives)."""
    parts = []
    present_lines = []
    for n in sliced["present_names"][:6]:
        if n == PLAYER_ROLE_NAME:
            continue
        prof = sliced["roster_profiles"].get(n) or "（在场岁家成员）"
        present_lines.append(f"- {n}：{prof[:220]}")
    parts.append("【当前在场非玩家人物人设切片】\n" + ("\n".join(present_lines) if present_lines else "（根据下方对话识别在场非玩家角色）"))
    mem_present = _filter_memory_for_present(sliced["memory_summary"], sliced["absent_names"])
    if mem_present:
        parts.append("【与在场者相关的记忆摘要】\n" + mem_present)
    parts.append("【最近 6 轮对话（含最新回复）】\n" + _format_turns(sliced["cleaned_turns"], 6))
    parts.append("请按格式输出。")
    return "\n\n".join(parts)


def _build_continuity_input(sliced, state):
    """Agent 3 input: strictly isolated (NO offscreen_ledger, NO full personas, NO world_rules)."""
    parts = []
    if sliced["memory_summary"]:
        parts.append("【记忆摘要】\n" + sliced["memory_summary"][:1000])
    if state.foreshadow_ledger:
        fs_txt = "\n".join(f"- {entry}" for _ah, entry in state.foreshadow_ledger)
        parts.append("【未回收伏笔清单】\n" + fs_txt)
    if state.latest_state_auto:
        parts.append("【最新状态栏产出】\n" + state.latest_state_auto[:500])
    if state.latest_maybe_mem:
        parts.append("【最新记忆候补产出】\n" + state.latest_maybe_mem[:500])
    parts.append("【最近 8 轮对话（含最新回复）】\n" + _format_turns(sliced["cleaned_turns"], 8))
    parts.append("请按格式输出。")
    return "\n\n".join(parts)


def _is_none_field(text):
    t = re.sub(r"[\s。；;，,、（）()\[\]「」]", "", text or "")
    return not t or t in ("无", "暂无", "没有", "无变化", "无明显变化")


def _extract_bracket_field(raw, tag):
    m = re.search(rf"\[{re.escape(tag)}\]\s*([\s\S]*?)(?=\n\s*\[[^\]]+\]|\Z)", raw or "")
    if not m:
        return ""
    val = m.group(1).strip()
    val = re.sub(r"^（[^）]*）$", "", val).strip()
    return val


def _parse_offscreen(raw):
    ledger = _extract_bracket_field(raw, "台账")[:150].strip()
    clue = _extract_bracket_field(raw, "蛛丝马迹")[:90].strip()
    if _is_none_field(clue):
        clue = ""
    return ledger, clue


def _parse_subtext(raw):
    lines = []
    for ln in (raw or "").splitlines():
        s = ln.strip()
        if not s or s.startswith("```"):
            continue
        if "｜" in s or "|" in s:
            lines.append(s)
    text = "\n".join(lines).strip() if lines else (raw or "").strip()
    if _is_none_field(text):
        return ""
    return text[:160].strip()


def _parse_continuity(raw):
    facts = _extract_bracket_field(raw, "硬事实")[:70].strip()
    foreshadow = _extract_bracket_field(raw, "伏笔")[:80].strip()
    if _is_none_field(facts):
        facts = ""
    if _is_none_field(foreshadow):
        foreshadow = ""
    return facts, foreshadow


def _synthesize_undercurrent_note(draft):
    """Deterministic Python synthesis (plan §4.1), <= 380 chars, priority truncation.

    Priority: Agent 2 (subtext) > Agent 3 [硬事实] > Agent 1 [蛛丝马迹] > Agent 3 [伏笔].
    NOTE: Agent 1 [台账] is NEVER included in the note.
    """
    subtext = _parse_subtext(draft.subtext_raw) if draft.subtext_raw else ""
    clue = draft.offscreen_clue.strip() if draft.offscreen_clue else ""
    facts = draft.continuity_facts.strip() if draft.continuity_facts else ""
    foreshadow = draft.continuity_foreshadow.strip() if draft.continuity_foreshadow else ""

    if not any((subtext, clue, facts, foreshadow)):
        return "", []

    header = "【后台导演参考便签｜严禁复述、严禁直接说破、不顺手可直接忽略】"
    footer = "【便签结束】"

    def render(s_txt, c_txt, f_txt, fs_txt):
        body = [header]
        used = []
        if s_txt:
            indented = "\n".join("  " + ln for ln in s_txt.splitlines())
            body.append("- 在场潜流：\n" + indented)
            used.append("subtext")
        if c_txt:
            body.append("- 环境/场外微迹象（仅作自然点缀，勿强行打断主线）：\n  " + c_txt)
            used.append("offscreen")
        cont_parts = []
        if f_txt:
            cont_parts.append("硬事实：" + f_txt)
        if fs_txt:
            cont_parts.append("伏笔：" + fs_txt)
        if cont_parts:
            body.append("- 连续性与伏笔备忘：\n  " + "；".join(cont_parts))
            used.append("continuity")
        body.append(footer)
        return "\n".join(body), used

    note, agents = render(subtext, clue, facts, foreshadow)
    if len(note) <= UNDERCURRENT_MAX_NOTE_CHARS:
        return note, agents
    # Drop lowest priority first: foreshadow -> clue -> facts -> truncate subtext
    note, agents = render(subtext, clue, facts, "")
    if len(note) <= UNDERCURRENT_MAX_NOTE_CHARS:
        return note, agents
    note, agents = render(subtext, "", facts, "")
    if len(note) <= UNDERCURRENT_MAX_NOTE_CHARS:
        return note, agents
    note, agents = render(subtext, "", "", "")
    if len(note) <= UNDERCURRENT_MAX_NOTE_CHARS:
        return note, agents
    budget = max(40, UNDERCURRENT_MAX_NOTE_CHARS - len(header) - len(footer) - 20)
    return render(subtext[:budget].rstrip() + "…", "", "", "")


def _append_dry_run_log(block_text):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    with UNDERCURRENT_LOG_LOCK:
        try:
            with open(UNDERCURRENT_DRY_RUN_LOG, "a", encoding="utf-8") as f:
                f.write(f"\n==================== [{ts}] ====================\n")
                f.write(block_text.rstrip() + "\n")
        except OSError as e:
            log(f"[UNDERCURRENT] failed to write dry-run log: {e}")


def _undercurrent_get_or_create_state(story_key):
    now = time.time()
    # Prune expired states (> 6h idle)
    for k in [k for k, v in UNDERCURRENT_STORE.items() if now - v.last_touched > UNDERCURRENT_LEDGER_TTL_S]:
        del UNDERCURRENT_STORE[k]
    st = UNDERCURRENT_STORE.get(story_key)
    if st is None:
        st = StoryUndercurrentState(story_key=story_key, last_touched=now)
        UNDERCURRENT_STORE[story_key] = st
    else:
        st.last_touched = now
    return st


def _undercurrent_cancel_active(state):
    events = list(state.active_cancel_events)
    state.active_cancel_events.clear()
    for ev in events:
        ev.set()
    return len(events)


def _undercurrent_record_circuit(ok):
    with UNDERCURRENT_LOCK:
        now = time.time()
        if ok:
            UNDERCURRENT_CIRCUIT["consecutive_failures"] = 0
            UNDERCURRENT_CIRCUIT["open_until"] = 0.0
            UNDERCURRENT_CIRCUIT["probe_in_flight"] = False
        else:
            UNDERCURRENT_CIRCUIT["consecutive_failures"] += 1
            UNDERCURRENT_CIRCUIT["probe_in_flight"] = False
            if UNDERCURRENT_CIRCUIT["consecutive_failures"] >= UNDERCURRENT_CIRCUIT_THRESHOLD:
                UNDERCURRENT_CIRCUIT["open_until"] = now + UNDERCURRENT_CIRCUIT_COOLDOWN_S
                log(f"[UNDERCURRENT] circuit opened for {int(UNDERCURRENT_CIRCUIT_COOLDOWN_S)}s "
                    f"(consecutive_failures={UNDERCURRENT_CIRCUIT['consecutive_failures']})")


def _undercurrent_circuit_allows():
    with UNDERCURRENT_LOCK:
        now = time.time()
        open_until = UNDERCURRENT_CIRCUIT["open_until"]
        if open_until <= 0 or now >= open_until:
            if open_until > 0 and now >= open_until:
                if UNDERCURRENT_CIRCUIT["probe_in_flight"]:
                    return False, "probe_in_flight"
                UNDERCURRENT_CIRCUIT["probe_in_flight"] = True
                return True, "probe"
            return True, "closed"
        return False, f"open({int(open_until - now)}s left)"


def _undercurrent_on_incoming_main_rp(payload):
    """Non-blocking (<1ms) check before forwarding a MAIN_RP relay job.

    In Step 1 (DRY-RUN ONLY): never mutates `payload`; only logs what WOULD
    have been injected or discarded, and cancels stale background tasks.
    """
    if not _undercurrent_enabled():
        return
    messages = payload.get("messages") or []
    story_key = compute_story_key(messages)
    incoming_anchor = extract_last_assistant_anchor(messages)
    now = time.time()

    with UNDERCURRENT_LOCK:
        global _LAST_ACTIVE_STORY_KEY
        _LAST_ACTIVE_STORY_KEY = story_key
        state = _undercurrent_get_or_create_state(story_key)

        note = state.pending_note
        draft = state.draft

        # Expire stale pending_note (> 1800s)
        if note is not None and (now - note.created_at) > UNDERCURRENT_NOTE_TTL_S:
            log(f"[UNDERCURRENT] expired pending note (story_key={story_key}, anchor={note.anchor_hash})")
            state.pending_note = None
            note = None

        if note is not None and incoming_anchor and incoming_anchor == note.anchor_hash:
            state.pending_note = None
            state.draft = None
            cancelled = _undercurrent_cancel_active(state)
            log(f"[UNDERCURRENT][DRY-RUN] would inject note into post "
                f"(story_key={story_key}, anchor={incoming_anchor}, "
                f"agents={','.join(note.agents)}, len={len(note.text)}, cancelled={cancelled})")
            _append_dry_run_log(
                f"EVENT: WOULD_INJECT (Step 1 dry-run, NOT injected)\n"
                f"story_key={story_key} anchor={incoming_anchor} agents={note.agents} len={len(note.text)}\n"
                f"--- DIRECTOR NOTE ---\n{note.text}"
            )
            return

        if draft is not None and incoming_anchor and incoming_anchor == draft.anchor_hash:
            cancelled = _undercurrent_cancel_active(state)
            state.epoch += 1
            if draft.completed_agents:
                partial_text, agents = _synthesize_undercurrent_note(draft)
                state.draft = None
                if partial_text:
                    log(f"[UNDERCURRENT][DRY-RUN] would inject partial note into post "
                        f"(story_key={story_key}, anchor={incoming_anchor}, "
                        f"agents={','.join(agents)}, len={len(partial_text)}, cancelled={cancelled})")
                    _append_dry_run_log(
                        f"EVENT: WOULD_INJECT_PARTIAL (Step 1 dry-run, NOT injected)\n"
                        f"story_key={story_key} anchor={incoming_anchor} agents={agents} len={len(partial_text)}\n"
                        f"--- DIRECTOR NOTE ---\n{partial_text}"
                    )
                    return
            state.draft = None
            log(f"[UNDERCURRENT] skipped (0 ready), cancelled {cancelled} tasks "
                f"(story_key={story_key}, anchor={incoming_anchor})")
            return

        # Anchor mismatch (reroll / edit / delete / branch switch)
        if note is not None or draft is not None or state.active_cancel_events:
            discarded_anchor = (note.anchor_hash if note is not None else (draft.anchor_hash if draft is not None else ""))
            state.pending_note = None
            state.draft = None
            state.epoch += 1
            cancelled = _undercurrent_cancel_active(state)
            rolled_back = 0
            if discarded_anchor:
                while state.offscreen_ledger and state.offscreen_ledger[-1][0] == discarded_anchor:
                    state.offscreen_ledger.pop()
                    rolled_back += 1
                while state.foreshadow_ledger and state.foreshadow_ledger[-1][0] == discarded_anchor:
                    state.foreshadow_ledger.pop()
                    rolled_back += 1
            log(f"[UNDERCURRENT] anchor mismatch (incoming={incoming_anchor or 'none'} != "
                f"expected={discarded_anchor or 'none'}), discarded stale note/draft, "
                f"cancelled={cancelled}, ledger_rollback={rolled_back}")


def _undercurrent_should_run_continuity(state, sliced):
    if state.turns_since_continuity >= 2:
        return True, f"interval(turns_since={state.turns_since_continuity})"
    recent_two = "\n".join(t["content"] for t in sliced["cleaned_turns"][-2:])
    m = _CONTINUITY_KEYWORD_RE.search(recent_two)
    if m:
        return True, f"keyword({m.group(0)})"
    return False, "skipped"


def _undercurrent_run_one_agent(agent_name, system_prompt, user_input, cancel_event):
    prompt = flatten_for_agy([
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_input},
    ])
    t0 = time.monotonic()
    acquired = False
    try:
        while not cancel_event.is_set():
            if UNDERCURRENT_SEM.acquire(timeout=0.5):
                acquired = True
                break
        if cancel_event.is_set():
            return None, time.monotonic() - t0, "cancelled"
        text, _usage = AGY.run(
            prompt,
            UNDERCURRENT_MODEL,
            None,
            timeout=UNDERCURRENT_AGENT_TIMEOUT_S,
            cancel_event=cancel_event,
        )
        return text.strip(), time.monotonic() - t0, None
    except BridgeError as e:
        err = str(e)
        if "cancelled" in err.lower():
            return None, time.monotonic() - t0, "cancelled"
        if "timed out" in err.lower():
            log(f"[UNDERCURRENT] timeout agent={agent_name} after {time.monotonic() - t0:.1f}s")
        else:
            log(f"[UNDERCURRENT] error agent={agent_name}: {err[:200]}")
        return None, time.monotonic() - t0, err
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        log(f"[UNDERCURRENT] unexpected error agent={agent_name}: {err[:200]}")
        return None, time.monotonic() - t0, err
    finally:
        if acquired:
            UNDERCURRENT_SEM.release()


def _undercurrent_orchestrate(story_key, anchor_hash, my_epoch, sliced, run_continuity, cont_reason, cancel_event):
    # 1. 3-second yield delay so page housekeeping (stateAuto/maybeMem) grabs hot spares first.
    if cancel_event.wait(UNDERCURRENT_YIELD_DELAY_S):
        log(f"[UNDERCURRENT] cancelled during yield delay (story_key={story_key}, anchor={anchor_hash})")
        return

    with UNDERCURRENT_LOCK:
        state = UNDERCURRENT_STORE.get(story_key)
        if state is None or state.epoch != my_epoch:
            return
        # Re-read state snapshot after yield delay (stateAuto may have landed during the 3s!).
        offscreen_input = _build_offscreen_input(sliced, state)
        subtext_input = _build_subtext_input(sliced, state)

    first_done = threading.Event()
    results = {}

    def run_and_store(name, sys_prompt, usr_input):
        text, elapsed, err = _undercurrent_run_one_agent(name, sys_prompt, usr_input, cancel_event)
        results[name] = (text, elapsed, err)
        if err == "cancelled":
            first_done.set()
            return
        if err is not None:
            _undercurrent_record_circuit(False)
            with UNDERCURRENT_LOCK:
                st = UNDERCURRENT_STORE.get(story_key)
                if st is not None and st.epoch == my_epoch and st.draft is not None:
                    st.draft.agent_errors[name] = err
                    st.draft.agent_timings[name] = round(elapsed, 2)
            first_done.set()
            return

        _undercurrent_record_circuit(True)
        log(f"[UNDERCURRENT] agent={name} done in {elapsed:.1f}s len={len(text)} "
            f"(story_key={story_key}, anchor={anchor_hash})")
        with UNDERCURRENT_LOCK:
            st = UNDERCURRENT_STORE.get(story_key)
            if st is None or st.epoch != my_epoch or st.draft is None:
                first_done.set()
                return
            st.draft.agent_timings[name] = round(elapsed, 2)
            st.draft.completed_agents.add(name)
            if name == "offscreen":
                st.draft.offscreen_raw = text
                ledger_line, clue = _parse_offscreen(text)
                st.draft.offscreen_ledger_line = ledger_line
                st.draft.offscreen_clue = clue
                if ledger_line:
                    st.offscreen_ledger.append((anchor_hash, ledger_line))
            elif name == "subtext":
                st.draft.subtext_raw = text
            elif name == "continuity":
                st.draft.continuity_raw = text
                facts, foreshadow = _parse_continuity(text)
                st.draft.continuity_facts = facts
                st.draft.continuity_foreshadow = foreshadow
                if foreshadow:
                    st.foreshadow_ledger.append((anchor_hash, foreshadow))
        first_done.set()

    # T+3s: launch Agent 2 (subtext) + Agent 1 (offscreen) concurrently.
    t_sub = threading.Thread(
        target=run_and_store, args=("subtext", PROMPT_SUBTEXT, subtext_input), daemon=True
    )
    t_off = threading.Thread(
        target=run_and_store, args=("offscreen", PROMPT_OFFSCREEN, offscreen_input), daemon=True
    )
    t_sub.start()
    t_off.start()

    # Relay Agent 3 (continuity) once either Agent 1 or Agent 2 frees a semaphore slot.
    t_cont = None
    if run_continuity:
        first_done.wait()
        if not cancel_event.is_set():
            with UNDERCURRENT_LOCK:
                st = UNDERCURRENT_STORE.get(story_key)
                if st is not None and st.epoch == my_epoch:
                    cont_input = _build_continuity_input(sliced, st)
                else:
                    cont_input = None
            if cont_input is not None:
                t_cont = threading.Thread(
                    target=run_and_store, args=("continuity", PROMPT_CONTINUITY, cont_input), daemon=True
                )
                t_cont.start()

    t_sub.join()
    t_off.join()
    if t_cont is not None:
        t_cont.join()

    if cancel_event.is_set():
        return

    with UNDERCURRENT_LOCK:
        st = UNDERCURRENT_STORE.get(story_key)
        if st is None or st.epoch != my_epoch or st.draft is None:
            return
        draft = st.draft
        if cancel_event in st.active_cancel_events:
            st.active_cancel_events.remove(cancel_event)
        note_text, agents = _synthesize_undercurrent_note(draft)
        if note_text:
            st.pending_note = UndercurrentNote(
                anchor_hash=anchor_hash,
                epoch=my_epoch,
                created_at=time.time(),
                text=note_text,
                agents=agents,
            )
        st.draft = None
        ledger_len = len(st.offscreen_ledger)
        fs_len = len(st.foreshadow_ledger)

    # Write dry-run record for inspection (Step 1: log only, never inject).
    log(f"[UNDERCURRENT][DRY-RUN] synthesized story_key={story_key} anchor={anchor_hash} "
        f"agents={','.join(agents) if agents else 'none'} note_len={len(note_text)} "
        f"timings={draft.agent_timings} offscreen_ledger={ledger_len} foreshadow_ledger={fs_len}")

    lines = [
        f"EVENT: DRY_RUN_SYNTHESIS (Step 1 — NOT injected into any request)",
        f"story_key={story_key} anchor={anchor_hash} epoch={my_epoch}",
        f"present={sliced['present_names']} absent={sliced['absent_names']}",
        f"continuity_triggered={run_continuity} ({cont_reason})",
        f"timings={draft.agent_timings} errors={draft.agent_errors}",
        f"--- AGENT 1 (offscreen) RAW ---\n{draft.offscreen_raw or '(empty/failed)'}",
        f"--- AGENT 1 [台账] (memory only, NEVER injected) ---\n{draft.offscreen_ledger_line or '(none)'}",
        f"--- AGENT 2 (subtext) RAW ---\n{draft.subtext_raw or '(empty/failed)'}",
    ]
    if run_continuity:
        lines.append(f"--- AGENT 3 (continuity) RAW ---\n{draft.continuity_raw or '(empty/failed)'}")
    lines.append(f"--- SYNTHESIZED DIRECTOR NOTE (len={len(note_text)}, agents={agents}) ---\n"
                 f"{note_text or '(empty — would skip injection)'}")
    _append_dry_run_log("\n".join(lines))


def _undercurrent_on_job_done(job):
    """Hook called after a relay job settles."""
    global _LAST_ACTIVE_STORY_KEY
    if not _undercurrent_enabled():
        return
    if job.status != "done" or job.error or job.cancelled:
        return

    # 1. Tap stateAuto / maybeMem housekeeping outputs (reuse, zero duplicate compute).
    if job.kind == "HOUSEKEEPING" and job.subtype in ("stateAuto", "maybeMem"):
        text = (job.text or "").strip()
        if not text:
            return
        with UNDERCURRENT_LOCK:
            sk = _LAST_ACTIVE_STORY_KEY
            if sk and sk in UNDERCURRENT_STORE:
                st = UNDERCURRENT_STORE[sk]
                if job.subtype == "stateAuto":
                    st.latest_state_auto = text[:1500]
                else:
                    st.latest_maybe_mem = text[:1500]
                st.last_touched = time.time()
                log(f"[UNDERCURRENT] tapped {job.subtype} story_key={sk} len={len(text)}")
        return

    # 2. Trigger background undercurrent engine on MAIN_RP done (>= 30 chars).
    if job.kind != "MAIN_RP":
        return
    reply_text = (job.text or "").strip()
    if len(reply_text) < 30:
        log(f"[UNDERCURRENT] skipped short MAIN_RP reply (len={len(reply_text)} < 30)")
        return

    allowed, cb_state = _undercurrent_circuit_allows()
    if not allowed:
        log(f"[UNDERCURRENT] circuit {cb_state}, skipping trigger")
        return

    messages = (job.payload or {}).get("messages") or []
    story_key = compute_story_key(messages)
    anchor_hash = compute_anchor_hash(reply_text)
    sliced = slice_oa_body(messages, reply_text)

    with UNDERCURRENT_LOCK:
        _LAST_ACTIVE_STORY_KEY = story_key
        state = _undercurrent_get_or_create_state(story_key)
        _undercurrent_cancel_active(state)
        state.epoch += 1
        my_epoch = state.epoch
        run_continuity, cont_reason = _undercurrent_should_run_continuity(state, sliced)
        if run_continuity:
            state.turns_since_continuity = 0
        else:
            state.turns_since_continuity += 1
        cancel_event = threading.Event()
        state.active_cancel_events.append(cancel_event)
        state.draft = UndercurrentDraft(anchor_hash=anchor_hash, epoch=my_epoch)
        state.pending_note = None

    log(f"[UNDERCURRENT] classified=MAIN_RP story_key={story_key} anchor={anchor_hash} "
        f"present_count={len(sliced['present_names'])} absent_count={len(sliced['absent_names'])} "
        f"turns={len(sliced['cleaned_turns'])} continuity={run_continuity}({cont_reason}) "
        f"dry_run={_undercurrent_dry_run()} cb={cb_state}")

    threading.Thread(
        target=_undercurrent_orchestrate,
        args=(story_key, anchor_hash, my_epoch, sliced, run_continuity, cont_reason, cancel_event),
        daemon=True,
    ).start()


def _relay_job_run(job):
    payload = dict(job.payload or {})
    marker = _chore_marker(payload)
    if marker and not str(payload.get("model") or "").startswith("gemini-4-neon"):
        log(f"relay job {job.id} chore routed to neon (marker {marker}, "
            f"was {payload.get('model')})")
        payload["model"] = CHORE_MODEL
    payload["stream"] = True
    so = dict(payload.get("stream_options") or {})
    so.setdefault("include_usage", True)
    payload["stream_options"] = so
    url = f"http://{HOST}:{PORT}/v1/chat/completions"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=600) as resp:
            job.http_status = resp.status
            for raw in resp:
                if job.cancelled:
                    break
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    obj = json.loads(data)
                except json.JSONDecodeError:
                    continue
                if obj.get("model"):
                    job.model = obj["model"]
                if obj.get("usage"):
                    job.usage = obj["usage"]
                choices = obj.get("choices") or []
                if choices:
                    delta = (choices[0].get("delta") or {}).get("content") or ""
                    if delta:
                        with job.cond:
                            job.text += delta
                            job.cond.notify_all()
                    if choices[0].get("finish_reason"):
                        job.finish_reason = choices[0]["finish_reason"]
    except urllib.error.HTTPError as e:
        job.http_status = e.code
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:
            body = ""
        job.error = body[:500] or f"HTTP {e.code}"
    except Exception as e:  # noqa: BLE001 - job must always settle
        job.error = f"{type(e).__name__}: {e}"[:500]
    with job.cond:
        if job.cancelled:
            job.status = "cancelled"
        elif job.error:
            job.status = "error"
        else:
            job.status = "done"
            if not job.finish_reason:
                job.finish_reason = "stop"
        job.cond.notify_all()
    log(f"relay job {job.id} {job.status} chars={len(job.text)} model={job.model}")
    try:
        _undercurrent_on_job_done(job)
    except Exception as e:  # noqa: BLE001 - never affect relay job lifecycle
        log(f"[UNDERCURRENT] on_job_done hook error: {e}")


def _relay_job_create(payload):
    job_id = uuid.uuid4().hex
    job = RelayJob(job_id, payload)
    try:
        job.kind, job.subtype = classify_relay_request(payload)
        if job.kind == "MAIN_RP":
            _undercurrent_on_incoming_main_rp(payload)
    except Exception as e:  # noqa: BLE001 - never block or break relay job creation
        log(f"[UNDERCURRENT] on_incoming hook error: {e}")
    with RELAY_JOBS_LOCK:
        now = time.time()
        for old in [k for k, v in RELAY_JOBS.items() if now - v.created > RELAY_JOB_TTL_S]:
            del RELAY_JOBS[old]
        RELAY_JOBS[job_id] = job
    threading.Thread(target=_relay_job_run, args=(job,), daemon=True).start()
    return job


def _on_sigterm(signum, frame):
    raise KeyboardInterrupt


def main():
    if not _require_proxy():
        print(f"cc-bridge: user proxy http://{USER_PROXY_HOST}:{USER_PROXY_PORT} "
              f"not in effect (HTTPS_PROXY={_proxy_url()!r}); chat route disabled; "
              f"agy (direct), muse and image relay keep serving", file=sys.stderr, flush=True)
    signal.signal(signal.SIGTERM, _on_sigterm)  # so `kill` also stops the claude child
    AGY._warm_spare()
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"cc-bridge listening on http://{HOST}:{PORT}", file=sys.stderr, flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        SESSION.shutdown()


if __name__ == "__main__":
    main()
