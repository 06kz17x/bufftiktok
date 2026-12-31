#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sys
import re
import json
import time
import glob
import queue
import shutil
import socket
import struct
import base64
import asyncio
import logging
import tempfile
import threading
import subprocess
import urllib.request
from collections import deque
from datetime import datetime, timezone

import discord
from discord import app_commands
from discord.ext import commands


def load_dotenv_simple():
    for name in (".env", os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")):
        if not os.path.isfile(name):
            continue
        try:
            with open(name, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    k = k.strip()
                    v = v.strip().strip('"').strip("'")
                    if k and k not in os.environ:
                        os.environ[k] = v
        except Exception:
            pass


load_dotenv_simple()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("tikbot")

DISCORD_TOKEN = os.environ.get("DISCORD_TOKEN", "").strip()
if not DISCORD_TOKEN:
    raise SystemExit("Missing DISCORD_TOKEN env var (set in environment or .env file)")

OWNER_ID = 1401288230724440094
DAILY_LIMIT_DEFAULT = 10
DATA_DIR = os.environ.get(
    "DATA_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"),
)
os.makedirs(DATA_DIR, exist_ok=True)
STORE_PATH = os.path.join(DATA_DIR, "store.json")
STORE_LOCK = threading.Lock()

SITES = {
    "Luồng 1": {
        "host": "tikfollowers.com",
        "followers": "https://tikfollowers.com/free-tiktok-followers",
        "likes": "https://tikfollowers.com/free-tiktok-like",
        "shares": "https://tikfollowers.com/free-tiktok-video-shares",
        "views": "https://tikfollowers.com/free-tiktok-video-views",
        "saves": "https://tikfollowers.com/free-tiktok-video-saves",
    },
    "Luồng 2": {
        "host": "tikfames.com",
        "followers": "https://tikfames.com/free-tiktok-fans",
        "likes": "https://tikfames.com/free-tiktok-likes",
        "shares": "https://tikfames.com/free-tiktok-video-shares",
        "views": "https://tikfames.com/free-tiktok-video-views",
        "saves": "https://tikfames.com/free-tiktok-favorites",
    },
}

SERVICES = {
    "followers": {
        "label": "Followers", "mode": "username", "tool": "followers",
        "search_type": "getUserDetails", "process_type": "followers",
        "unit": "followers",
    },
    "likes": {
        "label": "Likes", "mode": "video", "tool": "likes",
        "search_type": "videoDetails", "process_type": "like",
        "unit": "likes",
    },
    "shares": {
        "label": "Shares", "mode": "video", "tool": "shares",
        "search_type": "videoDetails", "process_type": "video_shares",
        "unit": "shares",
    },
    "views": {
        "label": "Views", "mode": "video", "tool": "views",
        "search_type": "videoDetails", "process_type": "video_views",
        "unit": "views",
    },
    "saves": {
        "label": "Saves", "mode": "video", "tool": "saves",
        "search_type": "videoDetails", "process_type": "video_saves",
        "unit": "saves",
    },
}

TOOL_SCOPE = "tools"

BLOCK_HOSTS = (
    "googlesyndication", "googletagmanager", "google-analytics",
    "doubleclick.net", "fundingchoicesmessages", "googleadservices",
    "pagead2.googlesyndication", "clarity.ms", "hotjar.com",
    "facebook.net", "connect.facebook",
)


class StopRequested(Exception):
    pass


class RateLimited(Exception):
    def __init__(self, wait=900, detail="HTTP 429"):
        super().__init__(detail)
        self.wait = max(60, min(7200, int(wait)))
        self.detail = detail


RATE_STATE = {"until": 0.0, "last_token": 0.0}
RATE_LOCK = threading.Lock()
TOKEN_MIN_GAP = 15.0


def utc_day_key(ts=None):
    dt = datetime.fromtimestamp(ts or time.time(), tz=timezone.utc)
    return dt.strftime("%Y-%m-%d")


def extract_follower_count(data):
    if not isinstance(data, dict):
        return None
    candidate_keys = (
        "follower_count", "followers_count", "followerCount",
        "followers", "follower_num", "fans",
    )
    for k in candidate_keys:
        v = data.get(k)
        if isinstance(v, (int, float)) and v > 0:
            return int(v)
        if isinstance(v, dict):
            for sub in ("count", "value", "total"):
                sv = v.get(sub)
                if isinstance(sv, (int, float)) and sv > 0:
                    return int(sv)
    for k in ("stats", "author", "author_stats", "user", "userInfo"):
        sub = data.get(k)
        if isinstance(sub, dict):
            found = extract_follower_count(sub)
            if found:
                return found
    return None


class Store:
    def __init__(self, path):
        self.path = path
        self.data = {
            "vip": [],
            "quota_extra": {},
            "daily_used": {},
            "day": utc_day_key(),
            "stats": {},
            "history": {},
        }
        self._load()

    def _load(self):
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                loaded = json.load(fh)
            if isinstance(loaded, dict):
                self.data.update(loaded)
        except Exception:
            pass

    def save(self):
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self.data, fh, ensure_ascii=False, indent=2)
            os.replace(tmp, self.path)
        except Exception as exc:
            log.error("Store save failed: %s", exc)

    def _roll_day(self):
        today = utc_day_key()
        if self.data.get("day") != today:
            self.data["day"] = today
            self.data["daily_used"] = {}
            self.save()

    def is_vip(self, user_id):
        self._roll_day()
        return str(user_id) in [str(x) for x in self.data.get("vip", [])]

    def add_vip(self, user_id):
        self._roll_day()
        uid = str(user_id)
        if uid not in [str(x) for x in self.data.get("vip", [])]:
            self.data.setdefault("vip", []).append(int(user_id))
            self.save()

    def remove_vip(self, user_id):
        self._roll_day()
        uid = str(user_id)
        self.data["vip"] = [x for x in self.data.get("vip", []) if str(x) != uid]
        self.save()

    def daily_limit(self, user_id):
        self._roll_day()
        base = DAILY_LIMIT_DEFAULT
        extra = int(self.data.get("quota_extra", {}).get(str(user_id), 0))
        return max(0, base + extra)

    def add_quota(self, user_id, amount):
        self._roll_day()
        uid = str(user_id)
        cur = int(self.data.get("quota_extra", {}).get(uid, 0))
        self.data.setdefault("quota_extra", {})[uid] = max(-1000, cur + int(amount))
        self.save()
        return self.daily_limit(uid)

    def used_today(self, user_id):
        self._roll_day()
        return int(self.data.get("daily_used", {}).get(str(user_id), 0))

    def remaining(self, user_id):
        return max(0, self.daily_limit(user_id) - self.used_today(user_id))

    def consume(self, user_id, amount=1):
        self._roll_day()
        if self.remaining(user_id) < amount:
            return False
        uid = str(user_id)
        self.data.setdefault("daily_used", {})[uid] = self.used_today(user_id) + amount
        self.save()
        return True

    def refund(self, user_id, amount=1):
        self._roll_day()
        uid = str(user_id)
        cur = self.used_today(user_id)
        self.data.setdefault("daily_used", {})[uid] = max(0, cur - amount)
        self.save()

    def record_stat(self, username, delivered_amount, source, real_followers=None):
        if not username:
            return
        key = str(username).lstrip("@").lower()
        with STORE_LOCK:
            stats = self.data.setdefault("stats", {})
            entry = stats.get(key, {})
            old_real = entry.get("real_followers")
            old_total = int(entry.get("total_delivered") or 0)
            try:
                amt = int(delivered_amount or 0)
            except Exception:
                amt = 0

            if real_followers and real_followers > 0:
                if entry.get("baseline_real") is None:
                    entry["baseline_real"] = max(0, real_followers - max(0, amt))
                entry["real_followers"] = int(real_followers)
                gained = max(0, int(real_followers) - int(entry.get("baseline_real") or 0))
                entry["real_gained"] = gained
            else:
                entry["real_gained"] = int(entry.get("real_gained") or 0) + max(0, amt)

            entry["total_delivered"] = old_total + max(0, amt)
            entry["last_amount"] = amt
            entry["source"] = source
            entry["updated"] = int(time.time())
            if old_real is None and real_followers:
                entry["real_followers"] = int(real_followers)
            stats[key] = entry

            hist = self.data.setdefault("history", {}).setdefault(key, [])
            hist.append({
                "ts": int(time.time()),
                "amount": amt,
                "source": source,
                "real_followers": real_followers or entry.get("real_followers"),
            })
            if len(hist) > 50:
                self.data["history"][key] = hist[-50:]
            self.save()

    def get_stat(self, username):
        key = str(username).lstrip("@").lower()
        with STORE_LOCK:
            return self.data.get("stats", {}).get(key)


STORE = Store(STORE_PATH)


def parse_time_value(value):
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)) or (
        isinstance(value, str) and value.strip().replace(".", "", 1).isdigit()
    ):
        try:
            number = float(value)
        except Exception:
            return None
        if number < 100000:
            return time.time() + number
        if number > 1e14:
            return number / 1e6
        if number > 1e11:
            return number / 1000.0
        return number
    try:
        text = str(value).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.astimezone()
        return dt.timestamp()
    except Exception:
        return None


def _ipv4_resolver_rule():
    hosts = []
    for info in SITES.values():
        host = info.get("host")
        if host and host not in hosts:
            hosts.append(host)
    for host in ("www.tikfollowers.com", "www.tikfames.com"):
        if host not in hosts:
            hosts.append(host)
    rules = []
    for host in hosts:
        try:
            ips = sorted({
                info[4][0] for info in socket.getaddrinfo(
                    host, 443, socket.AF_INET, socket.SOCK_STREAM
                )
            })
        except Exception:
            ips = []
        if ips:
            rules.append(f"MAP {host} {ips[0]}")
    return ", ".join(rules)


def _find_chromium():
    env_bin = os.environ.get("CHROMIUM_BIN", "").strip()
    if env_bin and os.path.isfile(env_bin) and os.access(env_bin, os.X_OK):
        return env_bin

    home = os.path.expanduser("~")
    patterns = [
        os.path.join(home, ".cache/ms-playwright/chromium-*/chrome-linux*/chrome"),
        os.path.join(home, ".cache/ms-playwright/chromium-*/chrome-linux*/headless_shell"),
        "/home/codespace/.cache/ms-playwright/chromium-*/chrome-linux*/chrome",
        "/root/.cache/ms-playwright/chromium-*/chrome-linux*/chrome",
    ]
    for pat in patterns:
        matches = sorted(glob.glob(pat), reverse=True)
        for m in matches:
            if os.path.isfile(m) and os.access(m, os.X_OK):
                return m

    prefix = os.environ.get("PREFIX", "")
    candidates = []
    if prefix:
        candidates += [
            os.path.join(prefix, "bin", n)
            for n in ("chromium", "chromium-browser", "google-chrome")
        ]
    candidates += [
        "chromium", "chromium-browser", "google-chrome",
        "google-chrome-stable", "chrome",
    ]
    for cand in candidates:
        if not cand:
            continue
        path = shutil.which(cand)
        if not path and os.path.isfile(cand) and os.access(cand, os.X_OK):
            path = cand
        if path:
            return path
    return None


def _free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _http_json(url, method="GET", timeout=5.0):
    req = urllib.request.Request(
        url, method=method, data=b"" if method == "PUT" else None
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def _chrome_user_agent(binary):
    major = "131"
    try:
        out = subprocess.run(
            [binary, "--version"], capture_output=True, text=True, timeout=5
        ).stdout
        match = re.search(r"(\d+)\.\d+\.\d+\.\d+", out or "")
        if match:
            major = match.group(1)
    except Exception:
        pass
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
    )


class WSClosed(Exception):
    pass


class WS:
    def __init__(self, url, timeout=60.0):
        if not url.startswith("ws://"):
            raise WSClosed(f"unsupported websocket url: {url}")
        rest = url[5:]
        hostport, _, path = rest.partition("/")
        path = "/" + path
        host, _, port_s = hostport.partition(":")
        port = int(port_s or 80)
        self.sock = socket.create_connection((host, port), timeout=timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {hostport}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise WSClosed("handshake: connection closed")
            buf += chunk
            if len(buf) > 65536:
                raise WSClosed("handshake: header too large")
        head, _, tail = buf.partition(b"\r\n\r\n")
        first = head.split(b"\r\n", 1)[0]
        if b" 101 " not in first:
            raise WSClosed("handshake failed: " + first.decode("latin1"))
        self._buf = tail
        self._timeout = timeout

    def _recv_exact(self, n):
        while len(self._buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise WSClosed("connection closed")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def _send_frame(self, opcode, payload):
        header = bytearray([0x80 | opcode])
        mask = os.urandom(4)
        size = len(payload)
        if size < 126:
            header.append(0x80 | size)
        elif size < 65536:
            header.append(0x80 | 126)
            header += struct.pack(">H", size)
        else:
            header.append(0x80 | 127)
            header += struct.pack(">Q", size)
        header += mask
        if size:
            masked = bytearray(payload)
            for i in range(size):
                masked[i] ^= mask[i & 3]
            body = bytes(masked)
        else:
            body = b""
        self.sock.sendall(bytes(header) + body)

    def send_text(self, text):
        self._send_frame(0x1, str(text).encode("utf-8"))

    def recv_text(self, timeout=None):
        self.sock.settimeout(self._timeout if timeout is None else timeout)
        fragments = []
        while True:
            b1, b2 = self._recv_exact(2)
            fin = b1 & 0x80
            opcode = b1 & 0x0F
            masked = b2 & 0x80
            size = b2 & 0x7F
            if size == 126:
                size = struct.unpack(">H", self._recv_exact(2))[0]
            elif size == 127:
                size = struct.unpack(">Q", self._recv_exact(8))[0]
            if size > 64 * 1024 * 1024:
                raise WSClosed("frame too large")
            mask = self._recv_exact(4) if masked else None
            payload = self._recv_exact(size)
            if mask:
                payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
            if opcode == 0x9:
                try:
                    self._send_frame(0xA, payload)
                except Exception:
                    pass
                continue
            if opcode == 0xA:
                continue
            if opcode == 0x8:
                try:
                    self._send_frame(0x8, b"")
                except Exception:
                    pass
                raise WSClosed("server closed")
            if opcode in (0x1, 0x2):
                fragments = [payload]
            elif opcode == 0x0:
                fragments.append(payload)
            else:
                continue
            if fin:
                return b"".join(fragments).decode("utf-8", "replace")

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


class CDPError(Exception):
    pass


class Page:
    def __init__(self, ws_url, browser=None, target_id=None):
        self.ws = WS(ws_url, timeout=60.0)
        self.browser = browser
        self.target_id = target_id
        self._id = 0

    def call(self, method, params=None, timeout=60.0):
        self._id += 1
        mid = self._id
        self.ws.send_text(json.dumps({
            "id": mid, "method": method, "params": params or {},
        }))
        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError(f"CDP timeout: {method}")
            try:
                msg = json.loads(self.ws.recv_text(timeout=remaining))
            except socket.timeout:
                raise TimeoutError(f"CDP timeout: {method}")
            except WSClosed:
                raise
            if msg.get("id") != mid:
                continue
            if "error" in msg:
                err = msg["error"]
                raise CDPError(f"{method}: {err.get('message', err)}")
            return msg.get("result", {})

    def evaluate(self, expression, timeout=60.0):
        result = self.call("Runtime.evaluate", {
            "expression": expression,
            "awaitPromise": True,
            "returnByValue": True,
            "userGesture": True,
        }, timeout=timeout)
        if "exceptionDetails" in result:
            details = result["exceptionDetails"]
            exc = details.get("exception") or {}
            desc = exc.get("description") or details.get("text") or "JS error"
            raise RuntimeError(str(desc).splitlines()[0][:300])
        return (result.get("result") or {}).get("value")

    def wait_for(self, expression, timeout=30.0, interval=0.25):
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            try:
                if self.evaluate(expression):
                    return True
            except (TimeoutError, WSClosed):
                raise
            except Exception as exc:
                last_err = exc
            time.sleep(interval)
        raise TimeoutError(
            f"Timeout waiting: {expression[:60]}"
            + (f" ({last_err})" if last_err else "")
        )

    def goto(self, url, timeout=60.0):
        self.call("Page.navigate", {"url": url}, timeout=timeout)
        host = url.split("://", 1)[-1].split("/", 1)[0]
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                href = self.evaluate("location.href", timeout=10.0) or ""
                if host in href and self.evaluate(
                    "document.readyState === 'complete'", timeout=10.0
                ):
                    return
            except (TimeoutError, WSClosed):
                raise
            except Exception:
                pass
            time.sleep(0.3)
        raise TimeoutError(f"Page load timeout: {url}")

    def close(self):
        try:
            self.ws.close()
        except Exception:
            pass
        if self.browser is not None and self.target_id:
            self.browser.close_target(self.target_id)
        self.browser = None


class Browser:
    def __init__(self, proxy=None, port=None):
        self.binary = _find_chromium()
        if not self.binary:
            raise RuntimeError(
                "Chromium not found. Set CHROMIUM_BIN or install Playwright Chromium."
            )
        self.port = int(port) if port else _free_port()
        self.profile = tempfile.mkdtemp(prefix="tiktok-booster-")
        self.log_path = os.path.join(self.profile, "chromium.log")
        self.proc = None
        self._logf = None
        self._lock = threading.Lock()

        base_args = [
            "--no-sandbox",
            "--disable-gpu",
            "--disable-dev-shm-usage",
            "--mute-audio",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
            "--disable-default-apps",
            "--disable-sync",
            "--disable-translate",
            "--disable-background-networking",
            "--disable-component-update",
            "--disable-domain-reliability",
            "--disable-client-side-phishing-detection",
            "--disable-renderer-backgrounding",
            "--disable-background-timer-throttling",
            "--disable-blink-features=AutomationControlled",
            "--disable-backgrounding-occluded-windows",
            "--blink-settings=imagesEnabled=false",
            "--force-device-scale-factor=1",
            "--window-size=900,640",
            "--disk-cache-size=1",
            "--media-cache-size=1",
            "--metrics-recording-only",
            "--js-flags=--max-old-space-size=256",
            f"--remote-debugging-port={self.port}",
            "--remote-allow-origins=*",
            f"--user-data-dir={self.profile}",
            "--user-agent=" + _chrome_user_agent(self.binary),
            "about:blank",
        ]
        features = [
            "Translate", "BackForwardCache", "AcceptCHFrame", "MediaRouter",
            "OptimizationHints", "InterestFeedContentSuggestions",
            "CalculateNativeWinOcclusion",
        ]
        resolver = _ipv4_resolver_rule()
        if resolver:
            base_args.append("--host-resolver-rules=" + resolver)
            features.append("DnsOverHttps")
        base_args.append("--disable-features=" + ",".join(features))
        proxy = (proxy or "").strip()
        if proxy:
            base_args.append("--proxy-server=" + proxy)
        self.base_args = base_args
        self._launch()

    def _launch(self):
        version_url = f"http://127.0.0.1:{self.port}/json/version"
        last_err = ""
        for mode in ("--headless=new", "--headless"):
            self._kill_proc()
            self._logf = open(self.log_path, "wb")
            self.proc = subprocess.Popen(
                [self.binary, mode] + self.base_args,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=self._logf,
                start_new_session=True,
            )
            deadline = time.time() + 30
            while time.time() < deadline:
                if self.proc.poll() is not None:
                    break
                try:
                    _http_json(version_url, timeout=1.0)
                    return
                except Exception:
                    time.sleep(0.3)
            last_err = self._log_tail()
        self.close()
        raise RuntimeError("Chromium failed to start: " + (last_err or "timeout"))

    def _log_tail(self):
        try:
            if self._logf is not None:
                self._logf.flush()
            with open(self.log_path, "rb") as fh:
                data = fh.read()[-600:]
            return data.decode("utf-8", "replace").strip()
        except Exception:
            return ""

    def _kill_proc(self):
        if self.proc is not None:
            try:
                if self.proc.poll() is None:
                    self.proc.terminate()
                    try:
                        self.proc.wait(timeout=5)
                    except Exception:
                        self.proc.kill()
            except Exception:
                pass
            self.proc = None
        if self._logf is not None:
            try:
                self._logf.close()
            except Exception:
                pass
            self._logf = None

    def ensure_alive(self):
        if self.proc is None or self.proc.poll() is not None:
            self._launch()

    def new_page(self):
        with self._lock:
            url = f"http://127.0.0.1:{self.port}/json/new?about:blank"
            try:
                info = _http_json(url, method="PUT", timeout=10.0)
            except Exception:
                info = _http_json(url, method="GET", timeout=10.0)
        ws_url = info.get("webSocketDebuggerUrl")
        if not ws_url:
            raise RuntimeError("Cannot create tab: " + str(info)[:200])
        page = Page(ws_url, browser=self, target_id=info.get("id"))
        try:
            page.call("Page.enable")
            page.call("Network.enable")
            page.call("Network.setBlockedURLs", {
                "urls": [f"*{host}*" for host in BLOCK_HOSTS],
            })
            page.call("Page.addScriptToEvaluateOnNewDocument", {
                "source": "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});",
            })
        except Exception:
            page.close()
            raise
        return page

    def close_target(self, target_id):
        try:
            _http_json(
                f"http://127.0.0.1:{self.port}/json/close/{target_id}",
                method="GET", timeout=2.0,
            )
        except Exception:
            pass

    def close(self):
        self._kill_proc()
        shutil.rmtree(self.profile, ignore_errors=True)


TS_INJECT_JS = """(() => {
    if (!window.__tsScriptLoaded) {
        window.__tsScriptLoaded = true;
        const s = document.createElement('script');
        s.src = 'https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit';
        document.head.append(s);
    }
    return true;
})()"""

FETCH_TOKEN_JS = """(async () => {
    const r = await fetch('/api/token?scope=' + encodeURIComponent(__SCOPE__), {
        credentials: 'same-origin', cache: 'no-store'
    });
    const j = await r.json().catch(() => ({}));
    return {ok: r.ok, status: r.status, token: j.token || null,
            retry: r.headers.get('Retry-After'),
            ra: r.headers.get('X-RateLimit-Reset'),
            hc: r.headers.get('X-Human-Check'), data: j};
})()"""

TS_RENDER_JS = """(function(sitekey) {
    const old = document.querySelector('#ts-widget');
    if (old) old.remove();
    document.body.insertAdjacentHTML('beforeend',
        '<div id="ts-widget" style="position:fixed;bottom:10px;right:10px;z-index:99999"></div>');
    window.__tsToken = null;
    window.__tsError = null;
    window.__tsWidget = window.turnstile.render('#ts-widget', {
        sitekey: sitekey,
        action: 'api',
        callback: function(t) { window.__tsToken = t; },
        'error-callback': function(e) { window.__tsError = String(e); },
        'expired-callback': function() { window.__tsToken = null; }
    });
    return true;
})(__SITEKEY__)"""

API_JS = """(async () => {
    const r = await fetch(__PATH__, {
        method: 'POST',
        credentials: 'same-origin',
        headers: {
            'content-type': 'application/json',
            'x-requested-with': 'XMLHttpRequest',
            'X-Request-Token': __REQ__,
            'X-Human-Check': __HUMAN__
        },
        body: JSON.stringify(__BODY__)
    });
    const text = await r.text();
    let data = null;
    try { data = text ? JSON.parse(text) : null; } catch (_) { data = null; }
    return {status: r.status, data: data, raw: text.slice(0, 1000),
            retry: r.headers.get('Retry-After')};
})()"""


class SiteClient:
    def __init__(self, browser, stop_event, base_url):
        self.browser = browser
        self.stop_event = stop_event
        self.base_url = base_url
        self.page = None
        self.reset()

    def _check_stop(self):
        if self.stop_event.is_set():
            raise StopRequested()

    def reset(self):
        self._close_page()
        self._check_stop()
        self.browser.ensure_alive()
        page = self.browser.new_page()
        try:
            page.goto(self.base_url, timeout=60000)
            self.stop_event.wait(0.8)
            self._check_stop()
            page.evaluate(TS_INJECT_JS)
            page.wait_for(
                "typeof window.turnstile === 'object' && window.turnstile !== null "
                "&& typeof window.turnstile.render === 'function'",
                timeout=30000,
            )
        except Exception:
            try:
                page.close()
            except Exception:
                pass
            raise
        self.page = page

    def _close_page(self):
        page = self.page
        self.page = None
        if page is not None:
            try:
                page.close()
            except Exception:
                pass

    def close(self):
        self._close_page()

    def _request_token(self):
        self._check_stop()
        with RATE_LOCK:
            now = time.monotonic()
            if now < RATE_STATE["until"]:
                wait = int(RATE_STATE["until"] - now)
                raise RateLimited(
                    wait=max(60, wait),
                    detail="Tạm nghỉ do bị giới hạn tần suất",
                )
            gap = TOKEN_MIN_GAP - (now - RATE_STATE["last_token"])
        if gap > 0:
            self.stop_event.wait(gap)
            self._check_stop()
        with RATE_LOCK:
            RATE_STATE["last_token"] = time.monotonic()
        try:
            data = self._fetch_token()
        except RateLimited as exc:
            with RATE_LOCK:
                RATE_STATE["until"] = time.monotonic() + exc.wait
            raise
        return data

    def _fetch_token(self):
        expression = FETCH_TOKEN_JS.replace("__SCOPE__", json.dumps(TOOL_SCOPE))
        data = self.page.evaluate(expression, timeout=30.0)
        if data.get("status") in (429, 403):
            retry = data.get("retry") or data.get("ra")
            try:
                wait = float(retry) if retry else 900
            except Exception:
                wait = 900
            if wait < 100000 and wait > 7200:
                wait = 7200
            raise RateLimited(
                wait=wait,
                detail=f"Không lấy được request token (HTTP {data.get('status')})",
            )
        if not data["ok"] or not data["token"]:
            raise RuntimeError(f"Không lấy được request token (HTTP {data['status']})")
        if not data["hc"]:
            raise RuntimeError("Máy chủ không trả sitekey kiểm tra người dùng")
        return data["token"], data["hc"]

    def _solve_turnstile(self, sitekey):
        self._check_stop()
        self.page.evaluate(
            TS_RENDER_JS.replace("__SITEKEY__", json.dumps(sitekey)),
            timeout=20.0,
        )
        deadline = time.time() + 45
        while time.time() < deadline:
            self._check_stop()
            self.stop_event.wait(0.5)
            state = self.page.evaluate(
                "({token: window.__tsToken, error: window.__tsError})",
                timeout=15.0,
            )
            if state["token"]:
                return state["token"]
            if state["error"]:
                raise RuntimeError(f"Cloudflare verification failed: {state['error']}")
        raise RuntimeError("Timeout waiting for Cloudflare Turnstile")

    def _api(self, path, body, progress=None):
        progress = progress or (lambda _msg: None)
        progress("Đang lấy request token...")
        request_token, sitekey = self._request_token()
        progress("Đang xác minh Cloudflare Turnstile...")
        human_token = self._solve_turnstile(sitekey)
        progress("Đang gửi yêu cầu tới máy chủ...")
        expression = (
            API_JS.replace("__PATH__", json.dumps(path))
            .replace("__REQ__", json.dumps(request_token))
            .replace("__HUMAN__", json.dumps(human_token))
            .replace("__BODY__", json.dumps(body))
        )
        result = self.page.evaluate(expression, timeout=45.0)
        if result["status"] == 429:
            try:
                wait = float(result.get("retry") or 900)
            except Exception:
                wait = 900
            exc = RateLimited(
                wait=wait, detail="Máy chủ giới hạn tần suất (HTTP 429)"
            )
            with RATE_LOCK:
                RATE_STATE["until"] = max(
                    RATE_STATE["until"], time.monotonic() + exc.wait
                )
            raise exc
        return result["status"], result["data"], result["raw"]

    @staticmethod
    def _error_text(status, data, raw):
        if isinstance(data, dict):
            msg = data.get("message") or data.get("code") or ""
            code = data.get("code")
            if code and code not in msg:
                return f"HTTP {status} [{code}] {msg}".strip()
            if msg:
                return f"HTTP {status}: {msg}"
        return f"HTTP {status}: {raw or 'no response'}"

    def process_once(self, service_key, target, progress=None):
        try:
            return self._process_once(service_key, target, progress)
        except RateLimited as exc:
            return {
                "kind": "cooldown",
                "wait": exc.wait,
                "message": f"{exc.detail}; nghỉ {exc.wait}s",
            }

    def _process_once(self, service_key, target, progress=None):
        progress = progress or (lambda _msg: None)
        info = SERVICES[service_key]
        label = info["label"]
        mode = info["mode"]
        tool = info["tool"]
        search_type = info["search_type"]
        process_type = info["process_type"]
        unit = info["unit"]
        display = f"@{target}" if mode == "username" else target

        progress(f"Đang tìm kiếm {display}...")
        status, data, raw = self._api(
            "/api/search",
            {"input": target, "type": search_type, "tool": tool},
            progress=progress,
        )
        required = "user_id" if mode == "username" else "aweme_id"
        if (
            status != 200
            or not isinstance(data, dict)
            or not data.get(required)
        ):
            noun = "tài khoản" if mode == "username" else "video"
            code = data.get("code") if isinstance(data, dict) else None
            not_found = (
                (status == 200 and isinstance(data, dict) and not data.get(required))
                or status in (400, 404)
                or code in ("not_found", "invalid_input")
            )
            if not_found:
                message = (
                    f"Không tìm thấy {noun} {display} "
                    f"({self._error_text(status, data, raw)})"
                )
            else:
                message = (
                    f"Lỗi {label} cho {display}: "
                    f"{self._error_text(status, data, raw)}"
                )
            return {"kind": "error", "message": message}

        real_followers = extract_follower_count(data) if mode == "username" else None

        payload = {"type": process_type}
        if data.get("username"):
            payload["username"] = str(data["username"])
        if data.get("user_id"):
            payload["user_id"] = str(data["user_id"])
        if data.get("aweme_id"):
            payload["aweme_id"] = str(data["aweme_id"])

        progress(f"Đã tìm thấy {display}, đang gửi yêu cầu...")
        status, done, raw = self._api("/api/process", payload, progress=progress)

        if status == 200 and isinstance(done, dict) and done.get("status") == "success":
            delivery = done.get("delivery") or {}
            server_target = delivery.get("target") or ""
            if mode == "username":
                default_target = f"@{data.get('username') or target}"
                final_target = (
                    server_target
                    if server_target.startswith("@") and len(server_target) > 1
                    else default_target
                )
            else:
                final_target = display
            source = (
                done.get("source")
                or delivery.get("source")
                or done.get("provider")
                or delivery.get("provider")
                or "site"
            )
            return {
                "kind": "success",
                "target": final_target,
                "amount": delivery.get("amount"),
                "unit": delivery.get("unit") or unit,
                "next_at": parse_time_value(done.get("next_at")),
                "source": source,
                "real_followers": real_followers,
            }

        code = done.get("code") if isinstance(done, dict) else None
        if status == 429 or code == "cooldown":
            retry_at = (
                parse_time_value(done.get("retry_at"))
                if isinstance(done, dict) else None
            )
            if retry_at is None and isinstance(done, dict):
                retry_at = parse_time_value(done.get("next_at"))
            wait = max(1, int(retry_at - time.time())) if retry_at else 900
            daily = done.get("daily_limit") if isinstance(done, dict) else None
            if daily is not None and retry_at is None:
                wait = 3600
            return {
                "kind": "cooldown",
                "wait": min(wait, 3600),
                "message": self._error_text(status, done, raw),
            }

        return {
            "kind": "error",
            "message": f"Lỗi cho {display}: "
                       f"{self._error_text(status, done, raw)}",
        }


class BuffWorker(threading.Thread):
    def __init__(self, site_name, base_url, service_targets,
                 stop_event, out_queue, browser, loop=False):
        super().__init__(daemon=True)
        self.site_name = site_name
        self.base_url = base_url
        self.service_targets = service_targets
        self.service_keys = list(service_targets.keys())
        self.stop_event = stop_event
        self.out_queue = out_queue
        self.browser = browser
        self.loop = loop

    def emit(self, kind, *payload):
        self.out_queue.put((kind, *payload))

    def log(self, text, tag="info", service_key=None):
        if service_key is None:
            prefix = f"[{self.site_name}]"
        else:
            prefix = f"[{self.site_name} • {SERVICES[service_key]['label']}]"
        self.emit("log", f"{prefix} {text}", tag)

    def set_status(self, service_key, text):
        self.emit("status", self.site_name, service_key, text)

    @staticmethod
    def _display(service_key, target):
        mode = SERVICES[service_key]["mode"]
        return f"@{target}" if mode == "username" else target

    def wait_seconds(self, seconds, service_key):
        remaining = max(0, int(seconds))
        last = None
        while remaining > 0 and not self.stop_event.is_set():
            if remaining != last:
                self.set_status(service_key, f"Chờ cooldown: {remaining} giây")
                last = remaining
            self.stop_event.wait(1)
            remaining -= 1

    def run(self):
        bot = None
        try:
            for service_key in self.service_keys:
                self.set_status(service_key, "Đang mở trang...")
            self.log("Đang mở trang...", "info")
            while not self.stop_event.is_set():
                try:
                    bot = SiteClient(self.browser, self.stop_event, self.base_url)
                    break
                except StopRequested:
                    raise
                except Exception as exc:
                    self.log(f"Mở trang lỗi: {exc} — thử lại sau 5 giây", "error")
                    self.set_status(
                        next(iter(self.service_keys)), "Lỗi mở trang, thử lại..."
                    )
                    self.stop_event.wait(5)
            if bot is None:
                return
            self.log("Trình duyệt sẵn sàng, bắt đầu chạy.", "success")
            for service_key in self.service_keys:
                self.set_status(service_key, "Sẵn sàng")

            tasks = [
                (service_key, target)
                for service_key in self.service_keys
                for target in self.service_targets[service_key]
            ]
            if not tasks:
                return
            cooldowns = {}
            runs = 0
            max_runs = 1 if not self.loop else 10**9

            while not self.stop_event.is_set() and runs < max_runs:
                now = time.time()
                eligible = [
                    (service_key, target)
                    for service_key, target in tasks
                    if cooldowns.get((service_key, target), 0) <= now
                ]
                if not eligible:
                    wake_key = min(cooldowns, key=cooldowns.get)
                    wake = cooldowns[wake_key]
                    self.wait_seconds(max(1, wake - now), wake_key[0])
                    continue

                for service_key, target in eligible:
                    if self.stop_event.is_set():
                        break
                    display = self._display(service_key, target)
                    self.set_status(service_key, f"Đang buff {display}...")
                    self.log(f"Bắt đầu buff {display}", "info", service_key)
                    try:
                        result = bot.process_once(
                            service_key, target,
                            progress=lambda msg, s=service_key: self.log(msg, "info", s),
                        )
                    except StopRequested:
                        raise
                    except Exception as exc:
                        self.log(f"Lỗi {display}: {exc}", "error", service_key)
                        self.set_status(service_key, f"Lỗi {display}")
                        cooldowns[(service_key, target)] = time.time() + 5
                        try:
                            bot.reset()
                        except StopRequested:
                            raise
                        except Exception as exc2:
                            self.log(
                                f"Không mở lại được trang: {exc2}",
                                "error", service_key,
                            )
                        continue

                    kind = result.get("kind")
                    if kind == "success":
                        amount = result.get("amount")
                        result_target = result.get("target") or display
                        unit = result.get("unit") or SERVICES[service_key]["unit"]
                        source = result.get("source") or self.site_name
                        real_followers = result.get("real_followers")
                        extra = f" (+{amount} {unit})" if amount is not None else ""
                        real_text = ""
                        if service_key == "followers":
                            username_key = result_target.lstrip("@")
                            STORE.record_stat(
                                username_key, amount or 0, self.site_name, real_followers
                            )
                            stat = STORE.get_stat(username_key) or {}
                            if real_followers:
                                real_text = (
                                    f" | FL thực: {real_followers}"
                                    f" (tăng {stat.get('real_gained', 0)})"
                                )
                            elif stat.get("real_gained") is not None:
                                real_text = f" | FL thực tăng: {stat.get('real_gained', 0)}"
                        self.log(
                            f"Thành công {result_target}{extra} — nguồn: {self.site_name}/{source}{real_text}",
                            "success", service_key,
                        )
                        self.emit(
                            "count", amount or 0, service_key,
                            result_target, f"{self.site_name}/{source}",
                            self.site_name, real_followers,
                        )
                        if amount is not None:
                            self.set_status(service_key, f"Thành công +{amount} {unit}")
                        else:
                            self.set_status(service_key, "Thành công")
                        now_done = time.time()
                        next_at = result.get("next_at")
                        if not isinstance(next_at, (int, float)) or next_at <= now_done:
                            next_at = now_done + 900
                        next_at = min(next_at, now_done + 3600)
                        cooldowns[(service_key, target)] = next_at
                        runs += 1
                    elif kind == "cooldown":
                        wait = result.get("wait") or 900
                        cooldowns[(service_key, target)] = time.time() + wait
                        self.log(
                            f"{display} cooldown {wait} giây ({result.get('message', '')})",
                            "warn", service_key,
                        )
                        self.set_status(service_key, f"Cooldown {wait} giây")
                    else:
                        self.log(
                            result.get("message", f"Lỗi {display}"),
                            "error", service_key,
                        )
                        self.set_status(service_key, f"Lỗi {display}")
                        cooldowns[(service_key, target)] = time.time() + 5

                if not self.stop_event.is_set() and runs < max_runs:
                    self.stop_event.wait(1)

        except StopRequested:
            pass
        except Exception as exc:
            self.log(f"Lỗi hệ thống: {exc}", "error")
        finally:
            if bot is not None:
                try:
                    bot.close()
                except Exception:
                    pass
            for service_key in self.service_keys:
                self.emit("done", self.site_name, service_key)


class Session:
    def __init__(self, user_id, selected, usernames, videos, loop=False):
        self.user_id = user_id
        self.selected = list(selected)
        self.usernames = list(usernames)
        self.videos = list(videos)
        self.loop = loop
        self.stop_event = threading.Event()
        self.out_queue = queue.Queue()
        self.workers = {}
        self.message = None
        self.started_at = time.time()
        self.total_runs = 0
        self.total_amount = 0
        self.real_gained = {}
        self.status = {
            (site, svc): "Đang khởi động..."
            for site in SITES for svc in self.selected
        }
        self.logs = deque(maxlen=200)
        self.sources = {}

    def is_alive(self):
        return any(w.is_alive() for w in self.workers.values())

    def stop(self):
        self.stop_event.set()


ACTIVE = {}
BROWSER = None
BROWSER_LOCK = threading.Lock()
MAX_SESSIONS = int(os.environ.get("MAX_SESSIONS", "3"))


def get_browser():
    global BROWSER
    with BROWSER_LOCK:
        if BROWSER is None:
            BROWSER = Browser(proxy=os.environ.get("BOT_PROXY"))
        else:
            try:
                BROWSER.ensure_alive()
            except Exception:
                try:
                    BROWSER.close()
                except Exception:
                    pass
                BROWSER = Browser(proxy=os.environ.get("BOT_PROXY"))
        return BROWSER


def close_browser():
    global BROWSER
    with BROWSER_LOCK:
        if BROWSER is not None:
            try:
                BROWSER.close()
            except Exception:
                pass
            BROWSER = None


def drain(session):
    changed = False
    try:
        while True:
            kind, *payload = session.out_queue.get_nowait()
            changed = True
            if kind == "log":
                text, tag = payload
                session.logs.append((time.strftime("%H:%M:%S"), text, tag))
            elif kind == "status":
                site_name, service_key, text = payload
                session.status[(site_name, service_key)] = text
            elif kind == "count":
                amount = payload[0] or 0
                service_key = payload[1] if len(payload) > 1 else None
                target = payload[2] if len(payload) > 2 else ""
                source = payload[3] if len(payload) > 3 else "unknown"
                real_followers = payload[5] if len(payload) > 5 else None
                session.total_runs += 1
                session.total_amount += amount
                if target:
                    session.sources[target] = source
                    if service_key == "followers":
                        stat = STORE.get_stat(target.lstrip("@")) or {}
                        session.real_gained[target] = stat.get("real_gained", amount)
            elif kind == "done":
                site_name, service_key = payload[0], payload[1]
                session.status[(site_name, service_key)] = (
                    "Đã dừng" if session.stop_event.is_set() else "Đã kết thúc"
                )
    except queue.Empty:
        pass
    return changed


def render_session(session):
    embed = discord.Embed(
        title="TikTok Booster" + (" — treo liên tục" if session.loop else " — đang chạy"),
        color=discord.Color.purple() if session.loop else discord.Color.blurple(),
        timestamp=datetime.now(),
    )
    labels = ", ".join(SERVICES[k]["label"] for k in session.selected)
    embed.add_field(name="Dịch vụ", value=labels, inline=False)
    if session.usernames:
        embed.add_field(
            name="Username",
            value=", ".join("@" + u for u in session.usernames)[:1024],
            inline=True,
        )
    if session.videos:
        embed.add_field(name="Video", value=f"{len(session.videos)} link", inline=True)
    embed.add_field(
        name="Tổng",
        value=f"{session.total_runs} lượt • {session.total_amount} lượng",
        inline=False,
    )

    lines = []
    for site in SITES:
        lines.append(f"**{site}**")
        for svc in session.selected:
            txt = session.status.get((site, svc), "Chưa chạy")
            lines.append(f"  • {SERVICES[svc]['label']}: {txt}")
    embed.add_field(name="Trạng thái", value="\n".join(lines)[:1024], inline=False)

    if session.real_gained:
        rg = [f"@{u}: +{v} FL thực" for u, v in list(session.real_gained.items())[:10]]
        embed.add_field(name="Follow thực tăng", value="\n".join(rg)[:1024], inline=False)

    if session.sources:
        src_lines = [f"{t}: {s}" for t, s in list(session.sources.items())[:10]]
        embed.add_field(name="Nguồn gửi", value="\n".join(src_lines)[:1024], inline=False)

    if session.logs:
        log_text = "\n".join(
            f"`{stamp}` {text}" for stamp, text, _ in list(session.logs)[-6:]
        )
        embed.add_field(name="Nhật ký", value=log_text[:1024], inline=False)
    return embed


async def update_loop(session):
    last_edit = 0.0
    try:
        while session.is_alive():
            changed = drain(session)
            now = time.time()
            if changed and now - last_edit >= 2.0 and session.message:
                try:
                    await session.message.edit(
                        embed=render_session(session), view=StopView(session)
                    )
                except discord.HTTPException:
                    pass
                last_edit = now
            await asyncio.sleep(0.25)

        drain(session)
        if session.message:
            try:
                await session.message.edit(embed=render_session(session), view=None)
            except discord.HTTPException:
                pass
    finally:
        ACTIVE.pop(session.user_id, None)


class StopView(discord.ui.View):
    def __init__(self, session: Session):
        super().__init__(timeout=None)
        self.session = session

    @discord.ui.button(label="DỪNG", style=discord.ButtonStyle.danger)
    async def stop_button(self, interaction: discord.Interaction, button):
        if interaction.user.id != self.session.user_id and interaction.user.id != OWNER_ID:
            try:
                await interaction.response.send_message(
                    "Đây không phải phiên của bạn.", ephemeral=True
                )
            except discord.HTTPException:
                pass
            return
        self.session.stop()
        button.disabled = True
        button.label = "Đang dừng..."
        try:
            await interaction.response.edit_message(view=self)
        except discord.HTTPException:
            pass


intents = discord.Intents.default()
bot = commands.Bot(command_prefix="!", intents=intents)


@bot.event
async def on_ready():
    try:
        await bot.tree.sync()
    except Exception as exc:
        log.error("Sync slash command failed: %s", exc)
    log.info("Bot online: %s | Owner: %s", bot.user, OWNER_ID)
    log.info("Chromium binary: %s", _find_chromium())


def parse_targets(values, mode):
    result = []
    raw = ",".join(values) if isinstance(values, (list, tuple)) else str(values or "")
    for item in re.split(r"[,\s]+", raw.strip()):
        name = item.strip()
        if mode == "username":
            name = name.lstrip("@").strip()
        if name and name not in result:
            result.append(name)
    return result


def parse_services(raw):
    keys = list(SERVICES)
    picked = []
    for token in re.split(r"[,\s]+", str(raw).strip().lower()):
        if not token:
            continue
        if token.isdigit():
            idx = int(token) - 1
            if 0 <= idx < len(keys) and keys[idx] not in picked:
                picked.append(keys[idx])
            continue
        for key, info in SERVICES.items():
            if token == key or token == info["label"].lower():
                if key not in picked:
                    picked.append(key)
                break
    return [k for k in keys if k in picked]


def validate_targets(selected, username, video):
    need_user = "followers" in selected
    need_video = any(SERVICES[k]["mode"] == "video" for k in selected)
    usernames = parse_targets(username, "username") if username else []
    videos = parse_targets(video, "video") if video else []
    if need_user and not usernames:
        return None, None, "Cần ít nhất một username cho Followers."
    if need_video and not videos:
        return None, None, "Cần ít nhất một link video."
    return usernames, videos, None


async def safe_defer(interaction: discord.Interaction):
    try:
        await interaction.response.defer(thinking=True)
        return True
    except discord.NotFound:
        return False
    except discord.HTTPException:
        return False


async def safe_followup(interaction: discord.Interaction, content=None, **kwargs):
    try:
        return await interaction.followup.send(content=content, **kwargs)
    except discord.HTTPException:
        return None


async def launch_session(interaction, selected, usernames, videos, loop, consume_quota=True):
    if consume_quota:
        if not STORE.consume(interaction.user.id, 1):
            await safe_followup(
                interaction,
                f"Hết lượt hôm nay ({STORE.daily_limit(interaction.user.id)} lượt/ngày). "
                "Reset lúc 00:00 GMT.",
                ephemeral=True,
            )
            return

    loop_run = asyncio.get_running_loop()
    try:
        browser = await loop_run.run_in_executor(None, get_browser)
    except Exception as exc:
        if consume_quota:
            STORE.refund(interaction.user.id, 1)
        await safe_followup(interaction, f"Không mở được Chromium: {exc}")
        return

    session = Session(interaction.user.id, selected, usernames, videos, loop=loop)
    ACTIVE[interaction.user.id] = session

    service_targets = {}
    for svc in selected:
        service_targets[svc] = (
            list(usernames) if SERVICES[svc]["mode"] == "username" else list(videos)
        )

    for site_name, site_urls in SITES.items():
        entry_url = site_urls[selected[0]]
        worker = BuffWorker(
            site_name, entry_url, service_targets,
            session.stop_event, session.out_queue, browser, loop=loop,
        )
        session.workers[site_name] = worker
        worker.start()

    labels = ", ".join(SERVICES[k]["label"] for k in selected)
    session.logs.append((time.strftime("%H:%M:%S"), f"Bắt đầu [{labels}]", "info"))

    msg = await safe_followup(
        interaction,
        embed=render_session(session),
        view=StopView(session),
        wait=True,
    )
    if msg is not None:
        session.message = msg

    asyncio.create_task(update_loop(session))


@bot.tree.command(name="buff", description="Buff TikTok (1 lượt/ngày)")
@app_commands.describe(
    services="followers,likes,shares,views,saves (hoặc số 1..5)",
    username="Username TikTok cho Followers",
    video="Link video TikTok",
)
async def buff(
    interaction: discord.Interaction,
    services: str,
    username: str = "",
    video: str = "",
):
    if not await safe_defer(interaction):
        return

    if interaction.user.id in ACTIVE and ACTIVE[interaction.user.id].is_alive():
        await safe_followup(
            interaction, "Bạn đang có phiên chạy. Dùng `/stop` trước.", ephemeral=True
        )
        return

    active_count = sum(1 for s in ACTIVE.values() if s.is_alive())
    if active_count >= MAX_SESSIONS:
        await safe_followup(
            interaction, f"Đã đạt giới hạn {MAX_SESSIONS} phiên đồng thời.", ephemeral=True
        )
        return

    selected = parse_services(services)
    if not selected:
        await safe_followup(interaction, "Chọn ít nhất một dịch vụ.", ephemeral=True)
        return

    usernames, videos, err = validate_targets(selected, username, video)
    if err:
        await safe_followup(interaction, err, ephemeral=True)
        return

    await launch_session(interaction, selected, usernames, videos, loop=False)


@bot.tree.command(name="treo", description="Treo buff liên tục (chỉ VIP/owner)")
@app_commands.describe(
    services="followers,likes,shares,views,saves (hoặc số 1..5)",
    username="Username TikTok cho Followers",
    video="Link video TikTok",
)
async def treo(
    interaction: discord.Interaction,
    services: str,
    username: str = "",
    video: str = "",
):
    if not await safe_defer(interaction):
        return

    if not STORE.is_vip(interaction.user.id) and interaction.user.id != OWNER_ID:
        await safe_followup(
            interaction, "Chỉ VIP mới dùng được `/treo`.", ephemeral=True
        )
        return

    if interaction.user.id in ACTIVE and ACTIVE[interaction.user.id].is_alive():
        await safe_followup(
            interaction, "Bạn đang có phiên chạy. Dùng `/stop` trước.", ephemeral=True
        )
        return

    active_count = sum(1 for s in ACTIVE.values() if s.is_alive())
    if active_count >= MAX_SESSIONS:
        await safe_followup(
            interaction, f"Đã đạt giới hạn {MAX_SESSIONS} phiên đồng thời.", ephemeral=True
        )
        return

    selected = parse_services(services)
    if not selected:
        await safe_followup(interaction, "Chọn ít nhất một dịch vụ.", ephemeral=True)
        return

    usernames, videos, err = validate_targets(selected, username, video)
    if err:
        await safe_followup(interaction, err, ephemeral=True)
        return

    await launch_session(
        interaction, selected, usernames, videos, loop=True, consume_quota=False
    )


@bot.tree.command(name="stop", description="Dừng phiên buff của bạn")
async def stop(interaction: discord.Interaction):
    if not await safe_defer(interaction):
        return
    session = ACTIVE.get(interaction.user.id)
    if not session or not session.is_alive():
        await safe_followup(interaction, "Bạn không có phiên nào.", ephemeral=True)
        return
    session.stop()
    await safe_followup(interaction, "Đang dừng phiên buff của bạn...")


@bot.tree.command(name="status", description="Xem trạng thái phiên buff và lượt còn lại")
async def status(interaction: discord.Interaction):
    if not await safe_defer(interaction):
        return
    session = ACTIVE.get(interaction.user.id)
    rem = STORE.remaining(interaction.user.id)
    limit = STORE.daily_limit(interaction.user.id)
    vip_tag = "VIP" if STORE.is_vip(interaction.user.id) or interaction.user.id == OWNER_ID else "Thường"
    if not session:
        await safe_followup(
            interaction,
            f"Không có phiên chạy. Lượt hôm nay: {rem}/{limit} ({vip_tag}).",
            ephemeral=True,
        )
        return
    await safe_followup(
        interaction,
        content=f"Lượt còn lại: {rem}/{limit} ({vip_tag})",
        embed=render_session(session),
        ephemeral=True,
    )


@bot.tree.command(name="vip", description="Thêm/xóa VIP (owner)")
@app_commands.describe(user="Người dùng", action="add hoặc remove")
async def vip(interaction: discord.Interaction, user: discord.User, action: str = "add"):
    if not await safe_defer(interaction):
        return
    if interaction.user.id != OWNER_ID:
        await safe_followup(interaction, "Chỉ owner dùng được.", ephemeral=True)
        return
    if action.lower() == "remove":
        STORE.remove_vip(user.id)
        await safe_followup(interaction, f"Đã xóa VIP cho {user.mention}.", ephemeral=True)
    else:
        STORE.add_vip(user.id)
        await safe_followup(interaction, f"Đã thêm VIP cho {user.mention}.", ephemeral=True)


@bot.tree.command(name="luot", description="Cộng/trừ lượt buff hằng ngày (owner)")
@app_commands.describe(user="Người dùng", amount="Số lượt cộng thêm (âm để trừ)")
async def luot(interaction: discord.Interaction, user: discord.User, amount: int):
    if not await safe_defer(interaction):
        return
    if interaction.user.id != OWNER_ID:
        await safe_followup(interaction, "Chỉ owner dùng được.", ephemeral=True)
        return
    new_limit = STORE.add_quota(user.id, amount)
    await safe_followup(
        interaction,
        f"{user.mention}: giới hạn ngày mới = {new_limit} lượt.",
        ephemeral=True,
    )


@bot.tree.command(name="thongbao", description="Xem số follower thực đã tăng và nguồn gửi")
@app_commands.describe(username="Username TikTok cần kiểm tra")
async def thongbao(interaction: discord.Interaction, username: str):
    if not await safe_defer(interaction):
        return
    stat = STORE.get_stat(username)
    clean = username.lstrip("@")
    if not stat:
        await safe_followup(
            interaction, f"Chưa có dữ liệu thực cho @{clean}.", ephemeral=True
        )
        return
    updated = datetime.fromtimestamp(stat.get("updated", 0)).strftime("%H:%M:%S %d/%m/%Y")
    embed = discord.Embed(
        title=f"Thống kê thực — @{clean}",
        color=discord.Color.green(),
    )
    real_followers = stat.get("real_followers")
    real_gained = stat.get("real_gained", 0)
    total_delivered = stat.get("total_delivered", 0)
    embed.add_field(
        name="Follow thực tăng",
        value=str(real_gained),
        inline=True,
    )
    embed.add_field(
        name="Tổng server báo",
        value=str(total_delivered),
        inline=True,
    )
    embed.add_field(
        name="Follow thực hiện tại",
        value=str(real_followers) if real_followers else "API không trả về",
        inline=True,
    )
    embed.add_field(
        name="Nguồn",
        value=str(stat.get("source", "unknown")),
        inline=False,
    )
    embed.add_field(
        name="Lần gần nhất",
        value=f"+{stat.get('last_amount', 0)}",
        inline=True,
    )
    embed.add_field(name="Cập nhật", value=updated, inline=True)
    diff = total_delivered - real_gained
    if diff > 0:
        embed.set_footer(text=f"Cảnh báo: lệch {diff} so với báo cáo server")
    await safe_followup(interaction, embed=embed, ephemeral=True)


@bot.tree.command(name="about", description="Thông tin tác giả")
async def about(interaction: discord.Interaction):
    embed = discord.Embed(
        title="TikTok Booster",
        description=(
            "Bot buff TikTok — lõi bởi TPC.\n"
            "Telegram: @dcmmnhinlolj\n"
            "Group: @tonghophaxfree"
        ),
        color=discord.Color.green(),
    )
    try:
        await interaction.response.send_message(embed=embed)
    except discord.HTTPException:
        pass


def main():
    try:
        bot.run(DISCORD_TOKEN)
    finally:
        close_browser()


if __name__ == "__main__":
    main()
  
