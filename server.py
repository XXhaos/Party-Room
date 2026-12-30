#!/usr/bin/env python3
"""
JBL Authentics 200 — Mac Low-Latency Spotify Connect + LAN Shared Web Controller.

Architecture:
  1. Supervises `go-librespot` (persistent Spotify session, internal search & library API,
     s16le 44.1kHz stereo PCM output to a managed non-blocking FIFO).
  2. Bridges PCM into `cliairplay` using native AirPlay 2 Buffered (type 103) + PTP clock
     bound directly to LAN `en0`, enabling hardware `FLUSHBUFFERED` warm track switches
     (~0.3-0.8s) and complete isolation from macOS system audio.
  3. Serves a zero-login responsive Web UI + real-time WebSocket state broadcaster on :8095
     so anyone on the home LAN can search, browse playlists, queue, skip, and adjust volume.
"""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict, deque
import contextlib
import errno
import gzip
import hashlib
import html
import io
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
import random
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
import zlib
from pathlib import Path
from typing import Any, Callable

import aiohttp
from aiohttp import web
try:
    from aiohttp_socks import ProxyConnector
except ImportError:
    ProxyConnector = None  # type: ignore[assignment]
import qrcode
import qrcode.image.svg
import yaml

from soloist_engine import SoloistEngine
from spotify_catalog import SpotifyCatalogClient
from tls_manager import CloudflareAcmeTlsManager

BASE_DIR = Path(__file__).resolve().parent
BIN_DIR = BASE_DIR / "bin"
DATA_DIR = BASE_DIR / "data"
LIBRESPOT_DIR = DATA_DIR / "go-librespot"
CACHE_DIR = DATA_DIR / "audio-cache"
IMG_CACHE_DIR = DATA_DIR / "img-cache"
RUN_DIR = BASE_DIR / "run"
STATIC_DIR = BASE_DIR / "static"

GO_LIBRESPOT_BIN = BIN_DIR / "go-librespot"
CLIAIRPLAY_BIN = BIN_DIR / "cliairplay"

PCM_FIFO_PATH = RUN_DIR / "spotify_pcm.fifo"
CMD_FIFO_PATH = RUN_DIR / "cliairplay_cmd.fifo"

LIBRESPOT_API = "http://127.0.0.1:3678"
LIBRESPOT_WS = "ws://127.0.0.1:3678/events"

WEB_HOST = os.environ.get("WEB_HOST", "0.0.0.0")
WEB_PORT = int(os.environ.get("WEB_PORT", "8095"))
WEB_ENABLE_PORT_80 = os.environ.get("WEB_ENABLE_PORT_80", "0") in ("1", "true", "yes")
HOST_ROUTER_IP = os.environ.get("HOST_ROUTER_IP", "10.11.30.1")
NETWORK_CONFIG_PATH = DATA_DIR / "network.json"
PROFILE_CACHE_PATH = DATA_DIR / "profile_cache.json"
HOME_CACHE_PATH = DATA_DIR / "home_feed_cache.json"
SHARED_QUEUE_PATH = DATA_DIR / "shared_queue.json"
WIFI_SHARE_PATH = DATA_DIR / "wifi_share.json"
VOLUME_STATE_PATH = DATA_DIR / "volume_state.json"

DEFAULT_JBL_IP = os.environ.get("JBL_IP", "10.11.30.239")
DEFAULT_JBL_ETH_IP = os.environ.get("JBL_ETH_IP", "10.11.30.240")
DEFAULT_JBL_PORT = int(os.environ.get("JBL_PORT", "7000"))
DEFAULT_JBL_MDNS_HOST = "audiocast_cb6d.local."
DEFAULT_JBL_ETH_MAC = os.environ.get("JBL_ETH_MAC", "e8:09:59:0d:f2:6d").strip().lower()
DEFAULT_JBL_WIFI_MAC = os.environ.get("JBL_WIFI_MAC", "0c:91:60:9a:cb:6d").strip().lower()
JBL_AIRPLAY_TXT = (
    "acl=0 deviceid=E8:09:59:0D:F2:6D features=0xC05F8A00,0x801C340 "
    "fex=AIpfwEDDAQgQIQ rsf=0x4 fv=p20.26-24-31-50-00 flags=0x4 "
    "model=JBL_Authentics_200 manufacturer=Harman serialNumber=GG1450-FP0007069 "
    "protovers=1.1 srcvers=366.0 pi=717a4884-6e78-461d-bd49-24711f9a87ba "
    "gid=717a4884-6e78-461d-bd49-24711f9a87ba gcgl=0 "
    "pk=c39f5ac78c747e459a6c271005c5604862ed9b59ba1a31682f734a69e482ecf6"
)

SURGE_HTTP_PROXY = "http://127.0.0.1:6152"
SPOTIFY_PATHFINDER_URL = "https://api-partner.spotify.com/pathfinder/v2/query"
DEFAULT_HOME_QUERY_HASH = "e8cedfc1aa7cc8bad7a83a3f39456164fbca7eb92dd626640a5910991ec898c0"
HOME_CACHE_TTL_SECONDS = 600.0        # 10 min on-demand cache (zero background polling)
HOME_MIN_REFRESH_INTERVAL = 20.0      # Min 20s cooldown between manual upstream refreshes
TOKEN_CACHE_TTL_SECONDS = 3000.0      # Cache Login5 bearer token for 50 min (valid 60 min)
IDLE_DISCONNECT_SECONDS = 1800.0      # Keep JBL AirPlay 2 PTP session warm for 30 min paused
MAX_PREBUFFER_BYTES = 44100 * 4 * 2   # Max 2s s16le stereo prebuffer during cold connect
MAX_STDIN_BACKLOG_BYTES = 512 * 1024  # 512 KB backpressure guard on cliairplay pipe
LOG_DIR = DATA_DIR / "logs"


def setup_logging() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    # Trim launchd stdout log on startup if it ever grew past 5 MB
    svc_log = LOG_DIR / "service.log"
    with contextlib.suppress(Exception):
        if svc_log.exists() and svc_log.stat().st_size > 5 * 1024 * 1024:
            tail_bytes = svc_log.read_bytes()[-512 * 1024 :]
            svc_log.write_bytes(tail_bytes)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    rot_handler = RotatingFileHandler(
        LOG_DIR / "app.log", maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
    )
    rot_handler.setFormatter(fmt)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(fmt)

    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.handlers.clear()
    root.addHandler(rot_handler)
    root.addHandler(stream_handler)
    return logging.getLogger("jbl-bridge")


log = setup_logging()


def _is_valid_ipv4(ip: str) -> bool:
    parts = ip.strip().split(".")
    if len(parts) != 4:
        return False
    for p in parts:
        if not p.isdigit() or not (0 <= int(p) <= 255):
            return False
    return True


def get_lan_ip_and_iface(target_ip: str = DEFAULT_JBL_IP) -> tuple[str, str]:
    """Detect primary LAN IPv4 and interface name across Linux Docker (eth0) and macOS (en0)."""
    if sys.platform.startswith("linux"):
        with contextlib.suppress(Exception):
            out = subprocess.check_output(
                ["ip", "-4", "-o", "route", "get", target_ip], text=True, timeout=1.5
            ).strip()
            tokens = out.split()
            dev = tokens[tokens.index("dev") + 1] if "dev" in tokens else "eth0"
            src = tokens[tokens.index("src") + 1] if "src" in tokens else ""
            if src and not src.startswith("127."):
                return src, dev
        with contextlib.suppress(Exception):
            out = subprocess.check_output(
                ["ip", "-4", "-o", "addr", "show", "scope", "global"], text=True, timeout=1.5
            ).strip()
            for line in out.splitlines():
                parts = line.split()
                if len(parts) >= 4 and parts[1] not in ("lo",):
                    ip = parts[3].split("/")[0]
                    if not ip.startswith(("127.", "198.18.")):
                        return ip, parts[1]
    else:
        for iface in ("en0", "en1"):
            with contextlib.suppress(Exception):
                out = subprocess.check_output(
                    ["/usr/sbin/ipconfig", "getifaddr", iface], text=True, timeout=1.5
                ).strip()
                if out and not out.startswith(("198.18.", "127.")):
                    return out, iface

    with contextlib.suppress(Exception):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((target_ip, 80))
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith(("198.18.", "127.")):
            return ip, ("eth0" if sys.platform.startswith("linux") else "en0")
    return "10.11.30.50", ("eth0" if sys.platform.startswith("linux") else "en0")


def get_lan_ip(target_ip: str = DEFAULT_JBL_IP) -> str:
    return get_lan_ip_and_iface(target_ip)[0]


def is_tcp_reachable(host: str, port: int, timeout: float = 0.4, bind_ip: str | None = None) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        if bind_ip:
            s.bind((bind_ip, 0))
        return s.connect_ex((host, port)) == 0
    except Exception:
        return False
    finally:
        s.close()


def _mdns_query_ipv4(hostname: str, bind_ip: str, timeout: float = 1.2) -> str | None:
    """Zero-dependency UDP mDNS A-record resolver (works inside slim Linux containers & macOS)."""
    labels = [lbl for lbl in hostname.strip(".").split(".") if lbl]
    qname = b"".join(bytes([len(l)]) + l.encode("ascii") for l in labels) + b"\x00"
    pkt = struct.pack("!HHHHHH", 0x1234, 0x0000, 1, 0, 0, 0) + qname + struct.pack("!HH", 1, 1)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.settimeout(timeout)
    try:
        with contextlib.suppress(Exception):
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(bind_ip))
        sock.sendto(pkt, ("224.0.0.251", 5353))
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            data, addr = sock.recvfrom(1500)
            if addr and addr[0] and addr[0] != bind_ip and addr[0].startswith(("10.", "192.168.", "172.")):
                if qname[:-1].lower() in data.lower():
                    return addr[0]
    except Exception:
        return None
    finally:
        sock.close()
    return None


def _lookup_neighbor_mac(ip: str) -> str:
    """Read peer L2 MAC from Linux /proc/net/arp (zero subprocess, <0.1ms) after TCP connect."""
    if not ip:
        return ""
    if sys.platform.startswith("linux"):
        with contextlib.suppress(Exception):
            for line in Path("/proc/net/arp").read_text(encoding="utf-8", errors="ignore").splitlines()[1:]:
                parts = line.split()
                if len(parts) >= 4 and parts[0] == ip and parts[3] != "00:00:00:00:00:00":
                    return parts[3].strip().lower()
    return ""


def detect_jbl_link_type(ip: str, eth_ip: str = DEFAULT_JBL_ETH_IP, wifi_ip: str = DEFAULT_JBL_IP) -> str:
    """Identify whether JBL Authentics 200 is currently reached over Ethernet or Wi-Fi."""
    if not ip:
        return ""
    mac = _lookup_neighbor_mac(ip)
    if mac:
        if DEFAULT_JBL_ETH_MAC and mac == DEFAULT_JBL_ETH_MAC:
            return "ethernet"
        if DEFAULT_JBL_WIFI_MAC and mac == DEFAULT_JBL_WIFI_MAC:
            return "wifi"
    if eth_ip and ip == eth_ip:
        return "ethernet"
    if wifi_ip and ip == wifi_ip:
        return "wifi"
    return "lan"


def get_jbl_candidate_ips(cfg: dict[str, Any] | None = None) -> list[str]:
    """Return deduplicated JBL IPv4 candidates in priority order (Ethernet first, then Wi-Fi)."""
    c = cfg or {}
    raw_items: list[str] = []
    for key, fallback in (("jbl_eth_ip", DEFAULT_JBL_ETH_IP), ("jbl_ip", DEFAULT_JBL_IP)):
        val = str(c.get(key, fallback) or "").strip()
        if val:
            raw_items.extend(x.strip() for x in re.split(r"[,;\s]+", val) if x.strip())
    out: list[str] = []
    for ip in raw_items:
        if _is_valid_ipv4(ip) and ip not in out:
            out.append(ip)
    if not out:
        out.append(DEFAULT_JBL_IP)
    return out


async def _probe_single_jbl_ip(ip: str, lan_ip: str, timeout: float = 0.6) -> tuple[str, bool, int | None]:
    t0 = time.monotonic()
    ok = await asyncio.to_thread(is_tcp_reachable, ip, DEFAULT_JBL_PORT, timeout, lan_ip)
    if ok:
        return ip, True, max(1, int((time.monotonic() - t0) * 1000))
    return ip, False, None


async def resolve_jbl_ip_status(
    configured_ips: str | list[str],
    lan_ip: str,
    *,
    active_ip: str | None = None,
    eth_ip: str = DEFAULT_JBL_ETH_IP,
    wifi_ip: str = DEFAULT_JBL_IP,
    prefer_priority: bool = False,
) -> tuple[str, bool, int | None, str]:
    """
    Fast multi-NIC JBL speaker resolver (Ethernet + Wi-Fi + mDNS fallback):
      1. Steady state: probe the last known active IP first (~1-5ms, zero timeout on inactive NIC).
      2. Failover / boot / manual refresh: probe all candidate fixed IPs in parallel, preferring
         Ethernet over Wi-Fi if both respond simultaneously, cancelling slower offline probes early.
      3. Final fallback: mDNS lookup (`audiocast_cb6d.local.`) for dynamic DHCP addresses.
    Returns (ip, reachable, latency_ms, link_type).
    """
    if isinstance(configured_ips, str):
        candidates = [configured_ips] if _is_valid_ipv4(configured_ips) else [DEFAULT_JBL_IP]
    else:
        candidates = [ip for ip in configured_ips if _is_valid_ipv4(ip)] or [DEFAULT_JBL_IP]

    valid_active = active_ip if (active_ip and _is_valid_ipv4(active_ip)) else None

    # 1. Fast path: stay on currently active IP without wasting time probing offline NICs
    if valid_active and not prefer_priority:
        ip, ok, ms = await _probe_single_jbl_ip(valid_active, lan_ip, timeout=0.55)
        if ok:
            link = await asyncio.to_thread(detect_jbl_link_type, ip, eth_ip, wifi_ip)
            return ip, True, ms, link

    # 2. Parallel probe across candidate fixed IPs (Ethernet priority first)
    probe_list: list[str] = []
    for ip in candidates:
        if (prefer_priority or ip != valid_active) and ip not in probe_list:
            probe_list.append(ip)
    if prefer_priority and valid_active and valid_active not in probe_list:
        probe_list.append(valid_active)

    if probe_list:
        tasks = [
            asyncio.create_task(_probe_single_jbl_ip(ip, lan_ip, timeout=0.6))
            for ip in probe_list
        ]
        idx_map = {t: idx for idx, t in enumerate(tasks)}
        pending: set[asyncio.Task[tuple[str, bool, int | None]]] = set(tasks)
        best: tuple[int, str, int | None] | None = None
        grace_deadline: float | None = None
        try:
            while pending:
                wait_timeout: float | None = None
                if grace_deadline is not None:
                    wait_timeout = max(0.0, grace_deadline - time.monotonic())
                    if wait_timeout <= 0.0:
                        break
                done, pending = await asyncio.wait(
                    pending,
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    break
                for t in done:
                    idx = idx_map[t]
                    ip, ok, ms = t.result()
                    if ok and (best is None or idx < best[0]):
                        best = (idx, ip, ms)
                        if idx == 0:
                            # Highest-priority NIC (Ethernet) is reachable; cancel remaining offline probes immediately
                            grace_deadline = 0.0
                            break
                        # Lower-priority NIC responded; give higher-priority NICs a tiny 120ms grace window
                        higher_pending = any(idx_map[p] < idx for p in pending)
                        grace_deadline = (time.monotonic() + 0.12) if higher_pending else 0.0
                if grace_deadline == 0.0:
                    break
        finally:
            for p in pending:
                p.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

        if best is not None:
            _, win_ip, win_ms = best
            link = await asyncio.to_thread(detect_jbl_link_type, win_ip, eth_ip, wifi_ip)
            return win_ip, True, win_ms, link

    # 3. mDNS fallback (e.g. before DHCP renewal migrates a dynamic address to its static lease)
    found = await asyncio.to_thread(_mdns_query_ipv4, DEFAULT_JBL_MDNS_HOST, lan_ip, 1.2)
    if found and _is_valid_ipv4(found):
        _, ok, ms = await _probe_single_jbl_ip(found, lan_ip, timeout=0.6)
        if ok:
            link = await asyncio.to_thread(detect_jbl_link_type, found, eth_ip, wifi_ip)
            if found != valid_active:
                log.info("Resolved JBL speaker via mDNS at %s (%s, %sms)", found, link or "lan", ms)
            return found, True, ms, link

    fallback_ip = valid_active or candidates[0]
    return fallback_ip, False, None, ""


async def resolve_jbl_ip(configured_ip: str | list[str], lan_ip: str) -> str:
    ip, _, _, _ = await resolve_jbl_ip_status(configured_ip, lan_ip)
    return ip


class NetworkManager:
    """
    Manages container-level network routing (default gateway + DNS in isolated macvlan mode)
    and application-level HTTP / HTTPS / SOCKS5 proxy settings with automatic direct fallback.
    Includes a multi-layer host-namespace guard so the soft router's host routing is NEVER touched.
    """

    def __init__(self) -> None:
        self.config: dict[str, Any] = self._default_config()
        self.gateway_degraded: bool = False
        self.proxy_degraded: bool = False
        self.active_gateway: str = ""
        self.effective_proxy_url: str | None = None
        self.port_80_bound: bool = False
        self._cached_lan_ip: str = "10.11.30.50"
        self._cached_iface: str = "eth0" if sys.platform.startswith("linux") else "en0"
        self._cached_can_gw: bool | None = None
        self.load()
        self.refresh_interface_cache_sync()

    def refresh_interface_cache_sync(self) -> tuple[str, str]:
        ip, iface = get_lan_ip_and_iface(self.config.get("jbl_ip", DEFAULT_JBL_IP))
        self._cached_lan_ip = ip
        self._cached_iface = iface
        if not self.active_gateway:
            self.active_gateway = self._read_current_gateway()
        return ip, iface

    @staticmethod
    def _default_config() -> dict[str, Any]:
        default_mode = os.environ.get("DEFAULT_PROXY_MODE", "http").strip().lower()
        if default_mode not in ("none", "http", "https", "socks5"):
            default_mode = "none"
        return {
            "proxy_mode": default_mode,
            "proxy_host": os.environ.get("DEFAULT_PROXY_HOST", "10.11.30.131").strip(),
            "proxy_port": int(os.environ.get("DEFAULT_PROXY_PORT", "6152")),
            "proxy_user": "",
            "proxy_pass": "",
            "default_gateway": os.environ.get("DEFAULT_GATEWAY", "10.11.30.1").strip(),
            "fallback_gateway": os.environ.get("FALLBACK_GATEWAY", HOST_ROUTER_IP).strip(),
            "dns_servers": ["223.5.5.5", "119.29.29.29"],
            "auto_fallback": True,
            "jbl_ip": DEFAULT_JBL_IP,
            "jbl_eth_ip": DEFAULT_JBL_ETH_IP,
        }

    def can_manage_gateway(self) -> bool:
        """
        4-layer physical safety fence: ONLY allow `ip route replace default` inside an isolated
        Linux Docker macvlan container namespace, NEVER on macOS or in Docker `--network host`.
        """
        if self._cached_can_gw is not None:
            return self._cached_can_gw
        if not sys.platform.startswith("linux"):
            self._cached_can_gw = False
            return False
        if not Path("/.dockerenv").exists():
            self._cached_can_gw = False
            return False
        if os.environ.get("CONTAINER_NET_MODE", "").strip().lower() != "macvlan":
            self._cached_can_gw = False
            return False
        if Path("/sys/class/net/br-lan").exists():
            self._cached_can_gw = False
            return False
        with contextlib.suppress(Exception):
            out = subprocess.check_output(["ip", "-4", "-o", "addr", "show"], text=True, timeout=1.5)
            if f" {HOST_ROUTER_IP}/" in out:
                self._cached_can_gw = False
                return False
        self._cached_can_gw = True
        return True

    def load(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        if NETWORK_CONFIG_PATH.exists():
            with contextlib.suppress(Exception):
                loaded = json.loads(NETWORK_CONFIG_PATH.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    self.config.update(self._sanitize(loaded))
                    return
        self.save()

    def _sanitize(self, raw: dict[str, Any]) -> dict[str, Any]:
        base = dict(self.config)
        mode = str(raw.get("proxy_mode", base["proxy_mode"]) or "none").strip().lower()
        if mode not in ("none", "http", "https", "socks5"):
            raise ValueError("代理类型必须是 none / http / https / socks5")
        phost = str(raw.get("proxy_host", base["proxy_host"]) or "").strip()
        pport = int(raw.get("proxy_port") or base["proxy_port"] or 6152)
        if not (1 <= pport <= 65535):
            raise ValueError("代理端口范围必须在 1–65535")

        dgw = str(raw.get("default_gateway", base["default_gateway"]) or "").strip()
        fgw = str(raw.get("fallback_gateway", base["fallback_gateway"]) or HOST_ROUTER_IP).strip()
        if dgw and not _is_valid_ipv4(dgw):
            raise ValueError(f"无效的默认网关 IPv4 地址: {dgw}")
        if fgw and not _is_valid_ipv4(fgw):
            raise ValueError(f"无效的备用网关 IPv4 地址: {fgw}")

        jbl_ip = str(raw.get("jbl_ip", base["jbl_ip"]) or DEFAULT_JBL_IP).strip()
        if not _is_valid_ipv4(jbl_ip):
            raise ValueError(f"无效的音响 Wi-Fi IPv4 地址: {jbl_ip}")

        jbl_eth_ip = str(raw.get("jbl_eth_ip", base.get("jbl_eth_ip", DEFAULT_JBL_ETH_IP)) or "").strip()
        if jbl_eth_ip and not _is_valid_ipv4(jbl_eth_ip):
            raise ValueError(f"无效的音响有线 IPv4 地址: {jbl_eth_ip}")

        raw_dns = raw.get("dns_servers", base["dns_servers"])
        if isinstance(raw_dns, str):
            dns_list = [x.strip() for x in re.split(r"[,;\s]+", raw_dns) if x.strip()]
        elif isinstance(raw_dns, list):
            dns_list = [str(x).strip() for x in raw_dns if str(x).strip()]
        else:
            dns_list = ["223.5.5.5", "119.29.29.29"]
        for d in dns_list:
            if not _is_valid_ipv4(d):
                raise ValueError(f"无效的 DNS IPv4 地址: {d}")
        if not dns_list:
            dns_list = ["223.5.5.5", "119.29.29.29"]

        return {
            "proxy_mode": mode,
            "proxy_host": phost,
            "proxy_port": pport,
            "proxy_user": str(raw.get("proxy_user", base.get("proxy_user", "")) or "").strip(),
            "proxy_pass": str(raw.get("proxy_pass", base.get("proxy_pass", "")) or "").strip(),
            "default_gateway": dgw or HOST_ROUTER_IP,
            "fallback_gateway": fgw or HOST_ROUTER_IP,
            "dns_servers": dns_list[:4],
            "auto_fallback": bool(raw.get("auto_fallback", base.get("auto_fallback", True))),
            "jbl_ip": jbl_ip,
            "jbl_eth_ip": jbl_eth_ip,
        }

    def save(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        raw_bytes = json.dumps(self.config, ensure_ascii=False, indent=2).encode("utf-8")
        tmp = DATA_DIR / "network.json.tmp"
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, raw_bytes)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, NETWORK_CONFIG_PATH)

    def update(self, new_fields: dict[str, Any]) -> None:
        self.config = self._sanitize(new_fields)
        self.save()

    @staticmethod
    def build_proxy_url(cfg: dict[str, Any], *, mask_secret: bool = False) -> str | None:
        mode = cfg.get("proxy_mode", "none")
        host = cfg.get("proxy_host", "")
        port = cfg.get("proxy_port", 0)
        if mode == "none" or not host or not port:
            return None
        user = cfg.get("proxy_user", "")
        pw = cfg.get("proxy_pass", "")
        auth = ""
        if user:
            if mask_secret and pw:
                auth = f"{urllib.parse.quote(user)}:******@"
            elif pw:
                auth = f"{urllib.parse.quote(user)}:{urllib.parse.quote(pw)}@"
            else:
                auth = f"{urllib.parse.quote(user)}@"
        return f"{mode}://{auth}{host}:{port}"

    @staticmethod
    def _read_current_gateway() -> str:
        if sys.platform.startswith("linux"):
            with contextlib.suppress(Exception):
                out = subprocess.check_output(["ip", "-4", "route", "show", "default"], text=True, timeout=1.5)
                toks = out.split()
                if "via" in toks:
                    return toks[toks.index("via") + 1]
        return ""

    @staticmethod
    def _probe_gateway_alive(gw_ip: str) -> bool:
        if not gw_ip:
            return False
        # Fast TCP check for common Surge gateway/proxy ports first (<2ms on LAN)
        for port in (6152, 6153, 53, 80):
            if is_tcp_reachable(gw_ip, port, timeout=0.35):
                return True
        if sys.platform.startswith("linux"):
            with contextlib.suppress(Exception):
                r = subprocess.run(
                    ["ping", "-c", "1", "-W", "1", gw_ip],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=1.5,
                )
                return r.returncode == 0
        return False

    def apply_routing_and_proxy_sync(self) -> tuple[bool, str | None]:
        """
        Synchronously reconcile container default gateway, /etc/resolv.conf, and effective proxy.
        Returns (proxy_changed, effective_proxy_url).
        """
        self.refresh_interface_cache_sync()
        cfg = self.config
        if self.can_manage_gateway():
            target_gw = cfg["default_gateway"]
            fb_gw = cfg["fallback_gateway"] or HOST_ROUTER_IP
            desired_gw = target_gw
            degraded = False
            if target_gw != fb_gw and cfg.get("auto_fallback", True):
                if not self._probe_gateway_alive(target_gw):
                    desired_gw = fb_gw
                    degraded = True
            cur_gw = self._read_current_gateway()
            if desired_gw and cur_gw != desired_gw:
                with contextlib.suppress(Exception):
                    subprocess.run(
                        ["ip", "route", "replace", "default", "via", desired_gw],
                        check=True,
                        timeout=2.0,
                    )
                    log.info("Container default gateway updated: %s -> %s (degraded=%s)", cur_gw, desired_gw, degraded)
            self.active_gateway = self._read_current_gateway() or desired_gw
            self.gateway_degraded = degraded

            # Ensure /etc/resolv.conf inside macvlan container has working DNS + public fallback
            dns_list = list(cfg.get("dns_servers") or [])
            if degraded:
                dns_list = [d for d in dns_list if d != target_gw]
            for pub_dns in ("223.5.5.5", "119.29.29.29"):
                if pub_dns not in dns_list:
                    dns_list.append(pub_dns)
            resolv_txt = "".join(f"nameserver {d}\n" for d in dns_list[:3]) + "options timeout:1 attempts:2\n"
            with contextlib.suppress(Exception):
                resolv_path = Path("/etc/resolv.conf")
                if not resolv_path.exists() or resolv_path.read_text(errors="ignore") != resolv_txt:
                    resolv_path.write_text(resolv_txt, encoding="utf-8")
        else:
            self.active_gateway = self._read_current_gateway()
            self.gateway_degraded = False

        # Resolve effective application proxy
        raw_proxy = self.build_proxy_url(cfg)
        prev_eff = self.effective_proxy_url
        if not raw_proxy:
            self.effective_proxy_url = None
            self.proxy_degraded = False
        else:
            phost = cfg["proxy_host"]
            pport = int(cfg["proxy_port"])
            reachable = is_tcp_reachable(phost, pport, timeout=0.45)
            if reachable:
                self.effective_proxy_url = raw_proxy
                self.proxy_degraded = False
            elif cfg.get("auto_fallback", True):
                self.effective_proxy_url = None
                self.proxy_degraded = True
            else:
                self.effective_proxy_url = raw_proxy
                self.proxy_degraded = True

        if self.can_manage_gateway():
            self._sync_transparent_redsocks(self.effective_proxy_url)

        return (self.effective_proxy_url != prev_eff), self.effective_proxy_url

    def _sync_transparent_redsocks(self, eff_proxy: str | None) -> None:
        """
        Inside the isolated macvlan container netns ONLY (never on host), configure redsocks +
        container-local iptables OUTPUT NAT so closed-source binaries (like Spotify Soloist)
        route 100% of outbound internet TCP connections through the configured HTTP/SOCKS5 proxy.
        """
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        rs_conf = RUN_DIR / "redsocks.conf"
        if not eff_proxy:
            with contextlib.suppress(Exception):
                while subprocess.run(
                    ["iptables", "-t", "nat", "-C", "OUTPUT", "-p", "tcp", "-j", "REDSOCKS"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1.5,
                ).returncode == 0:
                    subprocess.run(
                        ["iptables", "-t", "nat", "-D", "OUTPUT", "-p", "tcp", "-j", "REDSOCKS"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1.5,
                    )
                subprocess.run(["iptables", "-t", "nat", "-F", "REDSOCKS"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1.5)
                subprocess.run(["pkill", "-x", "redsocks"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1.5)
                if rs_conf.exists():
                    rs_conf.unlink()
            return

        cfg = self.config
        phost = cfg["proxy_host"]
        pport = int(cfg["proxy_port"])
        pmode = cfg["proxy_mode"]
        rs_type = "socks5" if pmode == "socks5" else "http-connect"
        with contextlib.suppress(Exception):
            phost_ip = phost if _is_valid_ipv4(phost) else socket.gethostbyname(phost)
        if not _is_valid_ipv4(phost_ip):
            return

        auth_lines = ""
        if cfg.get("proxy_user"):
            u = cfg["proxy_user"].replace('"', '\\"')
            p = cfg.get("proxy_pass", "").replace('"', '\\"')
            auth_lines = f'  login = "{u}";\n  password = "{p}";\n'

        conf_txt = (
            "base {\n  log_debug = off;\n  log_info = off;\n  daemon = on;\n  redirector = iptables;\n}\n"
            f"redsocks {{\n  local_ip = 127.0.0.1;\n  local_port = 12345;\n"
            f"  ip = {phost_ip};\n  port = {pport};\n  type = {rs_type};\n{auth_lines}}}\n"
        )
        need_reload = (not rs_conf.exists()) or (rs_conf.read_text(errors="ignore") != conf_txt)
        rs_alive = subprocess.run(
            ["pgrep", "-x", "redsocks"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        ).returncode == 0
        if need_reload or not rs_alive:
            rs_conf.write_text(conf_txt, encoding="utf-8")
            subprocess.run(["pkill", "-x", "redsocks"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(["redsocks", "-c", str(rs_conf)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        # Reconcile container-private OUTPUT NAT rules only when changed or missing (zero periodic table flush)
        with contextlib.suppress(Exception):
            jump_present = subprocess.run(
                ["iptables", "-t", "nat", "-C", "OUTPUT", "-p", "tcp", "-j", "REDSOCKS"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            ).returncode == 0
            if need_reload or not rs_alive or not jump_present:
                subprocess.run(["iptables", "-t", "nat", "-N", "REDSOCKS"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                subprocess.run(["iptables", "-t", "nat", "-F", "REDSOCKS"], check=True)
                for cidr in (
                    f"{phost_ip}/32", "0.0.0.0/8", "10.0.0.0/8", "127.0.0.0/8",
                    "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16", "224.0.0.0/4", "240.0.0.0/4",
                ):
                    subprocess.run(["iptables", "-t", "nat", "-A", "REDSOCKS", "-d", cidr, "-j", "RETURN"], check=True)
                subprocess.run(
                    ["iptables", "-t", "nat", "-A", "REDSOCKS", "-p", "tcp", "-j", "REDIRECT", "--to-ports", "12345"],
                    check=True,
                )
                if not jump_present:
                    subprocess.run(["iptables", "-t", "nat", "-A", "OUTPUT", "-p", "tcp", "-j", "REDSOCKS"], check=True)

    def status_dict(self) -> dict[str, Any]:
        safe_cfg = dict(self.config)
        if safe_cfg.get("proxy_pass"):
            safe_cfg["proxy_pass"] = "******"
        return {
            "config": safe_cfg,
            "runtime": {
                "container_ip": self._cached_lan_ip,
                "iface": self._cached_iface,
                "can_manage_gateway": self.can_manage_gateway(),
                "active_gateway": self.active_gateway,
                "gateway_degraded": self.gateway_degraded,
                "configured_proxy": self.build_proxy_url(self.config, mask_secret=True) or "直连（未启用代理）",
                "effective_proxy": (
                    self.build_proxy_url(self.config, mask_secret=True)
                    if self.effective_proxy_url
                    else ("已自动回退直连（代理离线）" if self.proxy_degraded else "直连")
                ),
                "proxy_degraded": self.proxy_degraded,
            },
        }


class AirPlayBridge:
    """
    Persistent low-latency AirPlay 2 PTP + Buffered audio bridge to JBL Authentics 200.
    Preserves strict 4-byte PCM frame alignment across flushes and track transitions.
    """

    def __init__(self, orchestrator: "Orchestrator") -> None:
        self.orch = orchestrator
        self.proc: asyncio.subprocess.Process | None = None
        self.pcm_fd: int | None = None
        self.cmd_fd: int | None = None

        self.state: str = "DISCONNECTED"  # DISCONNECTED | CONNECTING | READY | FLUSHING | STREAMING | STANDBY
        self.volume: int = self._load_saved_volume()
        self.want_playing: bool = False
        self.is_buffering: bool = False
        self.current_meta: dict[str, Any] = {}

        self._fifo_rem = bytearray()
        self._prebuffer = bytearray()
        self._bytes_fed_since_flush: int = 0
        self._generation: int = 0
        self._trim_silence_until: float = 0.0
        self._burst_budget: int = 0
        self._pump_task: asyncio.Task[None] | None = None

        self.connected_ev = asyncio.Event()
        self.clock_ready_ev = asyncio.Event()
        self.audio_ready_ev = asyncio.Event()
        self.flushed_ev = asyncio.Event()

        self._op_lock = asyncio.Lock()
        self._probe_lock = asyncio.Lock()
        self._start_task: asyncio.Task[None] | None = None
        self._idle_task: asyncio.Task[None] | None = None
        self._reader_tasks: list[asyncio.Task[None]] = []
        self.jbl_ip: str = ""
        self.speaker_online: bool | None = None
        self.speaker_ms: int | None = None
        self.speaker_link: str = ""
        self.last_error: str | None = None
        self._next_connect_retry_mono: float = 0.0

    def setup_fifos(self) -> None:
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        for p in (PCM_FIFO_PATH, CMD_FIFO_PATH):
            if p.exists() and not p.is_fifo():
                p.unlink()
            if not p.exists():
                os.mkfifo(p, 0o600)

        self.pcm_fd = os.open(str(PCM_FIFO_PATH), os.O_RDWR | os.O_NONBLOCK)
        self._pump_task = asyncio.create_task(self._paced_pcm_pump())
        log.info("PCM FIFO ready with 1.0x real-time 44.1kHz pacer at %s", PCM_FIFO_PATH)

    def close_fifos(self) -> None:
        if self._pump_task and not self._pump_task.done():
            self._pump_task.cancel()
        self._pump_task = None
        if self.pcm_fd is not None:
            with contextlib.suppress(OSError):
                os.close(self.pcm_fd)
            self.pcm_fd = None
        if self.cmd_fd is not None:
            with contextlib.suppress(OSError):
                os.close(self.cmd_fd)
            self.cmd_fd = None

    def _drain_pcm_fifo_aligned(self) -> None:
        """Drain OS FIFO while keeping 0..3 residual bytes so s16le stereo framing never shifts."""
        if self.pcm_fd is None:
            return
        while True:
            try:
                chunk = os.read(self.pcm_fd, 65536)
                if not chunk:
                    break
                self._fifo_rem.extend(chunk)
            except BlockingIOError:
                break
            except OSError as e:
                if e.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                    break
                break
        rem = len(self._fifo_rem) % 4
        if rem == 0:
            self._fifo_rem.clear()
        else:
            del self._fifo_rem[:-rem]

    async def _paced_pcm_pump(self) -> None:
        """
        Real-time 1.0x monotonic PCM pacer (3,528 bytes = 882 stereo s16le frames = exact 20.000ms at 44.1kHz).
        Required for PulseAudio module-pipe-sink: reading unpaced causes PA to render silence faster than Soloist;
        not reading during Soloist `buffering` leaves Soloist corked.
        """
        TICK_SEC = 0.020
        TICK_BYTES = 3528  # 44100 Hz * 4 bytes/frame * 0.020s = exact integer 3528
        next_tick = time.monotonic()

        while self.pcm_fd is not None:
            now = time.monotonic()
            if now < next_tick:
                await asyncio.sleep(next_tick - now)
            next_tick += TICK_SEC
            if time.monotonic() - next_tick > 0.12:
                next_tick = time.monotonic()

            if not self.want_playing and not self.is_buffering:
                next_tick = time.monotonic() + 0.04
                continue

            want_read = TICK_BYTES + self._burst_budget
            try:
                chunk = os.read(self.pcm_fd, want_read)
            except (BlockingIOError, OSError):
                continue
            if not chunk:
                continue

            self._fifo_rem.extend(chunk)
            aligned = (len(self._fifo_rem) // 4) * 4
            if aligned == 0:
                continue
            frames = bytes(self._fifo_rem[:aligned])
            del self._fifo_rem[:aligned]

            if self._burst_budget > 0 and aligned > TICK_BYTES:
                self._burst_budget = max(0, self._burst_budget - (aligned - TICK_BYTES))

            if self.is_buffering:
                # Drain corked PulseAudio frames while Soloist buffers without pushing silence to AirPlay
                continue

            if not self.want_playing:
                continue

            # Trim leading pure-zero padding frames right after track start/skip
            if time.monotonic() < self._trim_silence_until:
                first_nz = -1
                mv = memoryview(frames)
                for off in range(0, len(frames), 4):
                    if mv[off : off + 4] != b"\x00\x00\x00\x00":
                        first_nz = off
                        break
                if first_nz == -1:
                    continue
                frames = frames[first_nz:]
                self._trim_silence_until = 0.0

            self._feed_aligned_pcm(frames)

    def _feed_aligned_pcm(self, frames: bytes) -> None:
        if not frames:
            return
        if self.state == "STREAMING" and self.proc and self.proc.stdin and not self.proc.stdin.is_closing():
            if self._write_pcm_safe(frames):
                self._bytes_fed_since_flush += len(frames)
            return

        if self.state == "READY" and self.proc and self.proc.stdin and not self.proc.stdin.is_closing():
            if self._prebuffer:
                if self._write_pcm_safe(bytes(self._prebuffer)):
                    self._bytes_fed_since_flush += len(self._prebuffer)
                self._prebuffer.clear()
            if self._write_pcm_safe(frames):
                self._bytes_fed_since_flush += len(frames)
            if self._bytes_fed_since_flush >= 3528:
                self._schedule_anchor_start()
            return

        # CONNECTING / FLUSHING / DISCONNECTED: hold in bounded frame-aligned prebuffer
        self._prebuffer.extend(frames)
        if len(self._prebuffer) > MAX_PREBUFFER_BYTES:
            drop = ((len(self._prebuffer) - MAX_PREBUFFER_BYTES) // 4) * 4
            if drop > 0:
                del self._prebuffer[:drop]

        if self.state == "DISCONNECTED" and time.monotonic() >= self._next_connect_retry_mono:
            self._schedule_anchor_start()

    def _write_pcm_safe(self, data: bytes) -> bool:
        if not self.proc or not self.proc.stdin or self.proc.stdin.is_closing():
            return False
        transport = getattr(self.proc.stdin, "transport", None)
        if transport is not None:
            with contextlib.suppress(Exception):
                if transport.get_write_buffer_size() > MAX_STDIN_BACKLOG_BYTES:
                    log.warning("cliairplay stdin backlog > %d bytes; dropping frame chunk to protect memory", MAX_STDIN_BACKLOG_BYTES)
                    return False
        try:
            self.proc.stdin.write(data)
            return True
        except Exception as e:
            log.warning("cliairplay stdin write error: %s", e)
            return False

    def _send_cmd(self, payload: str) -> None:
        if self.cmd_fd is None or self.proc is None or self.proc.returncode is not None:
            return
        try:
            os.write(self.cmd_fd, payload.encode("utf-8"))
        except OSError as e:
            log.warning("Failed writing to cliairplay cmdpipe: %s", e)

    def _cancel_idle_timer(self) -> None:
        if self._idle_task and not self._idle_task.done():
            self._idle_task.cancel()
        self._idle_task = None

    def _arm_idle_timer(self) -> None:
        self._cancel_idle_timer()

        async def _wait_idle() -> None:
            await asyncio.sleep(IDLE_DISCONNECT_SECONDS)
            if not self.want_playing and self.proc and self.proc.returncode is None:
                log.info("Speaker idle for %.0fs; releasing AirPlay session", IDLE_DISCONNECT_SECONDS)
                await self.disconnect()

        self._idle_task = asyncio.create_task(_wait_idle())

    def _schedule_anchor_start(self, *, force: bool = False) -> None:
        if force:
            self._next_connect_retry_mono = 0.0
        elif time.monotonic() < self._next_connect_retry_mono:
            return
        if self._start_task and not self._start_task.done():
            return
        gen = self._generation
        self._start_task = asyncio.create_task(self._ensure_started(gen))

    async def probe_speaker_health(
        self,
        *,
        broadcast: bool = True,
        auto_resume_if_wanted: bool = True,
        force: bool = False,
    ) -> bool:
        """Probe JBL AirPlay TCP reachability (+ mDNS fallback) so offline errors self-heal automatically after Wi-Fi recovery."""
        async with self._probe_lock:
            if (
                not force
                and self.state in ("STREAMING", "STANDBY", "READY", "FLUSHING")
                and self.proc is not None
                and self.proc.returncode is None
            ):
                changed = (self.speaker_online is not True) or (self.last_error is not None)
                self.speaker_online = True
                self.last_error = None
                if changed and broadcast:
                    await self.orch.broadcast_bridge_state()
                return True

            if self.state == "CONNECTING" and not force:
                return bool(self.speaker_online)

            cfg = self.orch.net.config
            candidates = get_jbl_candidate_ips(cfg)
            wifi_ip = str(cfg.get("jbl_ip", DEFAULT_JBL_IP) or DEFAULT_JBL_IP)
            eth_ip = str(cfg.get("jbl_eth_ip", DEFAULT_JBL_ETH_IP) or "")
            lan_ip, _ = get_lan_ip_and_iface(self.jbl_ip or candidates[0])
            prev_ip = self.jbl_ip
            prev_link = self.speaker_link
            prev_online = self.speaker_online
            prev_err = self.last_error

            resolved_ip, reachable, ms, link = await resolve_jbl_ip_status(
                candidates,
                lan_ip,
                active_ip=self.jbl_ip or None,
                eth_ip=eth_ip,
                wifi_ip=wifi_ip,
                prefer_priority=force,
            )
            self.jbl_ip = resolved_ip

            if reachable:
                self.speaker_online = True
                self.speaker_ms = ms
                self.speaker_link = link
                self.last_error = None
                self._next_connect_retry_mono = 0.0
                changed = (
                    (prev_online is not True)
                    or (prev_err is not None)
                    or (prev_ip != resolved_ip)
                    or (prev_link != link)
                )
                if changed:
                    log.info(
                        "JBL Authentics 200 online via %s (%s:%d, %sms)",
                        link or "lan",
                        resolved_ip,
                        DEFAULT_JBL_PORT,
                        ms if ms is not None else "?",
                    )
                should_resume = auto_resume_if_wanted and (
                    self.want_playing
                    or (self.orch.soloist.is_active and self.orch.soloist.playback_status == "playing")
                )
                if should_resume and self.state == "DISCONNECTED":
                    self.want_playing = True
                    self._schedule_anchor_start(force=True)
                if changed and broadcast:
                    await self.orch.broadcast_bridge_state()
                return True

            self.speaker_online = False
            self.speaker_ms = None
            offline_msg = f"音响离线 ({resolved_ip})，等待网络恢复自动重连"
            if not self.last_error or "超时" in self.last_error or "离线" in self.last_error or "失败" in self.last_error:
                self.last_error = offline_msg
            if broadcast and (prev_online is not False or prev_err != self.last_error or prev_ip != resolved_ip):
                await self.orch.broadcast_bridge_state()
            return False

    async def _spawn_cliairplay(self) -> bool:
        await self._cleanup_proc()
        if self.cmd_fd is not None:
            with contextlib.suppress(OSError):
                os.close(self.cmd_fd)
            self.cmd_fd = None
        if CMD_FIFO_PATH.exists():
            CMD_FIFO_PATH.unlink()
        os.mkfifo(CMD_FIFO_PATH, 0o600)
        self.cmd_fd = os.open(str(CMD_FIFO_PATH), os.O_RDWR | os.O_NONBLOCK)

        cfg = self.orch.net.config
        candidates = get_jbl_candidate_ips(cfg)
        wifi_ip = str(cfg.get("jbl_ip", DEFAULT_JBL_IP) or DEFAULT_JBL_IP)
        eth_ip = str(cfg.get("jbl_eth_ip", DEFAULT_JBL_ETH_IP) or "")
        lan_ip, _ = get_lan_ip_and_iface(self.jbl_ip or candidates[0])
        self.jbl_ip, reachable, ms, link = await resolve_jbl_ip_status(
            candidates,
            lan_ip,
            active_ip=self.jbl_ip or None,
            eth_ip=eth_ip,
            wifi_ip=wifi_ip,
        )
        if not reachable:
            self.speaker_online = False
            self.speaker_ms = None
            self.state = "DISCONNECTED"
            self.last_error = f"音响离线 ({self.jbl_ip})，等待网络恢复自动重连"
            self._next_connect_retry_mono = time.monotonic() + 4.0
            log.warning("%s", self.last_error)
            await self.orch.broadcast_bridge_state()
            return False

        self.speaker_online = True
        self.speaker_ms = ms
        self.speaker_link = link
        self.connected_ev.clear()
        self.clock_ready_ev.clear()
        self.audio_ready_ev.clear()
        self.flushed_ev.clear()
        self.state = "CONNECTING"
        self.last_error = None

        args = [
            str(CLIAIRPLAY_BIN),
            "--protocol", "airplay2",
            "--ap2-native",
            "--ptp",
            "--buffered",
            "--latency", "500",
            "--port", str(DEFAULT_JBL_PORT),
            "--if", lan_ip,
            "--volume", str(max(0, min(100, self.volume))),
            "--client-name", "Spotify Shared",
            "--txt", JBL_AIRPLAY_TXT,
            "--cmdpipe", str(CMD_FIFO_PATH),
            self.jbl_ip,
        ]
        log.info("Connecting AirPlay 2 (PTP + Buffered) to JBL at %s:%d via %s", self.jbl_ip, DEFAULT_JBL_PORT, lan_ip)
        self.proc = await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self._reader_tasks = [
            asyncio.create_task(self._read_stream(self.proc.stdout, "OUT")),
            asyncio.create_task(self._read_stream(self.proc.stderr, "ERR")),
            asyncio.create_task(self._watch_exit(self.proc)),
        ]

        conn_wait = asyncio.create_task(self.connected_ev.wait())
        exit_wait = asyncio.create_task(self.proc.wait())
        try:
            done, pending = await asyncio.wait(
                {conn_wait, exit_wait},
                timeout=5.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
            if not self.connected_ev.is_set():
                if exit_wait in done:
                    self.last_error = f"连接音响 AirPlay 失败 ({self.jbl_ip})，将自动重连"
                else:
                    self.last_error = f"连接音响 AirPlay 超时 ({self.jbl_ip})，将自动重连"
                self._next_connect_retry_mono = time.monotonic() + 3.5
                log.error(self.last_error)
                await self._cleanup_proc()
                await self.orch.broadcast_bridge_state()
                return False
        except Exception:
            conn_wait.cancel()
            exit_wait.cancel()
            await self._cleanup_proc()
            return False

        # Wait for PTP clock servo readiness (~1.2-1.6s on cold connect)
        with contextlib.suppress(TimeoutError, asyncio.TimeoutError):
            await asyncio.wait_for(self.clock_ready_ev.wait(), timeout=2.2)

        self.speaker_online = True
        self.last_error = None
        self._next_connect_retry_mono = 0.0
        self.state = "READY"
        await self.orch.broadcast_bridge_state()
        return True

    async def _read_stream(self, stream: asyncio.StreamReader | None, tag: str) -> None:
        if stream is None:
            return
        while True:
            raw = await stream.readline()
            if not raw:
                break
            line = raw.decode(errors="ignore").strip()
            if not line:
                continue
            if "[STATUS]" in line or "[ERROR]" in line or "[EVENT]" in line:
                log.info("[cliairplay %s] %s", tag, line)
            if "[STATUS] connected" in line:
                self.connected_ev.set()
            elif "[STATUS] clock_ready" in line and "state=ready" in line:
                self.clock_ready_ev.set()
            elif "[STATUS] audio " in line:
                self.audio_ready_ev.set()
            elif "[STATUS] flushed" in line:
                self.flushed_ev.set()
            elif "[STATUS] receiver_closed" in line:
                log.info("JBL Authentics 200 took over AirPlay session externally")
                was_playing = self.want_playing
                self.want_playing = False
                if was_playing:
                    asyncio.create_task(self.orch.pause_librespot_quietly())
                asyncio.create_task(self.disconnect())
            elif "[ERROR]" in line:
                self.last_error = line

    async def _watch_exit(self, proc: asyncio.subprocess.Process) -> None:
        rc = await proc.wait()
        if self.proc is proc:
            was_connecting = self.state == "CONNECTING"
            log.info("cliairplay exited with code %s", rc)
            self.state = "DISCONNECTED"
            self.proc = None
            await self.orch.broadcast_bridge_state()
            if not was_connecting and rc != 0:
                asyncio.create_task(self.probe_speaker_health(broadcast=True, auto_resume_if_wanted=True))

    async def _cleanup_proc(self) -> None:
        proc = self.proc
        self.proc = None
        self.state = "DISCONNECTED"
        if proc is not None and proc.returncode is None:
            self._send_cmd("ACTION=STOP\n")
            try:
                await asyncio.wait_for(proc.wait(), timeout=1.2)
            except TimeoutError:
                proc.terminate()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(proc.wait(), timeout=1.0)
                if proc.returncode is None:
                    proc.kill()
        for t in self._reader_tasks:
            t.cancel()
        self._reader_tasks.clear()

    def _push_metadata_cmd(self) -> str:
        m = self.current_meta
        if not m:
            return ""
        clean = lambda s: str(s or "").replace("\n", " ").replace("\r", " ").strip()
        title = clean(m.get("name"))
        artists = m.get("artist_names") or []
        artist = clean(", ".join(artists) if isinstance(artists, list) else artists)
        album = clean(m.get("album_name"))
        dur_s = int((m.get("duration") or 0) // 1000)
        pos_s = int((m.get("position") or 0) // 1000)
        lines = []
        if title:
            lines.append(f"TITLE={title}")
        if artist:
            lines.append(f"ARTIST={artist}")
        if album:
            lines.append(f"ALBUM={album}")
        if dur_s > 0:
            lines.append(f"DURATION={dur_s}")
            lines.append(f"PROGRESS={pos_s}")
        if lines:
            lines.append("ACTION=SENDMETA")
            return "\n".join(lines) + "\n"
        return ""

    async def _ensure_started(self, gen: int) -> None:
        async with self._op_lock:
            if gen != self._generation or not self.want_playing:
                return
            if self.proc is None or self.proc.returncode is not None:
                ok = await self._spawn_cliairplay()
                if not ok or gen != self._generation or not self.want_playing:
                    return

            if self.state in ("STANDBY", "READY") and self.proc and self.proc.stdin:
                self.audio_ready_ev.clear()
                if self._prebuffer:
                    buf_bytes = bytes(self._prebuffer)
                    self._prebuffer.clear()
                    if self._write_pcm_safe(buf_bytes):
                        self._bytes_fed_since_flush += len(buf_bytes)
                    else:
                        ok = await self._spawn_cliairplay()
                        if not ok or gen != self._generation or not self.want_playing:
                            return
                        if self._write_pcm_safe(buf_bytes):
                            self._bytes_fed_since_flush += len(buf_bytes)

                # Wait briefly until first 20ms audio frame block (3528 bytes) reaches cliairplay
                t0 = time.monotonic()
                while self._bytes_fed_since_flush < 3528 and (time.monotonic() - t0) < 0.8:
                    if gen != self._generation or not self.want_playing:
                        return
                    await asyncio.sleep(0.015)

                with contextlib.suppress(TimeoutError, asyncio.TimeoutError):
                    await asyncio.wait_for(self.audio_ready_ev.wait(), timeout=0.08)

                if gen != self._generation or not self.want_playing:
                    return

                self.state = "STREAMING"
                meta_cmd = self._push_metadata_cmd()
                self._send_cmd(f"{meta_cmd}VOLUME={self.volume}\nSTART_UNIX_MS=0\nACTION=START\n")
                await self.orch.broadcast_bridge_state()

    def on_buffering(self) -> None:
        self._cancel_idle_timer()
        self.is_buffering = True
        self.want_playing = True
        self._trim_silence_until = time.monotonic() + 2.5
        if self.state == "DISCONNECTED" and time.monotonic() >= self._next_connect_retry_mono:
            self._schedule_anchor_start()

    async def on_track_transition_or_seek(self, *, buffering: bool = False) -> None:
        """Warm hardware FLUSHBUFFERED on track skip, new play command, or seek."""
        self._cancel_idle_timer()
        self._generation += 1
        gen = self._generation
        self.want_playing = True
        self.is_buffering = buffering
        self._trim_silence_until = time.monotonic() + 2.5
        self._burst_budget = 3528 * 3
        self._bytes_fed_since_flush = 0
        self._drain_pcm_fifo_aligned()
        self._prebuffer.clear()

        async with self._op_lock:
            if gen != self._generation:
                return
            if self.proc is None or self.proc.returncode is not None:
                # Cold connect path
                self._schedule_anchor_start(force=True)
                return

            # Warm flush path: hold incoming new PCM in _prebuffer until cliairplay confirms [STATUS] flushed
            self.state = "FLUSHING"
            self.flushed_ev.clear()
            self.audio_ready_ev.clear()
            self._send_cmd("ACTION=FLUSH\n")
            with contextlib.suppress(TimeoutError, asyncio.TimeoutError):
                await asyncio.wait_for(self.flushed_ev.wait(), timeout=0.18)

            if gen != self._generation:
                return

            self.state = "READY"
            if self.orch.soloist.playback_status == "playing":
                self.is_buffering = False
            if self._prebuffer and self.proc and self.proc.stdin and not self.proc.stdin.is_closing():
                if self._write_pcm_safe(bytes(self._prebuffer)):
                    self._bytes_fed_since_flush += len(self._prebuffer)
                self._prebuffer.clear()

        self._schedule_anchor_start()

    async def on_playing(self) -> None:
        self._cancel_idle_timer()
        self.is_buffering = False
        self.want_playing = True
        self._trim_silence_until = max(self._trim_silence_until, time.monotonic() + 0.35)
        if self.state != "STREAMING":
            self._schedule_anchor_start(force=True)

    async def on_paused_or_stopped(self) -> None:
        self._generation += 1
        self.want_playing = False
        self.is_buffering = False
        self._bytes_fed_since_flush = 0
        self._drain_pcm_fifo_aligned()
        self._prebuffer.clear()

        async with self._op_lock:
            if self.proc and self.proc.returncode is None and self.state in ("STREAMING", "READY", "FLUSHING"):
                self.state = "STANDBY"
                standby_ms = int(IDLE_DISCONNECT_SECONDS * 1000)
                self._send_cmd(f"ACTION=FLUSH\nSTANDBY_TIMEOUT_MS={standby_ms}\nACTION=STANDBY\n")
                self._arm_idle_timer()
                await self.orch.broadcast_bridge_state()

    @staticmethod
    def _load_saved_volume() -> int:
        with contextlib.suppress(Exception):
            if VOLUME_STATE_PATH.exists():
                v = int(json.loads(VOLUME_STATE_PATH.read_text(encoding='utf-8')).get('volume', 0))
                return max(0, min(100, v))
        return 0

    async def set_volume(self, vol_0_100: int) -> None:
        self.volume = max(0, min(100, int(vol_0_100)))
        with contextlib.suppress(Exception):
            VOLUME_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
            VOLUME_STATE_PATH.write_text(json.dumps({'volume': self.volume}), encoding='utf-8')
        if self.proc and self.proc.returncode is None:
            self._send_cmd(f"VOLUME={self.volume}\n")
        await self.orch.broadcast_bridge_state()

    def update_metadata(self, meta: dict[str, Any]) -> None:
        self.current_meta = meta
        if self.state == "STREAMING" and self.proc and self.proc.returncode is None:
            cmd = self._push_metadata_cmd()
            if cmd:
                self._send_cmd(cmd)

    async def disconnect(self) -> None:
        self._cancel_idle_timer()
        self._generation += 1
        self.want_playing = False
        async with self._op_lock:
            await self._cleanup_proc()
        await self.orch.broadcast_bridge_state()


def _is_opaque_spotify_uid(val: str | None) -> bool:
    if not val:
        return False
    return bool(re.fullmatch(r"(21|31)[a-z0-9]{18,}", val.strip(), flags=re.IGNORECASE))


def _strip_html(raw: str | None) -> str:
    if not raw:
        return ""
    cleaned = re.sub(r"<[^>]+>", "", raw)
    return html.unescape(cleaned).strip()


def _pick_best_image(sources: list[dict[str, Any]] | None, target: int = 320) -> str:
    if not sources:
        return ""
    valid = [s for s in sources if isinstance(s, dict) and s.get("url")]
    if not valid:
        return ""

    def _score(s: dict[str, Any]) -> tuple[int, int]:
        w = s.get("width") or s.get("height") or 0
        if not isinstance(w, int) or w <= 0:
            return (1, 0)
        if 200 <= w <= 640:
            return (0, abs(w - target))
        return (2, abs(w - target))

    valid.sort(key=_score)
    return str(valid[0]["url"])


def _discover_local_home_hash() -> str | None:
    """Optional passive fallback if Spotify rotates Pathfinder persistedQuery hash in a future update."""
    snap = Path(
        "/Applications/Spotify.app/Contents/Frameworks/"
        "Chromium Embedded Framework.framework/Resources/v8_context_snapshot.arm64.bin"
    )
    if not snap.exists():
        return None
    with contextlib.suppress(Exception):
        data = snap.read_bytes()
        pat = '"home","query","'.encode("utf-16le")
        idx = data.find(pat)
        if idx != -1:
            hex_raw = data[idx + len(pat) : idx + len(pat) + 128].decode("utf-16le", errors="ignore")
            if re.fullmatch(r"[0-9a-f]{64}", hex_raw):
                return hex_raw
    return None


HOME_CHIPS_ONLY: list[dict[str, str]] = [
    {"id": "music-chip", "label": "音乐"},
    {"id": "podcasts-chip", "label": "播客"},
]
NON_MUSIC_SHELF_KEYWORDS = ("单集", "播客", "有声书", "推荐节目", "你的节目", "热门节目")


def _normalize_home_facet(facet: str) -> str:
    return "podcasts-chip" if facet.strip() == "podcasts-chip" else "music-chip"


def _is_non_music_item(item: dict[str, Any]) -> bool:
    if item.get("type") in ("episode", "show", "audiobook", "chapter"):
        return True
    uri = str(item.get("uri") or "")
    return uri.startswith(("spotify:episode:", "spotify:show:", "spotify:audiobook:", "spotify:chapter:"))


def _normalize_home_item(item_obj: dict[str, Any]) -> dict[str, Any] | None:
    content = item_obj.get("content") or {}
    cdata = content.get("data") or {}
    if not isinstance(cdata, dict):
        return None
    dt = cdata.get("__typename") or ""
    if dt in ("", "NotFound", "RestrictedContent", "GenericError"):
        return None

    uri = str(item_obj.get("uri") or cdata.get("uri") or "").strip()
    if not uri:
        return None

    name = ""
    subtitle = ""
    image_url = ""
    color = ""
    kind = "playlist"
    is_round = False
    playable_direct = False

    if dt == "Playlist":
        kind = "playlist"
        name = str(cdata.get("name") or "").strip()
        img_items = ((cdata.get("images") or {}).get("items")) or []
        if img_items and isinstance(img_items[0], dict):
            image_url = _pick_best_image(img_items[0].get("sources"))
            color = str(
                (((img_items[0].get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or ""
            )
        if not image_url:
            for attr in cdata.get("attributes") or []:
                if isinstance(attr, dict) and attr.get("key") == "image_url" and attr.get("value"):
                    image_url = str(attr["value"])
                    break
        desc = _strip_html(cdata.get("description"))
        owner = str((((cdata.get("ownerV2") or {}).get("data")) or {}).get("name") or "").strip()
        if _is_opaque_spotify_uid(owner):
            owner = ""
        subtitle = desc or (f"歌单 · {owner}" if owner else "歌单")

    elif dt == "Album":
        kind = "album"
        name = str(cdata.get("name") or "").strip()
        cover = cdata.get("coverArt") or {}
        image_url = _pick_best_image(cover.get("sources"))
        color = str((((cover.get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or "")
        artists = [
            str(((a.get("profile") or {}).get("name")) or "").strip()
            for a in ((cdata.get("artists") or {}).get("items") or [])
            if isinstance(a, dict)
        ]
        artists = [a for a in artists if a]
        subtitle = "、".join(artists) if artists else "专辑"

    elif dt == "Artist":
        kind = "artist"
        is_round = True
        name = str(((cdata.get("profile") or {}).get("name")) or cdata.get("name") or "").strip()
        avatar = ((cdata.get("visuals") or {}).get("avatarImage")) or {}
        image_url = _pick_best_image(avatar.get("sources"))
        color = str((((avatar.get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or "")
        subtitle = "艺人"

    elif dt in ("Episode", "Chapter"):
        kind = "episode"
        playable_direct = True
        name = str(cdata.get("name") or "").strip()
        pod_data = ((cdata.get("podcastV2") or {}).get("data")) or {}
        cover = cdata.get("coverArt") or pod_data.get("coverArt") or {}
        image_url = _pick_best_image(cover.get("sources"))
        color = str((((cover.get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or "")
        pod_name = str(pod_data.get("name") or "").strip()
        subtitle = pod_name or _strip_html(cdata.get("description")) or "播客单集"

    elif dt in ("Podcast", "AudioShow"):
        kind = "show"
        playable_direct = True
        name = str(cdata.get("name") or "").strip()
        cover = cdata.get("coverArt") or {}
        image_url = _pick_best_image(cover.get("sources"))
        color = str((((cover.get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or "")
        pub = str(((cdata.get("publisher") or {}).get("name")) or "").strip()
        subtitle = pub or _strip_html(cdata.get("description")) or "播客"

    elif dt == "Track":
        kind = "track"
        playable_direct = True
        name = str(cdata.get("name") or "").strip()
        album = cdata.get("albumOfTrack") or {}
        cover = album.get("coverArt") or cdata.get("coverArt") or {}
        image_url = _pick_best_image(cover.get("sources"))
        color = str((((cover.get("extractedColors") or {}).get("colorDark")) or {}).get("hex") or "")
        artists = [
            str(((a.get("profile") or {}).get("name")) or "").strip()
            for a in ((cdata.get("artists") or {}).get("items") or [])
            if isinstance(a, dict)
        ]
        artists = [a for a in artists if a]
        subtitle = "、".join(artists) if artists else "单曲"

    else:
        return None

    if not name:
        return None

    return {
        "uri": uri,
        "name": name,
        "subtitle": subtitle,
        "image_url": image_url,
        "color": color,
        "type": kind,
        "is_round": is_round,
        "playable_direct": playable_direct,
    }


ALLOWED_SPOTIFY_IMG_EXACT = ("scdn.co", "spotifycdn.com")
ALLOWED_SPOTIFY_IMG_SUFFIXES = (".scdn.co", ".spotifycdn.com")
IMG_RAM_MAX_ITEMS = 280
IMG_RAM_MAX_BYTES = 14 * 1024 * 1024  # ~14 MB hot RAM cache (holds 100% of Home + Queue + NowPlaying covers)
IMG_DISK_MAX_FILES = 1200             # ~30-35 MB bounded disk cache on /mnt/sda4
_COVER_FIELD_KEYS = ("image_url", "album_cover_url", "avatar_url")


class CoverImageCache:
    """
    Two-tier (0.08ms RAM + local disk) LAN cover artwork cache & 16-way proactive background pre-warmer.
    Eliminates all 5 overseas Spotify CDN DNS/TLS handshakes and multi-second cover image waterfalls
    for every desktop & mobile browser (including guest phones on home Wi-Fi without proxy).
    """

    def __init__(
        self,
        cache_dir: Path,
        get_catalog_session_cb: Callable[[], Any],
        get_direct_session_cb: Callable[[], aiohttp.ClientSession | None],
    ) -> None:
        self.cache_dir = cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._get_catalog_session_cb = get_catalog_session_cb
        self._get_direct_session_cb = get_direct_session_cb

        self._ram_lock = threading.Lock()
        self._ram_lru: OrderedDict[str, tuple[str, bytes]] = OrderedDict()
        self._ram_bytes: int = 0

        self._rewrite_memo: OrderedDict[str, tuple[str, str]] = OrderedDict()
        self._id_to_url: OrderedDict[str, str] = OrderedDict()
        self._known_disk_ids: set[str] = {
            p.stem for p in self.cache_dir.glob("*.img") if len(p.stem) >= 20
        }

        self._inflight: dict[str, asyncio.Future[tuple[str, bytes] | None]] = {}
        self._hi_queue: deque[tuple[str, str]] = deque()
        self._lo_queue: deque[tuple[str, str]] = deque()
        self._queued_ids: set[str] = set()
        self._wakeup_ev: asyncio.Event | None = None
        self._workers: list[asyncio.Task[None]] = []
        self._stopping: bool = False
        self._pruning: bool = False

    @staticmethod
    def is_allowed_url(raw_url: str) -> bool:
        s = raw_url.strip()
        if not s.startswith(("https://", "http://")):
            return False
        try:
            sp = urllib.parse.urlsplit(s)
        except Exception:
            return False
        if sp.username or sp.password or sp.port not in (None, 80, 443):
            return False
        host = (sp.hostname or "").lower().rstrip(".")
        return bool(host) and (
            host in ALLOWED_SPOTIFY_IMG_EXACT or host.endswith(ALLOWED_SPOTIFY_IMG_SUFFIXES)
        )

    @staticmethod
    def compute_id(raw_url: str) -> str:
        return hashlib.sha1(raw_url.encode("utf-8")).hexdigest()[:28]

    def unwrap_url(self, maybe_local: str) -> str:
        s = (maybe_local or "").strip()
        if not s.startswith("/img/"):
            return s
        try:
            sp = urllib.parse.urlsplit(s)
            qs = urllib.parse.parse_qs(sp.query)
            cand = (qs.get("u") or [""])[0].strip()
            if cand and self.is_allowed_url(cand):
                return cand
            iid = sp.path.rsplit("/", 1)[-1].strip()
            if iid in self._id_to_url:
                return self._id_to_url[iid]
        except Exception:
            pass
        return s

    def rewrite_url(self, raw_url: str) -> tuple[str, str, str]:
        s = (raw_url or "").strip()
        if not s or s.startswith("data:"):
            return s, "", ""
        if s.startswith("/img/"):
            orig = self.unwrap_url(s)
            if orig and orig != s and self.is_allowed_url(orig):
                iid = self.compute_id(orig)
                return s, iid, orig
            return s, "", ""

        hit = self._rewrite_memo.get(s)
        if hit is not None:
            loc, iid = hit
            return loc, iid, s

        if not self.is_allowed_url(s):
            return s, "", ""

        iid = self.compute_id(s)
        loc = f"/img/{iid}?u={urllib.parse.quote(s, safe='')}"
        self._rewrite_memo[s] = (loc, iid)
        if len(self._rewrite_memo) > 4096:
            self._rewrite_memo.popitem(last=False)
        self._id_to_url[iid] = s
        if len(self._id_to_url) > 4096:
            self._id_to_url.popitem(last=False)
        return loc, iid, s

    def lookup_url(self, img_id: str) -> str:
        return self._id_to_url.get(img_id, "")

    def is_cached_fast(self, img_id: str) -> bool:
        return (img_id in self._ram_lru) or (img_id in self._known_disk_ids)

    def get_ram_sync(self, img_id: str) -> tuple[str, bytes] | None:
        with self._ram_lock:
            hit = self._ram_lru.get(img_id)
            if hit is not None:
                self._ram_lru.move_to_end(img_id)
            return hit

    def _put_ram_sync(self, img_id: str, ctype: str, body: bytes) -> None:
        sz = len(body)
        if sz > 1536 * 1024:
            return
        with self._ram_lock:
            old = self._ram_lru.pop(img_id, None)
            if old is not None:
                self._ram_bytes -= len(old[1])
            self._ram_lru[img_id] = (ctype, body)
            self._ram_bytes += sz
            while len(self._ram_lru) > IMG_RAM_MAX_ITEMS or self._ram_bytes > IMG_RAM_MAX_BYTES:
                _, evicted = self._ram_lru.popitem(last=False)
                self._ram_bytes = max(0, self._ram_bytes - len(evicted[1]))

    def read_disk_and_promote_sync(self, img_id: str) -> tuple[str, bytes] | None:
        p = self.cache_dir / f"{img_id}.img"
        if not p.exists():
            self._known_disk_ids.discard(img_id)
            return None
        try:
            raw = p.read_bytes()
            nl = raw.find(b"\n")
            if nl <= 0 or nl > 80:
                return None
            ctype = raw[:nl].decode("ascii", errors="ignore").strip() or "image/jpeg"
            body = raw[nl + 1 :]
            if len(body) < 64:
                return None
            self._put_ram_sync(img_id, ctype, body)
            return ctype, body
        except Exception:
            return None

    def _write_disk_sync(self, img_id: str, ctype: str, body: bytes) -> None:
        target = self.cache_dir / f"{img_id}.img"
        tmp = self.cache_dir / f"{img_id}.{threading.get_ident()}.tmp"
        payload = ctype.encode("ascii", errors="ignore") + b"\n" + body
        try:
            tmp.write_bytes(payload)
            os.replace(tmp, target)
            self._known_disk_ids.add(img_id)
        except Exception:
            with contextlib.suppress(OSError):
                if tmp.exists():
                    tmp.unlink()

    def _prune_disk_sync(self) -> None:
        try:
            files = list(self.cache_dir.glob("*.img"))
            if len(files) <= IMG_DISK_MAX_FILES:
                return
            decorated = []
            for p in files:
                with contextlib.suppress(OSError):
                    decorated.append((p.stat().st_mtime, p))
            decorated.sort(key=lambda x: x[0])
            keep_target = max(200, IMG_DISK_MAX_FILES - 180)
            to_delete = len(decorated) - keep_target
            for _, p in decorated[: max(0, to_delete)]:
                stem = p.stem
                with contextlib.suppress(OSError):
                    p.unlink()
                self._known_disk_ids.discard(stem)
        finally:
            self._pruning = False

    def warm_ram_from_disk_sync(self, raw_urls: list[str]) -> int:
        loaded = 0
        for u in raw_urls:
            if not u or not self.is_allowed_url(u):
                continue
            iid = self.compute_id(u)
            self._id_to_url[iid] = u
            if iid in self._ram_lru:
                continue
            if iid in self._known_disk_ids:
                if self.read_disk_and_promote_sync(iid) is not None:
                    loaded += 1
            if loaded >= IMG_RAM_MAX_ITEMS - 20:
                break
        return loaded

    def start(self) -> None:
        self._stopping = False
        if self._wakeup_ev is None:
            self._wakeup_ev = asyncio.Event()
        if not self._workers:
            self._workers = [
                asyncio.create_task(self._prewarm_worker(i)) for i in range(16)
            ]

    async def stop(self) -> None:
        self._stopping = True
        if self._wakeup_ev is not None:
            self._wakeup_ev.set()
        for t in self._workers:
            t.cancel()
        for t in self._workers:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        self._workers.clear()

    def enqueue_prewarm(
        self,
        hi_items: list[tuple[str, str]],
        lo_items: list[tuple[str, str]] | None = None,
    ) -> None:
        if self._stopping:
            return
        added = False
        for iid, raw_u in hi_items:
            if not iid or not raw_u or self.is_cached_fast(iid) or iid in self._queued_ids or iid in self._inflight:
                continue
            self._queued_ids.add(iid)
            self._hi_queue.append((iid, raw_u))
            added = True
        if lo_items:
            for iid, raw_u in lo_items:
                if not iid or not raw_u or self.is_cached_fast(iid) or iid in self._queued_ids or iid in self._inflight:
                    continue
                self._queued_ids.add(iid)
                if len(self._lo_queue) < 900:
                    self._lo_queue.append((iid, raw_u))
                    added = True
                else:
                    self._queued_ids.discard(iid)
        if added and self._wakeup_ev is not None:
            self._wakeup_ev.set()

    async def _prewarm_worker(self, _worker_idx: int) -> None:
        while not self._stopping:
            item: tuple[str, str] | None = None
            if self._hi_queue:
                item = self._hi_queue.popleft()
            elif self._lo_queue:
                item = self._lo_queue.popleft()
            if item is None:
                if self._wakeup_ev is not None:
                    self._wakeup_ev.clear()
                    if self._hi_queue or self._lo_queue:
                        continue
                    await self._wakeup_ev.wait()
                else:
                    await asyncio.sleep(0.5)
                continue

            iid, raw_u = item
            self._queued_ids.discard(iid)
            if self.is_cached_fast(iid):
                if iid not in self._ram_lru and len(self._ram_lru) < IMG_RAM_MAX_ITEMS - 24:
                    await asyncio.to_thread(self.read_disk_and_promote_sync, iid)
                continue
            with contextlib.suppress(Exception):
                await self.fetch_and_cache(iid, raw_u)

    async def fetch_and_cache(self, img_id: str, raw_url: str) -> tuple[str, bytes] | None:
        ram_hit = self.get_ram_sync(img_id)
        if ram_hit is not None:
            return ram_hit
        if img_id in self._known_disk_ids:
            disk_hit = await asyncio.to_thread(self.read_disk_and_promote_sync, img_id)
            if disk_hit is not None:
                return disk_hit

        target_url = (raw_url or self.lookup_url(img_id)).strip()
        if not target_url or not self.is_allowed_url(target_url) or self.compute_id(target_url) != img_id:
            return None

        existing = self._inflight.get(img_id)
        if existing is not None:
            return await asyncio.shield(existing)

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[tuple[str, bytes] | None] = loop.create_future()
        self._inflight[img_id] = fut
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Accept": "image/webp,image/jpeg,image/png,image/*;q=0.8",
        }
        result: tuple[str, bytes] | None = None
        try:
            # Attempts 1 & 2: Warm configured proxy connection pool (with retry on stale keep-alive reset)
            for attempt in range(2):
                if result is not None:
                    break
                try:
                    sess, hp = await self._get_catalog_session_cb()
                    async with sess.get(
                        target_url,
                        proxy=hp,
                        headers=headers,
                        timeout=aiohttp.ClientTimeout(total=9.0, connect=3.5),
                    ) as resp:
                        if resp.status == 200:
                            body = await resp.read()
                            if 64 <= len(body) <= 4 * 1024 * 1024:
                                ct = (resp.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
                                if not ct.startswith("image/"):
                                    ct = "image/jpeg"
                                result = (ct, body)
                        elif resp.status in (400, 403, 404):
                            break
                except Exception:
                    if attempt == 0:
                        await asyncio.sleep(0.08)

            # Attempt 3: Direct HTTP fallback if proxy path timed out or was unneeded
            if result is None:
                direct_sess = self._get_direct_session_cb()
                if direct_sess is not None:
                    with contextlib.suppress(Exception):
                        async with direct_sess.get(
                            target_url,
                            headers=headers,
                            timeout=aiohttp.ClientTimeout(total=6.0, connect=3.0),
                        ) as resp:
                            if resp.status == 200:
                                body = await resp.read()
                                if 64 <= len(body) <= 4 * 1024 * 1024:
                                    ct = (resp.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
                                    if not ct.startswith("image/"):
                                        ct = "image/jpeg"
                                    result = (ct, body)

            if result is not None:
                ct, body = result
                self._put_ram_sync(img_id, ct, body)
                await asyncio.to_thread(self._write_disk_sync, img_id, ct, body)
                if len(self._known_disk_ids) > IMG_DISK_MAX_FILES and not self._pruning:
                    self._pruning = True
                    loop.run_in_executor(None, self._prune_disk_sync)

            if not fut.done():
                fut.set_result(result)
            return result
        except Exception:
            if not fut.done():
                fut.set_result(None)
            return None
        finally:
            self._inflight.pop(img_id, None)

    def rewrite_payload(self, payload: Any, *, is_home: bool = False, prewarm: bool = True) -> Any:
        missing_hi: list[tuple[str, str]] = []
        missing_lo: list[tuple[str, str]] = []

        def _walk(node: Any, hi: bool) -> Any:
            if isinstance(node, dict):
                out: dict[str, Any] = {}
                for k, v in node.items():
                    if k in _COVER_FIELD_KEYS and isinstance(v, str) and v:
                        loc, iid, orig = self.rewrite_url(v)
                        out[k] = loc
                        if prewarm and iid and not self.is_cached_fast(iid):
                            (missing_hi if hi else missing_lo).append((iid, orig))
                    elif is_home and k == "shortcuts" and isinstance(v, list):
                        out[k] = [_walk(it, True) for it in v]
                    elif is_home and k == "sections" and isinstance(v, list):
                        out[k] = [_walk(sec, idx < 2) for idx, sec in enumerate(v)]
                    elif not is_home and k in ("next_tracks", "tracks", "items") and isinstance(v, list):
                        out[k] = [_walk(it, idx < 12) for idx, it in enumerate(v)]
                    elif isinstance(v, (dict, list)):
                        out[k] = _walk(v, hi)
                    else:
                        out[k] = v
                return out
            if isinstance(node, list):
                return [_walk(it, hi) for it in node]
            return node

        rewritten = _walk(payload, not is_home)
        if prewarm and (missing_hi or missing_lo):
            self.enqueue_prewarm(missing_hi, missing_lo)
        return rewritten

    async def await_home_above_fold_warm(self, home_obj: dict[str, Any], timeout: float = 5.0) -> None:
        """Ensure all above-the-fold Home covers are already in RAM before background SWR swap."""
        targets: list[tuple[str, str]] = []
        for it in (home_obj.get("shortcuts") or [])[:8]:
            if isinstance(it, dict) and it.get("image_url"):
                u = self.unwrap_url(str(it["image_url"]))
                if self.is_allowed_url(u):
                    iid = self.compute_id(u)
                    if not self.is_cached_fast(iid):
                        targets.append((iid, u))
        for sec in (home_obj.get("sections") or [])[:2]:
            if isinstance(sec, dict):
                for it in (sec.get("items") or [])[:8]:
                    if isinstance(it, dict) and it.get("image_url"):
                        u = self.unwrap_url(str(it["image_url"]))
                        if self.is_allowed_url(u):
                            iid = self.compute_id(u)
                            if not self.is_cached_fast(iid):
                                targets.append((iid, u))
        if not targets:
            return
        with contextlib.suppress(Exception):
            await asyncio.wait_for(
                asyncio.gather(*(self.fetch_and_cache(iid, u) for iid, u in targets), return_exceptions=True),
                timeout=timeout,
            )


class Orchestrator:
    """Supervises go-librespot, AirPlayBridge, Pathfinder recommendations, and WebSocket clients."""

    def __init__(self) -> None:
        self.net = NetworkManager()
        self.bridge = AirPlayBridge(self)
        self.catalog = SpotifyCatalogClient(
            state_file=LIBRESPOT_DIR / 'state.json',
            bak_file=LIBRESPOT_DIR / 'state.json.bak',
            cache_file=DATA_DIR / 'track_meta_cache.json',
            get_proxy_cb=lambda: self.net.effective_proxy_url,
            on_proxy_error_cb=self._on_catalog_proxy_error,
        )
        self.img_cache = CoverImageCache(
            cache_dir=IMG_CACHE_DIR,
            get_catalog_session_cb=self.catalog._get_session,
            get_direct_session_cb=lambda: self.http_session,
        )
        self.soloist = SoloistEngine(
            data_dir=DATA_DIR,
            run_dir=RUN_DIR,
            pcm_fifo_path=PCM_FIFO_PATH,
            get_proxy_cb=lambda: self.net.effective_proxy_url,
            on_state_change_cb=self.broadcast_bridge_state,
            bridge=self.bridge,
            on_auto_advance_cb=self._on_soloist_auto_advance,
            lookup_track_cb=self.catalog.get_cached_track_sync,
            remember_track_cb=self.catalog.remember_track_sync,
            on_track_history_cb=self._record_track_to_history,
        )
        self.tls = CloudflareAcmeTlsManager(
            data_dir=DATA_DIR,
            get_proxy_cb=lambda: self.net.effective_proxy_url,
        )
        self.https_bound: bool = False
        self._force_pairing_mode: bool = False
        self.librespot_proc: asyncio.subprocess.Process | None = None
        self.http_session: aiohttp.ClientSession | None = None
        self.ws_clients: set[web.WebSocketResponse] = set()
        self.shutting_down: bool = False
        self._fast_restart: bool = False
        self._active_librespot_proxy: str | None = None
        self._sup_tasks: list[asyncio.Task[None]] = []
        self._catalog_username: str = ""
        self._auth_code: dict[str, Any] | None = None
        self.display_name: str = ""
        self.avatar_url: str = ""
        self._profile_synced_at: float = 0.0
        self._profile_lock = asyncio.Lock()
        self._state_lock = asyncio.Lock()
        self._quality_lock = asyncio.Lock()
        self.custom_queue: list[dict[str, Any]] = []
        self.skipped_context_uris: list[str] = []
        self._queue_clear_seq: int = 0
        self._in_custom_detour: bool = False
        self._detour_enter_mono: float = -100.0
        self._detour_active_uri: str = ""
        self._detour_track_source: str = ""
        self._detour_repeat_ctx: bool = False
        self._detour_shuffle_ctx: bool = False
        self._saved_context_uri: str = ""
        self._saved_context_queue: list[dict[str, Any]] = []
        self._saved_context_queue_unshuffled: list[dict[str, Any]] = []
        self._context_replenish_task: asyncio.Task[None] | None = None
        self._history_stack: list[dict[str, Any]] = []
        self.wifi_share: dict[str, Any] = {
            "ssid": "",
            "password": "",
            "security": "WPA",
            "hidden": False,
            "hide_plain_pwd": False,
        }
        self._net_health: dict[str, Any] = self._initial_net_health()
        self._net_probe_lock = asyncio.Lock()
        self._home_query_hash: str = DEFAULT_HOME_QUERY_HASH
        self._home_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._home_refreshing_facets: set[str] = set()
        self._home_fetch_lock = asyncio.Lock()
        self._home_backoff_until: float = 0.0
        self._load_persistent_aux_state()
        self._token_lock = asyncio.Lock()
        self._cached_token: str = ""
        self._cached_token_exp: float = 0.0
        self._inflight_meta_uris: set[str] = set()
        self._failed_meta_ts: dict[str, float] = {}
        self._last_lru_flush_mono: float = 0.0
        self._last_prefetched_lyrics_uri: str = ""

    @staticmethod
    def _is_valid_state_obj(obj: Any) -> bool:
        if not isinstance(obj, dict):
            return False
        creds = obj.get("credentials")
        if not isinstance(creds, dict):
            return False
        return (
            bool(obj.get("device_id"))
            and bool(creds.get("username"))
            and len(str(creds.get("data") or "")) >= 64
        )

    def sync_credential_backup(self) -> None:
        """
        Ensure permanent Spotify Connect `stored_credentials` in state.json are backed up
        atomically (0600) and automatically restored if an abrupt power loss ever corrupts state.json.
        """
        LIBRESPOT_DIR.mkdir(parents=True, exist_ok=True)
        state_file = LIBRESPOT_DIR / "state.json"
        bak_file = LIBRESPOT_DIR / "state.json.bak"

        cur_obj = None
        if state_file.exists():
            with contextlib.suppress(Exception):
                cur_obj = json.loads(state_file.read_text(encoding="utf-8"))

        if self._is_valid_state_obj(cur_obj):
            raw_bytes = state_file.read_bytes()
            need_bak = True
            if bak_file.exists():
                with contextlib.suppress(Exception):
                    if bak_file.read_bytes() == raw_bytes:
                        need_bak = False
            if need_bak:
                tmp_bak = LIBRESPOT_DIR / "state.json.bak.tmp"
                fd = os.open(str(tmp_bak), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                try:
                    os.write(fd, raw_bytes)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(tmp_bak, bak_file)
                log.info("Backed up permanent Spotify device credentials to state.json.bak")
            return

        # state.json missing or lacks credentials — check if backup holds valid permanent credentials
        if bak_file.exists():
            with contextlib.suppress(Exception):
                bak_obj = json.loads(bak_file.read_text(encoding="utf-8"))
                if self._is_valid_state_obj(bak_obj):
                    raw_bak = bak_file.read_bytes()
                    tmp_st = LIBRESPOT_DIR / "state.json.tmp"
                    fd = os.open(str(tmp_st), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                    try:
                        os.write(fd, raw_bak)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    os.replace(tmp_st, state_file)
                    log.warning("Restored permanent Spotify credentials from state.json.bak!")

    def write_librespot_config(self) -> None:
        """Configure go-librespot purely as a silent catalog/search/Pathfinder metadata sidecar."""
        LIBRESPOT_DIR.mkdir(parents=True, exist_ok=True)
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cfg_path = LIBRESPOT_DIR / "config.yml"

        cfg = {
            "log_level": "info",
            "device_name": "JBL Catalog Sidecar",
            "device_type": "computer",
            "audio_backend": "pipe",
            "audio_output_pipe": "/dev/null",
            "audio_output_pipe_format": "s16le",
            "audio_output_pipe_wait_for_reader": False,
            "bitrate": 320,
            "flac_enabled": False,
            "external_volume": True,
            "volume_steps": 100,
            "initial_volume": 50,
            "prefer_firewall_friendly_ports": True,
            "zeroconf_enabled": False,
            "credentials": {
                "type": "device_auth",
            },
            "cache": {
                "enabled": True,
                "dir": str(CACHE_DIR),
                "size_limit": "256MB",
            },
            "metadata": {
                "enabled": True,
                "context_sweep": True,
                "max_tracks": 200,
            },
            "search": {
                "enabled": True,
            },
            "server": {
                "enabled": True,
                "address": "127.0.0.1",
                "port": 3678,
                "image_size": "large",
            },
        }
        cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False))

    @staticmethod
    def _cleanup_orphan_binaries() -> None:
        """Clean up any leftover child binaries from an unclean crash before binding ports/FIFOs."""
        for pat in (str(GO_LIBRESPOT_BIN), str(CLIAIRPLAY_BIN), "soloist-bin/soloist", "pulse/pulse.pa"):
            with contextlib.suppress(Exception):
                subprocess.run(
                    ["pkill", "-f", pat],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=2.0,
                )

    async def start(self) -> None:
        await asyncio.to_thread(self._cleanup_orphan_binaries)
        await asyncio.to_thread(self.net.apply_routing_and_proxy_sync)
        self.sync_credential_backup()
        self.bridge.setup_fifos()
        self.write_librespot_config()
        self.http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=14))
        self.img_cache.start()
        asyncio.create_task(self._prewarm_catalog_auth())
        await self.soloist.start()
        self._sup_tasks = [
            asyncio.create_task(self._supervise_librespot()),
            asyncio.create_task(self._poll_auth_and_status()),
            asyncio.create_task(self._watch_network_health()),
            asyncio.create_task(self._watch_speaker_health()),
        ]

    async def _prewarm_catalog_auth(self) -> None:
        with contextlib.suppress(Exception):
            asyncio.get_running_loop().run_in_executor(None, _prewarm_logo_assets_sync)
        with contextlib.suppress(Exception):
            known_urls = self._collect_known_cover_urls_sync()
            if known_urls:
                await asyncio.to_thread(self.img_cache.warm_ram_from_disk_sync, known_urls)
            self._prewarm_known_payload_covers()
        with contextlib.suppress(Exception):
            if self.catalog.read_stored_credentials() is not None:
                await self.catalog.get_tokens()
                await self._fetch_and_store_spotify_home("music-chip", force_refresh=False)
                self._prewarm_known_payload_covers()

    async def stop(self) -> None:
        self.shutting_down = True
        for t in self._sup_tasks:
            t.cancel()
        await self.img_cache.stop()
        await self.bridge.disconnect()
        await self.soloist.stop()
        await self._stop_librespot()
        await self.catalog.close()
        self.bridge.close_fifos()
        for ws in list(self.ws_clients):
            with contextlib.suppress(Exception):
                await ws.close()
        await self.tls.stop()
        if self.http_session:
            await self.http_session.close()

    async def _stop_librespot(self) -> None:
        p = self.librespot_proc
        self.librespot_proc = None
        if p and p.returncode is None:
            p.terminate()
            try:
                await asyncio.wait_for(p.wait(), timeout=2.5)
            except TimeoutError:
                p.kill()

    async def restart_librespot(self, *, force_pairing: bool = False) -> None:
        self._cached_token = ""
        self._cached_token_exp = 0.0
        self.catalog.invalidate_tokens()
        self.sync_credential_backup()
        if force_pairing:
            self._force_pairing_mode = True
            self.write_librespot_config()
        self._fast_restart = True
        await self._stop_librespot()

    async def restart_librespot_and_wait(self, timeout: float = 5.5, *, force_pairing: bool = False) -> bool:
        await self.restart_librespot(force_pairing=force_pairing)
        if not force_pairing and self.catalog.read_stored_credentials() is not None:
            await self.refresh_status()
            return True
        await asyncio.sleep(0.25)
        if not self.http_session:
            return False
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with contextlib.suppress(Exception):
                async with self.http_session.get(f"{LIBRESPOT_API}/status") as r:
                    if r.status == 200:
                        await self.refresh_status()
                        return True
            await asyncio.sleep(0.18)
        await self.refresh_status()
        return False

    def _mode_short_label(self, cfg: dict[str, Any] | None = None) -> str:
        c = cfg or self.net.config
        pm = str(c.get("proxy_mode") or "none").lower()
        if pm == "socks5":
            return "SOCKS5"
        if pm == "http":
            return "HTTP"
        if pm == "https":
            return "HTTPS"
        dgw = str(c.get("default_gateway") or HOST_ROUTER_IP)
        if dgw and dgw != HOST_ROUTER_IP:
            return "Surge网关" if dgw == "10.11.30.131" else "自定义网关"
        return "直连"

    def _initial_net_health(self) -> dict[str, Any]:
        lbl = self._mode_short_label()
        return {
            "state": "checking",
            "mode_label": lbl,
            "badge_text": f"{lbl} 检测中",
            "spotify_ok": None,
            "spotify_ms": None,
            "proxy_ok": None,
            "checked_at": 0,
            "detail": "正在检测当前代理与 Spotify 连通性...",
        }

    async def probe_and_update_net_health(self, *, broadcast: bool = True) -> dict[str, Any]:
        async with self._net_probe_lock:
            proxy_changed, eff = await asyncio.to_thread(self.net.apply_routing_and_proxy_sync)
            if proxy_changed and eff != self._active_librespot_proxy and not self.bridge.want_playing:
                log.info("Proxy health changed (%s -> %s) while idle; reloading go-librespot",
                         self._active_librespot_proxy, eff)
                asyncio.create_task(self.restart_librespot())

            cfg = self.net.config
            mode_lbl = self._mode_short_label(cfg)
            proxy_degraded = self.net.proxy_degraded
            gw_degraded = self.net.gateway_degraded

            spotify_ok = False
            spotify_ms: int | None = None
            detail = ""
            t0 = time.monotonic()
            try:
                if eff and ProxyConnector is not None and eff.startswith("socks"):
                    conn = ProxyConnector.from_url(eff, rdns=True)
                    async with aiohttp.ClientSession(
                        connector=conn, timeout=aiohttp.ClientTimeout(total=5.5)
                    ) as sess:
                        async with sess.get("https://apresolve.spotify.com/?type=accesspoint") as r:
                            spotify_ok = r.status == 200
                            detail = f"HTTP {r.status}"
                else:
                    hp = eff if (eff and eff.startswith(("http://", "https://"))) else None
                    if self.http_session is not None:
                        async with self.http_session.get(
                            "https://apresolve.spotify.com/?type=accesspoint",
                            proxy=hp,
                            timeout=aiohttp.ClientTimeout(total=5.5),
                        ) as r:
                            spotify_ok = r.status == 200
                            detail = f"HTTP {r.status}"
                spotify_ms = round((time.monotonic() - t0) * 1000)
            except Exception as exc:
                spotify_ms = round((time.monotonic() - t0) * 1000)
                detail = str(exc)

            if spotify_ok and not proxy_degraded and not gw_degraded:
                st = "ok"
                badge = f"{mode_lbl} 已连通"
            elif spotify_ok and (proxy_degraded or gw_degraded):
                st = "fallback"
                badge = f"{mode_lbl}离线 · 直连中"
            else:
                st = "down"
                badge = f"{mode_lbl} 未连通"

            prev_sig = (self._net_health.get("state"), self._net_health.get("badge_text"))
            self._net_health = {
                "state": st,
                "mode_label": mode_lbl,
                "badge_text": badge,
                "spotify_ok": spotify_ok,
                "spotify_ms": spotify_ms,
                "proxy_ok": (not proxy_degraded) if cfg.get("proxy_mode", "none") != "none" else None,
                "checked_at": int(time.time()),
                "detail": detail,
            }
            new_sig = (st, badge)
            if broadcast and (proxy_changed or prev_sig != new_sig or prev_sig[0] == "checking"):
                await self.broadcast_bridge_state()
            return self._net_health

    async def _watch_network_health(self) -> None:
        """Dynamic live health monitor for topbar connectivity pill + automatic offline failover."""
        await asyncio.sleep(0.05)
        while not self.shutting_down:
            with contextlib.suppress(Exception):
                await self.probe_and_update_net_health(broadcast=True)
            await asyncio.sleep(20.0)

    async def _watch_speaker_health(self) -> None:
        """Continuous JBL speaker reachability watcher: self-heals status & resumes AirPlay automatically after Wi-Fi recovery."""
        await asyncio.sleep(0.25)
        while not self.shutting_down:
            with contextlib.suppress(Exception):
                await self.bridge.probe_speaker_health(broadcast=True, auto_resume_if_wanted=True)
            # Fast 4s recovery polling while offline/errored; gentle 15s heartbeat while healthy
            if self.bridge.speaker_online is False or self.bridge.last_error is not None:
                await asyncio.sleep(4.0)
            else:
                await asyncio.sleep(15.0)

    async def _supervise_librespot(self) -> None:
        """
        Headless credential-only mode:
        When permanent `stored_credentials` already exist in `state.json`, NEVER run `go-librespot`
        so `JBL Catalog Sidecar` never registers in Spotify Connect (`0` extra Connect devices!).
        Only run `go-librespot` transiently if `state.json` is empty or explicit re-pairing is requested,
        and shut it down immediately (`SIGTERM` -> `connect/logout`) once credentials are saved.
        """
        while not self.shutting_down:
            self.sync_credential_backup()
            if not self._force_pairing_mode and self.catalog.read_stored_credentials() is not None:
                await asyncio.sleep(3.0)
                continue

            self.write_librespot_config()
            _, eff_proxy = await asyncio.to_thread(self.net.apply_routing_and_proxy_sync)
            self._active_librespot_proxy = eff_proxy
            env = os.environ.copy()
            for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
                env.pop(k, None)
            if eff_proxy:
                env["HTTP_PROXY"] = eff_proxy
                env["HTTPS_PROXY"] = eff_proxy
                env["ALL_PROXY"] = eff_proxy
                env["NO_PROXY"] = "127.0.0.1,localhost,10.0.0.0/8,192.168.0.0/16,172.16.0.0/12,*.local"
            log.info("Starting temporary go-librespot OAuth pairing helper...")

            self.librespot_proc = await asyncio.create_subprocess_exec(
                str(GO_LIBRESPOT_BIN),
                "--config_dir", str(LIBRESPOT_DIR),
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            proc = self.librespot_proc

            async def _log_ls() -> None:
                assert proc.stdout is not None
                while True:
                    ln = await proc.stdout.readline()
                    if not ln:
                        break
                    txt = ln.decode(errors="ignore").strip()
                    if txt:
                        log.info("[go-librespot-pairing] %s", txt)

            log_task = asyncio.create_task(_log_ls())
            rc = await proc.wait()
            log_task.cancel()
            if self.shutting_down:
                break
            await asyncio.sleep(0.5 if self._fast_restart else 1.5)
            self._fast_restart = False

    async def _poll_auth_and_status(self) -> None:
        while not self.shutting_down:
            await self.refresh_status()
            await asyncio.sleep(4.0)

    async def refresh_status(self) -> None:
        auth_code = None
        cat_user = ""
        creds = self.catalog.read_stored_credentials()
        if creds is not None and not self._force_pairing_mode:
            cat_user = creds[1]
            self.sync_credential_backup()
            if self.librespot_proc is not None and self.librespot_proc.returncode is None:
                log.info("Credentials verified; shutting down pairing helper so Connect stays clean")
                await self._stop_librespot()
        elif self.http_session is not None:
            try:
                async with self.http_session.get(f"{LIBRESPOT_API}/status") as r:
                    if r.status == 200:
                        st_obj = await r.json()
                        cat_user = str(st_obj.get("username") or "")
                        if cat_user:
                            self._force_pairing_mode = False
                            self.sync_credential_backup()
                            await self._stop_librespot()
            except Exception:
                pass

            if not cat_user:
                with contextlib.suppress(Exception):
                    async with self.http_session.get(f"{LIBRESPOT_API}/auth/code") as r:
                        if r.status == 200:
                            auth_code = await r.json()

        changed = (cat_user != self._catalog_username) or (auth_code != self._auth_code)
        self._catalog_username = cat_user
        self._auth_code = auth_code
        if cat_user and (not self.avatar_url or not self.display_name or (time.monotonic() - self._profile_synced_at) > 21600):
            asyncio.create_task(self.sync_user_profile())
        if changed:
            await self.broadcast(self.snapshot_payload())


    @staticmethod
    def _save_json_atomic(target: Path, data: Any, mode: int = 0o600) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        raw = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        tmp = target.with_suffix(target.suffix + ".tmp")
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        try:
            os.write(fd, raw)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, target)

    def _load_persistent_aux_state(self) -> None:
        if PROFILE_CACHE_PATH.exists():
            with contextlib.suppress(Exception):
                obj = json.loads(PROFILE_CACHE_PATH.read_text(encoding="utf-8"))
                if isinstance(obj, dict):
                    dn = str(obj.get("display_name") or "").strip()
                    if dn and not _is_opaque_spotify_uid(dn):
                        self.display_name = dn
                    av = str(obj.get("avatar_url") or "").strip()
                    if av.startswith(("https://", "http://")):
                        self.avatar_url = av

        if SHARED_QUEUE_PATH.exists():
            with contextlib.suppress(Exception):
                qobj = json.loads(SHARED_QUEUE_PATH.read_text(encoding="utf-8"))
                if isinstance(qobj, list):
                    valid_q: list[dict[str, Any]] = []
                    for it in qobj[:100]:
                        if isinstance(it, dict) and str(it.get("uri") or "").startswith(("spotify:track:", "spotify:episode:")):
                            valid_q.append({
                                "qid": str(it.get("qid") or uuid.uuid4().hex[:10]),
                                "uri": str(it["uri"]),
                                "provider": "queue",
                                "track": it.get("track") if isinstance(it.get("track"), dict) else {"uri": str(it["uri"]), "name": "未知曲目", "artist_names": []},
                            })
                    self.custom_queue = valid_q

        if WIFI_SHARE_PATH.exists():
            with contextlib.suppress(Exception):
                wobj = json.loads(WIFI_SHARE_PATH.read_text(encoding="utf-8"))
                if isinstance(wobj, dict):
                    sec = str(wobj.get("security") or "WPA").upper()
                    if sec not in ("WPA", "WEP", "NOPASS"):
                        sec = "WPA"
                    self.wifi_share = {
                        "ssid": str(wobj.get("ssid") or "").strip()[:64],
                        "password": str(wobj.get("password") or "")[:128],
                        "security": sec,
                        "hidden": bool(wobj.get("hidden", False)),
                        "hide_plain_pwd": bool(wobj.get("hide_plain_pwd", False)),
                    }

        if HOME_CACHE_PATH.exists():
            with contextlib.suppress(Exception):
                hobj = json.loads(HOME_CACHE_PATH.read_text(encoding="utf-8"))
                if isinstance(hobj, dict):
                    now_m = time.monotonic()
                    now_wall = int(time.time())
                    for fk, fv in hobj.items():
                        fk_str = str(fk)
                        if fk_str not in ("music-chip", "podcasts-chip"):
                            continue
                        if isinstance(fv, dict) and fv.get("authenticated") and fv.get("sections"):
                            fv["facet"] = fk_str
                            fv["chips"] = [dict(c) for c in HOME_CHIPS_ONLY]
                            if fk_str == "music-chip":
                                fv["shortcuts"] = [
                                    it for it in (fv.get("shortcuts") or [])
                                    if isinstance(it, dict) and not _is_non_music_item(it)
                                ]
                                clean_secs = []
                                for sec in fv.get("sections") or []:
                                    if not isinstance(sec, dict):
                                        continue
                                    stitle = str(sec.get("title") or "")
                                    if any(kw in stitle for kw in NON_MUSIC_SHELF_KEYWORDS):
                                        continue
                                    sitems = [
                                        it for it in (sec.get("items") or [])
                                        if isinstance(it, dict) and not _is_non_music_item(it)
                                    ]
                                    if sitems:
                                        sec_copy = dict(sec)
                                        sec_copy["items"] = sitems
                                        clean_secs.append(sec_copy)
                                fv["sections"] = clean_secs
                            if fv.get("sections"):
                                fetched_wall = int(fv.get("fetched_at") or 0)
                                wall_age = max(0, now_wall - fetched_wall) if fetched_wall > 0 else 3600
                                self._home_cache[fk_str] = (now_m - wall_age, fv)

    def _save_home_cache_sync(self) -> None:
        with contextlib.suppress(Exception):
            serializable = {
                k: v[1]
                for k, v in self._home_cache.items()
                if isinstance(v, tuple) and len(v) == 2 and isinstance(v[1], dict) and v[1].get("authenticated")
            }
            if serializable:
                self._save_json_atomic(HOME_CACHE_PATH, serializable, mode=0o600)

    def _save_shared_queue(self) -> None:
        with contextlib.suppress(Exception):
            self._save_json_atomic(SHARED_QUEUE_PATH, self.custom_queue[:100], mode=0o600)

    async def sync_user_profile(self, *, force: bool = False) -> None:
        if not self._catalog_username:
            return
        async with self._profile_lock:
            now = time.monotonic()
            if not force and self._profile_synced_at > 0 and (now - self._profile_synced_at) < 300:
                return
            token = await self.get_cached_access_token()
            if not token:
                return
            url = f"https://spclient.wg.spotify.com/user-profile-view/v3/profile/{urllib.parse.quote(self._catalog_username)}"
            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "App-Platform": "WebPlayer",
            }
            eff = self.net.effective_proxy_url
            try:
                status_code = 0
                raw_txt = ""
                if eff and ProxyConnector is not None and eff.startswith("socks"):
                    conn = ProxyConnector.from_url(eff, rdns=True)
                    async with aiohttp.ClientSession(
                        connector=conn, timeout=aiohttp.ClientTimeout(total=8)
                    ) as sess:
                        async with sess.get(url, headers=headers) as resp:
                            status_code = resp.status
                            raw_txt = await resp.text()
                elif self.http_session is not None:
                    hp = eff if (eff and eff.startswith(("http://", "https://"))) else None
                    async with self.http_session.get(
                        url, headers=headers, proxy=hp, timeout=aiohttp.ClientTimeout(total=8)
                    ) as resp:
                        status_code = resp.status
                        raw_txt = await resp.text()
                if status_code == 200 and raw_txt:
                    data = json.loads(raw_txt)
                    cand_name = str(data.get("name") or "").strip()
                    cand_img = str(data.get("image_url") or "").strip()
                    changed = False
                    if cand_name and not _is_opaque_spotify_uid(cand_name) and cand_name != self.display_name:
                        self.display_name = cand_name
                        changed = True
                    if cand_img.startswith(("https://", "http://")) and cand_img != self.avatar_url:
                        self.avatar_url = cand_img
                        changed = True
                    self._profile_synced_at = time.monotonic()
                    self._save_json_atomic(
                        PROFILE_CACHE_PATH,
                        {"display_name": self.display_name, "avatar_url": self.avatar_url, "updated_at": int(time.time())},
                        mode=0o600,
                    )
                    if changed:
                        await self.broadcast_bridge_state()
            except Exception as exc:
                log.debug("Profile avatar sync skipped: %s", exc)

    # ============ FAST TRACK METADATA OVERLAY & CONCURRENT BACKFILL ============
    @staticmethod
    def _is_track_incomplete(tr: dict[str, Any] | None, uri: str = "") -> bool:
        if not isinstance(tr, dict):
            return True
        u = str(uri or tr.get("uri") or "")
        name = str(tr.get("name") or "").strip()
        if not name or name in ("加载中...", "未知曲目") or (u and name == u.split(":")[-1]):
            return True
        if not tr.get("artist_names") or not tr.get("album_cover_url"):
            return True
        return False

    @staticmethod
    def _apply_meta_to_track_dict(target: dict[str, Any], meta: dict[str, Any]) -> bool:
        changed = False
        u = str(target.get("uri") or meta.get("uri") or "")
        cur_name = str(target.get("name") or "").strip()
        new_name = str(meta.get("name") or "").strip()
        if (not cur_name or cur_name in ("加载中...", "未知曲目") or (u and cur_name == u.split(":")[-1])) and new_name and new_name not in ("加载中...", "未知曲目"):
            target["name"] = new_name
            changed = True
        if not target.get("artist_names") and meta.get("artist_names"):
            target["artist_names"] = list(meta["artist_names"])
            changed = True
        if not target.get("album_name") and meta.get("album_name"):
            target["album_name"] = str(meta["album_name"])
            changed = True
        if not target.get("album_cover_url") and meta.get("album_cover_url"):
            target["album_cover_url"] = str(meta["album_cover_url"])
            changed = True
        if int(target.get("duration") or 0) <= 0 and int(meta.get("duration") or 0) > 0:
            target["duration"] = int(meta["duration"])
            changed = True
        return changed

    def _overlay_cached_metadata_sync(self) -> bool:
        any_changed = False
        cur = self.soloist.current_track
        if isinstance(cur, dict) and cur.get("uri"):
            cu = str(cur["uri"])
            if not self._is_track_incomplete(cur, cu):
                self.catalog.remember_track_sync(cu, cur)
            else:
                cached = self.catalog.get_cached_track_sync(cu)
                if cached and self._apply_meta_to_track_dict(cur, cached):
                    self.bridge.update_metadata(cur)
                    any_changed = True

        for entry in self.custom_queue:
            u = str(entry.get("uri") or "")
            tr = entry.get("track")
            if not isinstance(tr, dict):
                tr = {"uri": u, "name": "加载中...", "artist_names": []}
                entry["track"] = tr
            if not self._is_track_incomplete(tr, u):
                self.catalog.remember_track_sync(u, tr)
            else:
                cached = self.catalog.get_cached_track_sync(u)
                if cached and self._apply_meta_to_track_dict(tr, cached):
                    any_changed = True

        for entry in (*self.soloist.upcoming_queue, *self._saved_context_queue):
            u = str(entry.get("uri") or "")
            tr = entry.get("track")
            if not isinstance(tr, dict):
                tr = {"uri": u, "name": "加载中...", "artist_names": []}
                entry["track"] = tr
            if not self._is_track_incomplete(tr, u):
                self.catalog.remember_track_sync(u, tr)
            else:
                cached = self.catalog.get_cached_track_sync(u)
                if cached and self._apply_meta_to_track_dict(tr, cached):
                    any_changed = True

        if self.catalog._lru_dirty and (time.monotonic() - self._last_lru_flush_mono) > 3.0:
            self._last_lru_flush_mono = time.monotonic()
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop().run_in_executor(None, self.catalog.flush_track_cache_sync)
        return any_changed

    def _ensure_metadata_backfill_scheduled(self) -> None:
        self._overlay_cached_metadata_sync()
        if self.shutting_down or self.catalog.read_stored_credentials() is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        now = time.monotonic()
        cur_missing = ""
        cur = self.soloist.current_track
        if isinstance(cur, dict):
            cu = str(cur.get("uri") or "")
            if (
                cu.startswith(("spotify:track:", "spotify:episode:"))
                and self._is_track_incomplete(cur, cu)
                and cu not in self._inflight_meta_uris
                and (now - self._failed_meta_ts.get(cu, 0.0)) >= 12.0
            ):
                cur_missing = cu

        queue_missing: list[str] = []
        seen: set[str] = {cur_missing} if cur_missing else set()
        for seq in (self.custom_queue, self.soloist.upcoming_queue):
            for entry in seq:
                u = str(entry.get("uri") or "")
                if (
                    not u
                    or u in seen
                    or not u.startswith(("spotify:track:", "spotify:episode:"))
                    or u in self._inflight_meta_uris
                    or (now - self._failed_meta_ts.get(u, 0.0)) < 12.0
                ):
                    continue
                if self._is_track_incomplete(entry.get("track"), u):
                    seen.add(u)
                    queue_missing.append(u)

        if not cur_missing and not queue_missing:
            return

        if cur_missing:
            self._inflight_meta_uris.add(cur_missing)
        for u in queue_missing:
            self._inflight_meta_uris.add(u)
        loop.create_task(self._backfill_missing_metadata(cur_missing, queue_missing))

    async def _backfill_missing_metadata(self, cur_uri: str, queue_uris: list[str]) -> None:
        try:
            # Stage 1 (Priority 0): Resolve active playing song immediately (<150ms) & push
            if cur_uri:
                cur_meta: dict[str, Any] | None = None
                with contextlib.suppress(Exception):
                    cur_meta = await self.catalog.fetch_single_track_meta(cur_uri)
                if cur_meta and cur_meta.get("name"):
                    self._failed_meta_ts.pop(cur_uri, None)
                    patched_cur = False
                    if isinstance(self.soloist.current_track, dict) and self.soloist.current_track.get("uri") == cur_uri:
                        if self._apply_meta_to_track_dict(self.soloist.current_track, cur_meta):
                            self.bridge.update_metadata(self.soloist.current_track)
                            patched_cur = True
                    for seq in (self.custom_queue, self.soloist.upcoming_queue):
                        for entry in seq:
                            if entry.get("uri") == cur_uri and isinstance(entry.get("track"), dict):
                                if self._apply_meta_to_track_dict(entry["track"], cur_meta):
                                    patched_cur = True
                    if patched_cur:
                        await self.broadcast(self.snapshot_payload(_trigger_backfill=False))
                else:
                    self._failed_meta_ts[cur_uri] = time.monotonic()

            # Stage 2 (Priority 1): Concurrently resolve all remaining queue tracks (14-way parallel)
            if queue_uris:
                resolved_list: list[dict[str, Any]] = []
                with contextlib.suppress(Exception):
                    resolved_list = await self.catalog.batch_resolve_tracks(queue_uris)
                resolved_map = {
                    str(it["uri"]): it["track"]
                    for it in resolved_list
                    if isinstance(it, dict) and it.get("uri") and isinstance(it.get("track"), dict)
                }
                now_done = time.monotonic()
                for u in queue_uris:
                    if u in resolved_map:
                        self._failed_meta_ts.pop(u, None)
                    else:
                        self._failed_meta_ts[u] = now_done

                if resolved_map:
                    patched_q = False
                    cq_dirty = False
                    if isinstance(self.soloist.current_track, dict):
                        cu2 = str(self.soloist.current_track.get("uri") or "")
                        if cu2 in resolved_map and self._apply_meta_to_track_dict(self.soloist.current_track, resolved_map[cu2]):
                            self.bridge.update_metadata(self.soloist.current_track)
                            patched_q = True
                    for entry in self.custom_queue:
                        u = str(entry.get("uri") or "")
                        if u in resolved_map and isinstance(entry.get("track"), dict):
                            if self._apply_meta_to_track_dict(entry["track"], resolved_map[u]):
                                patched_q = True
                                cq_dirty = True
                    for entry in self.soloist.upcoming_queue:
                        u = str(entry.get("uri") or "")
                        if u in resolved_map and isinstance(entry.get("track"), dict):
                            if self._apply_meta_to_track_dict(entry["track"], resolved_map[u]):
                                patched_q = True
                    if cq_dirty:
                        self._save_shared_queue()
                    self._last_lru_flush_mono = time.monotonic()
                    await asyncio.to_thread(self.catalog.flush_track_cache_sync)
                    if patched_q:
                        await self.broadcast(self.snapshot_payload(_trigger_backfill=False))
        finally:
            if cur_uri:
                self._inflight_meta_uris.discard(cur_uri)
            for u in queue_uris:
                self._inflight_meta_uris.discard(u)

    def _maybe_prefetch_active_lyrics(self) -> None:
        cur = self.soloist.current_track
        if not isinstance(cur, dict):
            return
        cu = str(cur.get("uri") or "")
        if not cu or cu == self._last_prefetched_lyrics_uri or self._is_track_incomplete(cur, cu):
            return
        self._last_prefetched_lyrics_uri = cu
        with contextlib.suppress(RuntimeError):
            asyncio.get_running_loop().create_task(self._prefetch_lyrics_bg(dict(cur)))

    async def _prefetch_lyrics_bg(self, tr: dict[str, Any]) -> None:
        with contextlib.suppress(Exception):
            await self.catalog.fetch_track_lyrics(
                uri=str(tr.get("uri") or ""),
                name=str(tr.get("name") or ""),
                artist=", ".join(str(a) for a in (tr.get("artist_names") or []) if a),
                album=str(tr.get("album_name") or ""),
                duration_ms=int(tr.get("duration") or 0),
            )

    async def ensure_active_track_ready(self, timeout: float = 0.9) -> None:
        """
        Guarantee first WebSocket / HTTP snapshot on page entry NEVER shows '加载中...'
        for the currently playing track even right after a cold Soloist session restore.
        """
        self._overlay_cached_metadata_sync()
        cur = self.soloist.current_track
        if isinstance(cur, dict):
            cu = str(cur.get("uri") or "")
            if (
                cu.startswith(("spotify:track:", "spotify:episode:"))
                and self._is_track_incomplete(cur, cu)
                and self.catalog.read_stored_credentials() is not None
            ):
                with contextlib.suppress(Exception):
                    meta = await asyncio.wait_for(self.catalog.fetch_single_track_meta(cu), timeout=timeout)
                    if meta and meta.get("name") and isinstance(self.soloist.current_track, dict):
                        if self.soloist.current_track.get("uri") == cu:
                            if self._apply_meta_to_track_dict(self.soloist.current_track, meta):
                                self.bridge.update_metadata(self.soloist.current_track)
        self._maybe_prefetch_active_lyrics()

    # ============ SERVER-AUTHORITATIVE SHARED QUEUE ============
    @staticmethod
    def _is_multi_track_context(uri: str | None) -> bool:
        u = str(uri or "").strip()
        return u.startswith((
            "spotify:playlist:",
            "spotify:album:",
            "spotify:artist:",
            "spotify:station:",
            "spotify:user:",
            "spotify:collection",
            "spotify:show:",
        ))

    @staticmethod
    def _is_bogus_single_track_repeat(upcoming: list[dict[str, Any]], cur_uri: str) -> bool:
        """
        Detect Soloist's 1-track repeat_context artifact where playing a standalone
        spotify:track:... with repeat_context=True fills upcoming_queue with 30 identical
        copies of that single track.
        """
        if not upcoming:
            return False
        uris = {str(e.get("uri") or "") for e in upcoming if e.get("uri")}
        if len(uris) == 1:
            only_uri = next(iter(uris))
            if cur_uri and only_uri == cur_uri:
                return True
            if len(upcoming) >= 3:
                return True
        return False

    def _on_catalog_proxy_error(self) -> None:
        if getattr(self, "shutting_down", False):
            return
        with contextlib.suppress(RuntimeError):
            asyncio.get_running_loop().create_task(self.probe_and_update_net_health(broadcast=True))

    @staticmethod
    def _is_single_media_uri(uri: str | None) -> bool:
        u = str(uri or "").strip()
        return u.startswith(("spotify:track:", "spotify:episode:", "spotify:chapter:"))

    def _current_track_source(self) -> str:
        if self._in_custom_detour and self._detour_track_source:
            return self._detour_track_source
        return "context"

    def _record_track_to_history(self, track_obj: dict[str, Any], *, source: str = "context") -> None:
        if not isinstance(track_obj, dict):
            return
        cu = str(track_obj.get("uri") or "").strip()
        if not cu:
            return
        if self._history_stack and self._history_stack[-1].get("uri") == cu:
            return
        self._history_stack.append({
            "uri": cu,
            "source": source,
            "track": dict(track_obj),
        })
        if len(self._history_stack) > 30:
            self._history_stack = self._history_stack[-30:]

    def _sync_external_context_takeover(self) -> None:
        if not self._in_custom_detour:
            return
        now_m = time.monotonic()
        if (now_m - getattr(self, "_detour_enter_mono", -100.0)) < 3.0:
            return
        if (now_m - getattr(self.soloist, "_last_manual_cmd_mono", -100.0)) < 2.5:
            return
        cur_uri = str((self.soloist.current_track or {}).get("uri") or "")
        if not cur_uri or cur_uri == self._detour_active_uri:
            return
        raw_up = self.soloist.upcoming_queue
        if (
            self._is_multi_track_context(self.soloist.context_uri)
            and raw_up
            and not self._is_bogus_single_track_repeat(raw_up, cur_uri)
        ):
            # External Spotify Connect client started a fresh multi-track playlist/album
            self._clear_detour_state_vars()

    def _clear_detour_state_vars(self) -> None:
        task = getattr(self, "_context_replenish_task", None)
        if task and not task.done():
            task.cancel()
        self._context_replenish_task = None
        self._in_custom_detour = False
        self._detour_active_uri = ""
        self._detour_track_source = ""
        self._detour_repeat_ctx = False
        self._detour_shuffle_ctx = False
        self._saved_context_queue.clear()
        if hasattr(self, "_saved_context_queue_unshuffled"):
            self._saved_context_queue_unshuffled.clear()
        self._saved_context_uri = ""
        self.skipped_context_uris.clear()

    def _effective_context_upcoming(self) -> list[dict[str, Any]]:
        self._sync_external_context_takeover()
        if self._in_custom_detour:
            return self._saved_context_queue
        cur_uri = str((self.soloist.current_track or {}).get("uri") or "")
        raw_up = self.soloist.upcoming_queue
        if self._is_bogus_single_track_repeat(raw_up, cur_uri):
            return []
        return raw_up

    def _drain_skips_into_saved_context(self) -> None:
        if not self.skipped_context_uris or not self._saved_context_queue:
            self.skipped_context_uris.clear()
            return
        skip_budget: dict[str, int] = {}
        for u in self.skipped_context_uris:
            skip_budget[u] = skip_budget.get(u, 0) + 1
        filtered: list[dict[str, Any]] = []
        for entry in self._saved_context_queue:
            u = str(entry.get("uri") or "")
            if not u:
                continue
            if skip_budget.get(u, 0) > 0:
                skip_budget[u] -= 1
                continue
            filtered.append(entry)
        self._saved_context_queue = filtered
        self.skipped_context_uris.clear()

    def _push_current_to_history(self, *, source: str = "") -> None:
        cur_tr = self.soloist.current_track
        if not isinstance(cur_tr, dict):
            return
        src = source or self._current_track_source()
        self._record_track_to_history(cur_tr, source=src)

    def _schedule_replenish_saved_context(self, ctx_uri: str, anchor_cur_uri: str) -> None:
        if not ctx_uri or not ctx_uri.startswith(("spotify:playlist:", "spotify:album:", "spotify:artist:", "spotify:show:")):
            return
        task = getattr(self, "_context_replenish_task", None)
        if task and not task.done():
            task.cancel()
        with contextlib.suppress(RuntimeError):
            self._context_replenish_task = asyncio.get_running_loop().create_task(
                self._replenish_saved_context_bg(ctx_uri, anchor_cur_uri)
            )

    async def _replenish_saved_context_bg(self, ctx_uri: str, anchor_cur_uri: str) -> None:
        with contextlib.suppress(asyncio.CancelledError, Exception):
            res = await self.catalog.fetch_context_tracks(ctx_uri)
            raw_tracks = res.get("tracks") if isinstance(res, dict) else None
            if not isinstance(raw_tracks, list) or not raw_tracks:
                return
            if not self._in_custom_detour or self._saved_context_uri != ctx_uri:
                return

            full_entries: list[dict[str, Any]] = []
            for it in raw_tracks:
                if not isinstance(it, dict) or not it.get("uri"):
                    continue
                u = str(it["uri"])
                tr = it.get("track")
                full_entries.append({
                    "uri": u,
                    "provider": "context",
                    "track": dict(tr) if isinstance(tr, dict) else {"uri": u, "name": "加载中...", "artist_names": []},
                })
            if not full_entries:
                return

            async with self._state_lock:
                if not self._in_custom_detour or self._saved_context_uri != ctx_uri:
                    return
                if not self._detour_shuffle_ctx:
                    if self._saved_context_queue:
                        tail_u = str(self._saved_context_queue[-1].get("uri") or "")
                        tail_pos = -1
                        for idx, fe in enumerate(full_entries):
                            if fe["uri"] == tail_u:
                                tail_pos = idx
                        if tail_pos >= 0 and (tail_pos + 1) < len(full_entries):
                            extras = [dict(e) for e in full_entries[tail_pos + 1 :]]
                            self._saved_context_queue.extend(extras)
                            self._saved_context_queue_unshuffled.extend([dict(e) for e in extras])
                            await self.broadcast_bridge_state()
                else:
                    if not self._saved_context_queue_unshuffled:
                        self._saved_context_queue_unshuffled = [dict(e) for e in full_entries]
                    present = {anchor_cur_uri, self._detour_active_uri}
                    for e in self._saved_context_queue:
                        present.add(str(e.get("uri") or ""))
                    extras = [dict(e) for e in full_entries if e["uri"] not in present]
                    if extras:
                        random.shuffle(extras)
                        self._saved_context_queue.extend(extras)
                        await self.broadcast_bridge_state()

    async def _enter_detour_if_needed(
        self,
        prepend_intercepted_uri: str = "",
        *,
        target_uri: str = "",
    ) -> None:
        self._detour_enter_mono = time.monotonic()
        if target_uri:
            self._detour_active_uri = target_uri

        if not self._in_custom_detour:
            cur_uri = str((self.soloist.current_track or {}).get("uri") or "")
            raw_up = self.soloist.upcoming_queue
            clean_up = [] if self._is_bogus_single_track_repeat(raw_up, cur_uri) else list(raw_up)

            prep_u = prepend_intercepted_uri.strip()
            if prep_u and (not clean_up or str(clean_up[0].get("uri") or "") != prep_u):
                cached_tr = self.catalog.get_cached_track_sync(prep_u)
                clean_up.insert(0, {
                    "uri": prep_u,
                    "provider": "context",
                    "track": dict(cached_tr) if isinstance(cached_tr, dict) else {"uri": prep_u, "name": "加载中...", "artist_names": []},
                })

            skip_budget: dict[str, int] = {}
            for u in self.skipped_context_uris:
                skip_budget[u] = skip_budget.get(u, 0) + 1

            saved: list[dict[str, Any]] = []
            for entry in clean_up:
                u = str(entry.get("uri") or "")
                if not u:
                    continue
                if skip_budget.get(u, 0) > 0:
                    skip_budget[u] -= 1
                    continue
                tr = entry.get("track")
                saved.append({
                    "uri": u,
                    "provider": "context",
                    "track": dict(tr) if isinstance(tr, dict) else {"uri": u, "name": "加载中...", "artist_names": []},
                })

            self.skipped_context_uris.clear()
            self._saved_context_queue = saved
            self._saved_context_uri = (
                str(self.soloist.context_uri or "")
                if self._is_multi_track_context(self.soloist.context_uri)
                else ""
            )
            self._detour_shuffle_ctx = bool(self.soloist.shuffle_context) if self._saved_context_uri else False
            self._saved_context_queue_unshuffled = [] if self._detour_shuffle_ctx else [dict(e) for e in saved]
            self._in_custom_detour = True
            if self._saved_context_uri:
                self._schedule_replenish_saved_context(self._saved_context_uri, cur_uri)
        else:
            self._drain_skips_into_saved_context()

        if self.soloist.repeat_context and not self.soloist.repeat_track:
            self._detour_repeat_ctx = True
            with contextlib.suppress(Exception):
                if hasattr(self.soloist, "suppress_broadcast"):
                    with self.soloist.suppress_broadcast():
                        await self.soloist.cmd_repeat_context(False)
                else:
                    await self.soloist.cmd_repeat_context(False)

    async def _play_single_in_detour(self, track_uri: str, *, prepend_intercepted_uri: str = "") -> None:
        self._detour_enter_mono = time.monotonic()
        self._detour_active_uri = track_uri
        await self._enter_detour_if_needed(
            prepend_intercepted_uri=prepend_intercepted_uri,
            target_uri=track_uri,
        )
        self._detour_active_uri = track_uri
        await self.soloist.cmd_play(uri=track_uri)

    async def _exit_detour_and_restore_repeat(self, *, restore_on_soloist: bool = True) -> tuple[bool, bool]:
        want_rep = self._detour_repeat_ctx
        want_shuf = getattr(self, "_detour_shuffle_ctx", False)
        self._clear_detour_state_vars()
        if restore_on_soloist:
            if want_rep and not self.soloist.repeat_track:
                with contextlib.suppress(Exception):
                    await self.soloist.cmd_repeat_context(True)
            if want_shuf != self.soloist.shuffle_context:
                with contextlib.suppress(Exception):
                    await self.soloist.cmd_shuffle(want_shuf)
        return want_rep, want_shuf

    async def _downgrade_repeat_track_on_manual_skip_unlocked(self) -> None:
        if not self.soloist.repeat_track:
            return
        if self._in_custom_detour:
            self._detour_repeat_ctx = True
            with contextlib.suppress(Exception):
                await self.soloist.cmd_repeat_mode("off")
        else:
            with contextlib.suppress(Exception):
                await self.soloist.cmd_repeat_mode("context")

    def get_combined_queue(self) -> dict[str, Any]:
        self._overlay_cached_metadata_sync()
        cur_tr = self.soloist.current_track
        cur = {"uri": cur_tr["uri"], "track": cur_tr} if cur_tr else None
        out: list[dict[str, Any]] = []
        for entry in self.custom_queue:
            out.append({
                "qid": entry["qid"],
                "uri": entry["uri"],
                "provider": "queue",
                "track": entry["track"],
            })

        skip_budget: dict[str, int] = {}
        for u in self.skipped_context_uris:
            skip_budget[u] = skip_budget.get(u, 0) + 1

        for idx, entry in enumerate(self._effective_context_upcoming()):
            u = str(entry.get("uri") or "")
            if not u:
                continue
            if skip_budget.get(u, 0) > 0:
                skip_budget[u] -= 1
                continue
            out.append({
                "qid": f"ctx:{idx}:{u}",
                "uri": u,
                "provider": str(entry.get("provider") or "context"),
                "track": entry.get("track"),
            })
        return {"track": cur, "next_tracks": out[:60]}

    async def _resolve_track_meta(self, uri: str, hint: dict[str, Any] | None = None) -> dict[str, Any]:
        if isinstance(hint, dict) and hint.get("name"):
            artists = hint.get("artist_names")
            if not isinstance(artists, list):
                artists = [str(artists)] if artists else []
            return {
                "uri": uri,
                "name": str(hint.get("name") or "未知曲目"),
                "artist_names": [str(a) for a in artists if a],
                "album_name": str(hint.get("album_name") or ""),
                "album_cover_url": self.img_cache.unwrap_url(str(hint.get("album_cover_url") or "")),
                "duration": int(hint.get("duration") or 0),
            }
        with contextlib.suppress(Exception):
            tr = await self.catalog.fetch_single_track_meta(uri)
            if tr and tr.get("name"):
                return tr
        return {
            "uri": uri,
            "name": uri.split(":")[-1],
            "artist_names": [],
            "album_name": "",
            "album_cover_url": "",
            "duration": 0,
        }

    async def queue_add(
        self,
        uri: str,
        track_hint: dict[str, Any] | None = None,
        *,
        position: str = "end",
        toggle: bool = False,
        intent: str = "",
    ) -> tuple[dict[str, Any], str]:
        uri = uri.strip()
        norm_intent = intent.strip().lower()
        if not uri.startswith(("spotify:track:", "spotify:episode:")):
            raise ValueError("仅支持将单曲或单集加入播放队列")

        async with self._state_lock:
            existing_in_custom = any(it.get("uri") == uri for it in self.custom_queue)
            if norm_intent == "remove":
                if existing_in_custom:
                    self.custom_queue = [it for it in self.custom_queue if it.get("uri") != uri]
                    self._save_shared_queue()
                    await self.broadcast_bridge_state()
                return self.get_combined_queue(), "removed"
            if existing_in_custom:
                if toggle and norm_intent != "add":
                    self.custom_queue = [it for it in self.custom_queue if it.get("uri") != uri]
                    self._save_shared_queue()
                    await self.broadcast_bridge_state()
                    return self.get_combined_queue(), "removed"
                return self.get_combined_queue(), "exists"
            clear_seq_before = getattr(self, "_queue_clear_seq", 0)

        meta = await self._resolve_track_meta(uri, track_hint)

        async with self._state_lock:
            if getattr(self, "_queue_clear_seq", 0) != clear_seq_before:
                return self.get_combined_queue(), "cleared"
            if any(it.get("uri") == uri for it in self.custom_queue):
                return self.get_combined_queue(), "exists"

            # Auto-start immediately if room has no active playback (never played OR finished/stopped),
            # while keeping intentional 'paused' state quiet until user hits Play.
            room_idle_or_stopped = (
                self.soloist.current_track is None
                or self.soloist.playback_status in ("idle", "stopped")
            )
            if room_idle_or_stopped and not self.custom_queue and self.soloist.is_configured:
                self._push_current_to_history(source=self._current_track_source())
                self._detour_track_source = "queue"
                await self._play_single_in_detour(uri)
                await self.broadcast_bridge_state()
                return self.get_combined_queue(), "started"

            item = {
                "qid": uuid.uuid4().hex[:10],
                "uri": uri,
                "provider": "queue",
                "track": meta,
            }
            if position == "next":
                self.custom_queue.insert(0, item)
            else:
                self.custom_queue.append(item)
            self._save_shared_queue()
            await self.broadcast_bridge_state()
            return self.get_combined_queue(), "added"

    async def queue_remove(self, qid: str, uri: str = "") -> dict[str, Any]:
        qid = qid.strip()
        target_uri = uri.strip()
        async with self._state_lock:
            before = len(self.custom_queue)
            if qid and not qid.startswith("ctx:"):
                self.custom_queue = [it for it in self.custom_queue if it["qid"] != qid]
                if len(self.custom_queue) != before:
                    self._save_shared_queue()
                    await self.broadcast_bridge_state()
                return self.get_combined_queue()
            if not qid and target_uri:
                self.custom_queue = [it for it in self.custom_queue if it.get("uri") != target_uri]
                if len(self.custom_queue) != before:
                    self._save_shared_queue()
                    await self.broadcast_bridge_state()
                    return self.get_combined_queue()

            # Context item deletion
            ctx_idx = -1
            if qid.startswith("ctx:"):
                parts = qid.split(":", 2)
                if len(parts) == 3:
                    if parts[1].isdigit():
                        ctx_idx = int(parts[1])
                    if not target_uri:
                        target_uri = parts[2]
            if self._in_custom_detour:
                self._drain_skips_into_saved_context()
                removed_ctx = False
                if 0 <= ctx_idx < len(self._saved_context_queue) and (
                    not target_uri or self._saved_context_queue[ctx_idx].get("uri") == target_uri
                ):
                    self._saved_context_queue.pop(ctx_idx)
                    removed_ctx = True
                elif target_uri:
                    for i, entry in enumerate(self._saved_context_queue):
                        if entry.get("uri") == target_uri:
                            self._saved_context_queue.pop(i)
                            removed_ctx = True
                            break
                if removed_ctx:
                    await self.broadcast_bridge_state()
                return self.get_combined_queue()

            if target_uri:
                self.skipped_context_uris.append(target_uri)
                await self.broadcast_bridge_state()
            return self.get_combined_queue()

    async def queue_reorder(self, from_index: int, to_index: int, qid: str = "", uri: str = "") -> dict[str, Any]:
        qid = qid.strip()
        uri = uri.strip()
        async with self._state_lock:
            combined = self.get_combined_queue()["next_tracks"]
            n = len(combined)
            if n <= 1:
                return self.get_combined_queue()

            # Resolve exact live index by qid when concurrent multi-user edits shifted indices mid-drag
            if qid:
                hit_idx = next((i for i, e in enumerate(combined) if e.get("qid") == qid), -1)
                if hit_idx == -1 and qid.startswith("ctx:") and uri:
                    hit_idx = next(
                        (i for i, e in enumerate(combined) if str(e.get("qid") or "").startswith("ctx:") and e.get("uri") == uri),
                        -1,
                    )
                if hit_idx == -1:
                    # Target item was already played or removed by another guest while mid-drag
                    return self.get_combined_queue()
                from_index = hit_idx

            to_index = max(0, min(n - 1, to_index)) if to_index >= 0 else to_index
            if not (0 <= from_index < n) or not (0 <= to_index < n) or from_index == to_index:
                return self.get_combined_queue()

            # Pure custom_queue reorder fast-path
            cq_len = len(self.custom_queue)
            if from_index < cq_len and to_index < cq_len:
                moved = self.custom_queue.pop(from_index)
                self.custom_queue.insert(to_index, moved)
                self._save_shared_queue()
                await self.broadcast_bridge_state()
                return self.get_combined_queue()

            # Cross-boundary or context reorder: materialize prefix 0..max(from_index, to_index, cq_len-1) into custom_queue
            bound = max(from_index, to_index, max(0, cq_len - 1))
            prefix = list(combined[: bound + 1])
            for entry in prefix:
                if str(entry.get("qid") or "").startswith("ctx:"):
                    self.skipped_context_uris.append(entry["uri"])
            if self._in_custom_detour:
                self._drain_skips_into_saved_context()
            rel_moved = prefix.pop(from_index)
            prefix.insert(to_index, rel_moved)

            new_cq: list[dict[str, Any]] = []
            for entry in prefix:
                eqid = str(entry.get("qid") or "")
                if not eqid or eqid.startswith("ctx:"):
                    eqid = uuid.uuid4().hex[:10]
                new_cq.append({
                    "qid": eqid,
                    "uri": entry["uri"],
                    "provider": "queue",
                    "track": entry["track"],
                })
            self.custom_queue = new_cq
            self._save_shared_queue()
            await self.broadcast_bridge_state()
            return self.get_combined_queue()

    async def queue_clear(self, scope: str = "all") -> dict[str, Any]:
        async with self._state_lock:
            self._queue_clear_seq = getattr(self, "_queue_clear_seq", 0) + 1
            self.custom_queue.clear()
            self._save_shared_queue()
            if scope == "all":
                if self._in_custom_detour:
                    self._saved_context_queue.clear()
                    self._saved_context_queue_unshuffled.clear()
                    self.skipped_context_uris.clear()
                else:
                    for entry in self._effective_context_upcoming():
                        u = str(entry.get("uri") or "")
                        if u:
                            self.skipped_context_uris.append(u)
            await self.broadcast_bridge_state()
            return self.get_combined_queue()

    async def _queue_jump_unlocked(self, qid: str, uri: str = "") -> None:
        if not self.soloist.is_configured:
            raise RuntimeError("请先在页面上方填入你的 Spotify Soloist 官方 API Key 完成播放引擎激活")
        qid = qid.strip()
        uri = uri.strip()
        await self._downgrade_repeat_track_on_manual_skip_unlocked()

        combined = self.get_combined_queue()["next_tracks"]
        target_idx = -1
        for i, entry in enumerate(combined):
            if (qid and entry["qid"] == qid) or (not qid and uri and entry["uri"] == uri):
                target_idx = i
                break

        # Fallback if a preceding track just finished and shifted `ctx:{idx}:{uri}` indices by -1
        if target_idx == -1 and qid.startswith("ctx:"):
            fb_uri = uri or (qid.split(":", 2)[2] if qid.count(":") >= 2 else "")
            if fb_uri:
                for i, entry in enumerate(combined):
                    if str(entry.get("qid") or "").startswith("ctx:") and entry.get("uri") == fb_uri:
                        target_idx = i
                        break
        elif target_idx == -1 and qid and uri:
            for i, entry in enumerate(combined):
                if not str(entry.get("qid") or "").startswith("ctx:") and entry.get("uri") == uri:
                    target_idx = i
                    break

        if target_idx == -1 and uri:
            self._push_current_to_history(source=self._current_track_source())
            self._detour_track_source = "direct"
            await self._play_single_in_detour(uri)
            await self.broadcast_bridge_state()
            return
        if target_idx == -1:
            return

        chosen = combined[target_idx]
        chosen_qid = str(chosen.get("qid") or "")
        chosen_uri = str(chosen.get("uri") or "")
        self._push_current_to_history(source=self._current_track_source())

        if not chosen_qid.startswith("ctx:"):
            # Jumping to a user-queued track: consume ONLY that chosen item so other guests' queued tracks stay intact!
            self.custom_queue = [it for it in self.custom_queue if it["qid"] != chosen_qid]
            self._save_shared_queue()
            self._detour_track_source = "queue"
            await self._play_single_in_detour(chosen_uri)
            await self.broadcast_bridge_state()
            return

        # Jumping to an upcoming playlist/album context track: advance context cursor while preserving custom_queue!
        await self._enter_detour_if_needed(target_uri=chosen_uri)
        consumed_ctx = sum(
            1 for entry in combined[: target_idx + 1] if str(entry.get("qid") or "").startswith("ctx:")
        )
        if consumed_ctx > 0 and self._saved_context_queue:
            skipped_prefix = self._saved_context_queue[: max(0, consumed_ctx - 1)]
            self._saved_context_queue = self._saved_context_queue[consumed_ctx:]
            if self._detour_repeat_ctx and skipped_prefix:
                self._saved_context_queue.extend([dict(e) for e in skipped_prefix])
        self._detour_track_source = "context"
        self._detour_active_uri = chosen_uri
        await self.soloist.cmd_play(uri=chosen_uri)
        await self.broadcast_bridge_state()

    async def queue_jump(self, qid: str, uri: str = "") -> None:
        async with self._state_lock:
            await self._queue_jump_unlocked(qid, uri)

    async def player_play(self, uri: str = "", skip_to_uri: str = "", *, shuffle: bool = False) -> None:
        uri = uri.strip()
        skip_to_uri = skip_to_uri.strip()
        async with self._state_lock:
            if not uri and not skip_to_uri:
                if self.soloist.playback_status in ("idle", "stopped") and self.custom_queue:
                    self._push_current_to_history(source=self._current_track_source())
                    nxt = self.custom_queue.pop(0)
                    self._save_shared_queue()
                    self._detour_track_source = "queue"
                    await self._play_single_in_detour(nxt["uri"])
                    return
                await self.soloist.cmd_play()
                return

            if uri and not self._is_single_media_uri(uri):
                self._push_current_to_history(source=self._current_track_source())
                was_in_detour = self._in_custom_detour
                want_rep, want_shuf = await self._exit_detour_and_restore_repeat(restore_on_soloist=False)
                eff_shuffle = True if shuffle else (want_shuf if was_in_detour else self.soloist.shuffle_context)
                self.soloist.upcoming_queue = []
                self.soloist.context_uri = uri

                if skip_to_uri and self._is_single_media_uri(skip_to_uri):
                    # Play specific track inside new context B while populating B's remaining tracks (no ghost of old context A)
                    self._saved_context_uri = uri if self._is_multi_track_context(uri) else ""
                    self._detour_repeat_ctx = want_rep or (self.soloist.repeat_context and not self.soloist.repeat_track)
                    self._detour_shuffle_ctx = eff_shuffle
                    self._in_custom_detour = True
                    self._detour_track_source = "context"
                    if self._saved_context_uri:
                        with contextlib.suppress(Exception):
                            ctx_res = await self.catalog.fetch_context_tracks(uri)
                            raw_tr = (ctx_res or {}).get("tracks") or []
                            idx_hit = next((i for i, e in enumerate(raw_tr) if e.get("uri") == skip_to_uri), -1)
                            tail = raw_tr[idx_hit + 1 :] if idx_hit >= 0 else raw_tr
                            if self._detour_repeat_ctx and idx_hit > 0:
                                tail = list(tail) + list(raw_tr[:idx_hit])
                            saved_b = [
                                {"uri": str(e["uri"]), "provider": "context", "track": dict(e.get("track") or {"uri": str(e["uri"]), "name": "加载中...", "artist_names": []})}
                                for e in tail if isinstance(e, dict) and e.get("uri")
                            ]
                            self._saved_context_queue_unshuffled = [dict(e) for e in saved_b]
                            if eff_shuffle:
                                random.shuffle(saved_b)
                            self._saved_context_queue = saved_b
                    await self._play_single_in_detour(skip_to_uri)
                    return

                need_shuf_sync = bool(shuffle or (was_in_detour and eff_shuffle != self.soloist.shuffle_context))
                with self.soloist.suppress_broadcast():
                    if not self.soloist.is_active:
                        await self.soloist.send_cmd("activate", await_ack=True)
                        self.soloist.is_active = True
                    await self.soloist.cmd_play(uri=uri, await_ack=True)
                    if need_shuf_sync:
                        with contextlib.suppress(Exception):
                            await self.soloist.send_cmd("set_shuffle", enabled=bool(eff_shuffle), await_ack=True)
                            self.soloist.shuffle_context = bool(eff_shuffle)
                    if want_rep and not self.soloist.repeat_track:
                        with contextlib.suppress(Exception):
                            await self.soloist.cmd_repeat_mode("context")
                asyncio.create_task(self.soloist.send_cmd("get_queue", limit=50))
                self.soloist._schedule_delayed_queue_refresh(0.48)
                if need_shuf_sync or (want_rep and not self.soloist.repeat_track):
                    async def _reinforce_ctx_opts(expected_uri: str, want_s: bool, enforce_s: bool, enforce_rc: bool) -> None:
                        for delay_s in (0.45, 0.95):
                            await asyncio.sleep(delay_s)
                            if self._in_custom_detour or self.soloist.context_uri != expected_uri:
                                return
                            changed = False
                            if enforce_s and self.soloist.shuffle_context != want_s:
                                with contextlib.suppress(Exception):
                                    await self.soloist.send_cmd("set_shuffle", enabled=want_s, await_ack=True)
                                    self.soloist.shuffle_context = want_s
                                    changed = True
                            if enforce_rc and not self.soloist.repeat_context and not self.soloist.repeat_track:
                                with contextlib.suppress(Exception):
                                    await self.soloist.cmd_repeat_mode("context")
                                    changed = True
                            if changed:
                                await self.soloist.send_cmd("get_queue", limit=50)
                                await self.broadcast_bridge_state()
                    asyncio.create_task(
                        _reinforce_ctx_opts(uri, bool(eff_shuffle), need_shuf_sync, bool(want_rep and not self.soloist.repeat_track))
                    )
                return

            target = skip_to_uri or uri
            if target:
                self._push_current_to_history(source=self._current_track_source())
                self._detour_track_source = "direct"
                await self._play_single_in_detour(target)

    async def player_playpause(self) -> None:
        async with self._state_lock:
            if self.soloist.playback_status in ("idle", "stopped") and self.custom_queue:
                self._push_current_to_history(source=self._current_track_source())
                nxt = self.custom_queue.pop(0)
                self._save_shared_queue()
                self._detour_track_source = "queue"
                await self._play_single_in_detour(nxt["uri"])
                return
            await self.soloist.cmd_playpause()

    async def set_repeat_mode(self, mode: str) -> None:
        m = mode.strip().lower()
        if m not in ("off", "context", "track"):
            raise ValueError(f"不支持的循环模式: {mode}")
        async with self._state_lock:
            if m == "off":
                self._detour_repeat_ctx = False
                await self.soloist.cmd_repeat_mode("off")
            elif m == "context":
                if self._in_custom_detour:
                    self._detour_repeat_ctx = True
                    await self.soloist.cmd_repeat_mode("off")
                else:
                    self._detour_repeat_ctx = False
                    await self.soloist.cmd_repeat_mode("context")
            else:
                self._detour_repeat_ctx = False
                await self.soloist.cmd_repeat_mode("track")

    async def set_shuffle_mode(self, enabled: bool) -> None:
        want = bool(enabled)
        async with self._state_lock:
            if self._in_custom_detour:
                self._detour_shuffle_ctx = want
                self._drain_skips_into_saved_context()
                if want:
                    if not self._saved_context_queue_unshuffled:
                        self._saved_context_queue_unshuffled = [dict(e) for e in self._saved_context_queue]
                    random.shuffle(self._saved_context_queue)
                else:
                    if self._saved_context_queue_unshuffled and self._saved_context_queue:
                        rem_budget: dict[str, int] = {}
                        for e in self._saved_context_queue:
                            u = str(e.get("uri") or "")
                            if u:
                                rem_budget[u] = rem_budget.get(u, 0) + 1
                        restored: list[dict[str, Any]] = []
                        for orig in self._saved_context_queue_unshuffled:
                            u = str(orig.get("uri") or "")
                            if u and rem_budget.get(u, 0) > 0:
                                rem_budget[u] -= 1
                                restored.append(dict(orig))
                        for e in self._saved_context_queue:
                            u = str(e.get("uri") or "")
                            if u and rem_budget.get(u, 0) > 0:
                                rem_budget[u] -= 1
                                restored.append(dict(e))
                        self._saved_context_queue = restored
                return
            self._detour_shuffle_ctx = False
            await self.soloist.cmd_shuffle(want)

    async def _advance_next_unlocked(self, *, prepend_intercepted_uri: str = "") -> bool:
        if self.custom_queue:
            self._push_current_to_history(source=self._current_track_source())
            nxt = self.custom_queue.pop(0)
            self._save_shared_queue()
            self._detour_track_source = "queue"
            await self._play_single_in_detour(nxt["uri"], prepend_intercepted_uri=prepend_intercepted_uri)
            await self.broadcast_bridge_state()
            return True

        if self._in_custom_detour:
            self._drain_skips_into_saved_context()
            if self._saved_context_queue:
                self._push_current_to_history(source=self._current_track_source())
                nxt_ctx = self._saved_context_queue.pop(0)
                if self._detour_repeat_ctx and not self._saved_context_uri:
                    self._saved_context_queue.append(dict(nxt_ctx))
                self._detour_track_source = "context"
                await self._play_single_in_detour(nxt_ctx["uri"])
                await self.broadcast_bridge_state()
                return True
            if self._detour_repeat_ctx and self._saved_context_uri:
                ctx_u = self._saved_context_uri
                want_shuf = self._detour_shuffle_ctx
                self._push_current_to_history(source=self._current_track_source())
                self._clear_detour_state_vars()
                self.soloist.upcoming_queue = []
                self.soloist.context_uri = ctx_u
                with self.soloist.suppress_broadcast():
                    await self.soloist.cmd_play(uri=ctx_u)
                    await self.soloist.cmd_repeat_mode("context")
                    if want_shuf != self.soloist.shuffle_context:
                        await self.soloist.cmd_shuffle(want_shuf)
                asyncio.create_task(self.soloist.send_cmd("get_queue", limit=50))
                self.soloist._schedule_delayed_queue_refresh(0.48)
                await self.broadcast_bridge_state()
                return True
            await self._exit_detour_and_restore_repeat()
            return False

        return False

    async def _advance_next_from_detour_or_context(self, *, prepend_intercepted_uri: str = "") -> bool:
        async with self._state_lock:
            return await self._advance_next_unlocked(prepend_intercepted_uri=prepend_intercepted_uri)

    async def player_next(self, target_uri: str = "", expected_from_uri: str = "") -> None:
        expected_from_uri = expected_from_uri.strip()
        async with self._state_lock:
            if target_uri:
                await self._queue_jump_unlocked("", target_uri)
                self._last_skip_done_mono = time.monotonic()
                return
            now_m = time.monotonic()
            recent_skip = (now_m - getattr(self, "_last_skip_done_mono", -100.0)) < 2.5
            cur_uri = str(
                (self._detour_active_uri if (self._in_custom_detour and self._detour_active_uri and recent_skip) else "")
                or (self.soloist.current_track or {}).get("uri")
                or ""
            )
            if expected_from_uri and recent_skip and (
                expected_from_uri == getattr(self, "_last_skipped_from_uri", "")
                or (cur_uri and cur_uri != expected_from_uri)
            ):
                # Idempotent co-skip: another guest already skipped `expected_from_uri` moments ago
                return
            skipped_origin_uri = cur_uri or expected_from_uri
            await self._downgrade_repeat_track_on_manual_skip_unlocked()
            if await self._advance_next_unlocked():
                self._last_skipped_from_uri = skipped_origin_uri
                self._last_skip_done_mono = time.monotonic()
                return
            # Outside detour: if user deleted upcoming_queue[0], jump cleanly into first remaining track
            if self.soloist.upcoming_queue and self.skipped_context_uris:
                raw_first = str(self.soloist.upcoming_queue[0].get("uri") or "")
                if raw_first in self.skipped_context_uris:
                    combined_next = self.get_combined_queue()["next_tracks"]
                    if combined_next:
                        await self._queue_jump_unlocked(combined_next[0]["qid"], combined_next[0]["uri"])
                        self._last_skipped_from_uri = skipped_origin_uri
                        self._last_skip_done_mono = time.monotonic()
                        return
            self._push_current_to_history(source="context")
            await self.soloist.cmd_next()
            self._last_skipped_from_uri = skipped_origin_uri
            self._last_skip_done_mono = time.monotonic()

    async def player_prev(self) -> None:
        async with self._state_lock:
            if self.soloist.current_position_ms() > 5000:
                await self.soloist.cmd_seek(0)
                return
            await self._downgrade_repeat_track_on_manual_skip_unlocked()
            if (self._in_custom_detour or not self._is_multi_track_context(self.soloist.context_uri)) and self._history_stack:
                cur_tr = self.soloist.current_track
                cur_src = self._current_track_source()
                prev_it = self._history_stack.pop()
                prev_uri = str(prev_it["uri"])
                prev_src = str(prev_it.get("source") or "context")
                await self._enter_detour_if_needed(target_uri=prev_uri)
                if isinstance(cur_tr, dict) and cur_tr.get("uri"):
                    cu = str(cur_tr["uri"])
                    if self._is_single_media_uri(cu):
                        if cur_src == "queue":
                            if not self.custom_queue or self.custom_queue[0].get("uri") != cu:
                                self.custom_queue.insert(0, {
                                    "qid": uuid.uuid4().hex[:10],
                                    "uri": cu,
                                    "provider": "queue",
                                    "track": dict(cur_tr),
                                })
                                self._save_shared_queue()
                        else:
                            if not self._saved_context_queue or self._saved_context_queue[0].get("uri") != cu:
                                self._saved_context_queue.insert(0, {
                                    "uri": cu,
                                    "provider": "context",
                                    "track": dict(cur_tr),
                                })
                self._detour_track_source = prev_src
                await self._play_single_in_detour(prev_uri)
                await self.broadcast_bridge_state()
                return
            await self.soloist.cmd_prev()

    async def _on_soloist_auto_advance(
        self, kind: str, prev_uri: str, new_uri: str, ctx_uri: str
    ) -> bool:
        """Intercept Soloist natural track-end / auto-advance so custom_queue & preserved playlist are honored."""
        if self.soloist.repeat_track:
            return False
        if self.custom_queue or self._in_custom_detour:
            prep_u = new_uri if (kind == "track_changed" and not self._in_custom_detour) else ""
            asyncio.create_task(self._auto_advance_detour_task(prep_u))
            return True
        if kind == "track_changed" and new_uri and new_uri in self.skipped_context_uris:
            if not self.soloist.upcoming_queue or str(self.soloist.upcoming_queue[0].get("uri") or "") != new_uri:
                self.skipped_context_uris.remove(new_uri)
            combined_next = self.get_combined_queue()["next_tracks"]
            if combined_next:
                asyncio.create_task(self.queue_jump(combined_next[0]["qid"], combined_next[0]["uri"]))
            else:
                asyncio.create_task(self.soloist.cmd_next())
            return True
        return False

    async def _auto_advance_detour_task(self, prepend_intercepted_uri: str = "") -> None:
        with contextlib.suppress(Exception):
            await self._advance_next_from_detour_or_context(prepend_intercepted_uri=prepend_intercepted_uri)

    # ============ GUEST WIFI + PAGE SHARE ============
    @staticmethod
    def _escape_zxing_wifi(val: str) -> str:
        out = []
        for ch in val:
            if ch in ("\\", ";", ",", ":", '"'):
                out.append("\\" + ch)
            else:
                out.append(ch)
        return "".join(out)

    def build_wifi_qr_payload(self) -> str:
        ssid = str(self.wifi_share.get("ssid") or "").strip()
        if not ssid:
            return ""
        sec = str(self.wifi_share.get("security") or "WPA").upper()
        if sec not in ("WPA", "WEP", "NOPASS"):
            sec = "WPA"
        pwd = str(self.wifi_share.get("password") or "")
        if sec == "NOPASS" or not pwd:
            t_val = "nopass"
            p_part = ""
        else:
            t_val = sec
            p_part = f"P:{self._escape_zxing_wifi(pwd)};"
        h_part = "H:true;" if self.wifi_share.get("hidden") else ""
        return f"WIFI:T:{t_val};S:{self._escape_zxing_wifi(ssid)};{p_part}{h_part};"

    def save_wifi_share_config(self, body: dict[str, Any]) -> dict[str, Any]:
        ssid = str(body.get("ssid") or "").strip()[:64]
        sec = str(body.get("security") or "WPA").upper()
        if sec not in ("WPA", "WEP", "NOPASS"):
            sec = "WPA"
        raw_pwd = body.get("password")
        if raw_pwd == "******":
            pwd = str(self.wifi_share.get("password") or "")
        else:
            pwd = str(raw_pwd or "")[:128]
        if sec == "NOPASS":
            pwd = ""
        self.wifi_share = {
            "ssid": ssid,
            "password": pwd,
            "security": sec,
            "hidden": bool(body.get("hidden", False)),
            "hide_plain_pwd": bool(body.get("hide_plain_pwd", False)),
        }
        self._save_json_atomic(WIFI_SHARE_PATH, self.wifi_share, mode=0o600)
        return self.get_wifi_share_public(include_secret=False)

    def get_wifi_share_public(self, *, include_secret: bool = False) -> dict[str, Any]:
        ssid = str(self.wifi_share.get("ssid") or "")
        pwd = str(self.wifi_share.get("password") or "")
        hide_pwd = bool(self.wifi_share.get("hide_plain_pwd", False))
        shown_pwd = pwd if (include_secret or not hide_pwd) else ("******" if pwd else "")
        return {
            "configured": bool(ssid),
            "ssid": ssid,
            "password": shown_pwd,
            "has_password": bool(pwd),
            "security": str(self.wifi_share.get("security") or "WPA"),
            "hidden": bool(self.wifi_share.get("hidden", False)),
            "hide_plain_pwd": hide_pwd,
            "share_url": self.get_share_url(),
            "lan_share_url": self.get_lan_share_url(),
            "smart_qr_url": self.get_smart_qr_url(include_secret=True),
        }

    def get_lan_share_url(self) -> str:
        lan_ip = self.net._cached_lan_ip or get_lan_ip(self.net.config.get("jbl_ip", DEFAULT_JBL_IP))
        if self.net.port_80_bound:
            return f"http://{lan_ip}"
        return f"http://{lan_ip}:{WEB_PORT}"

    def get_share_url(self) -> str:
        tls_cfg = self.tls.load_config()
        if self.https_bound and tls_cfg.get("domain"):
            return f"https://{tls_cfg['domain']}"
        return self.get_lan_share_url()

    def get_smart_qr_url(self, *, include_secret: bool = True) -> str:
        ssid = str(self.wifi_share.get("ssid") or "").strip()
        tls_cfg = self.tls.load_config()
        bootstrap_url = str(tls_cfg.get("bootstrap_url") or "").strip().rstrip("/")
        target_url = self.get_share_url()
        if not ssid or not bootstrap_url:
            return target_url
        pwd = str(self.wifi_share.get("password") or "") if include_secret else ("******" if self.wifi_share.get("password") else "")
        sec = str(self.wifi_share.get("security") or "WPA").upper()
        payload = {
            "s": ssid,
            "p": pwd,
            "t": sec,
            "u": target_url,
            "f": self.get_lan_share_url(),
        }
        raw_b64 = (
            base64.urlsafe_b64encode(
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            )
            .rstrip(b"=")
            .decode("ascii")
        )
        return f"{bootstrap_url}/#{raw_b64}"

    def _safe_username(self, raw_uid: str) -> str:
        if not raw_uid:
            return ""
        if _is_opaque_spotify_uid(raw_uid):
            return self.display_name or "Spotify 已登录"
        return raw_uid

    def snapshot_payload(self, *, _trigger_backfill: bool = True) -> dict[str, Any]:
        if _trigger_backfill:
            self._ensure_metadata_backfill_scheduled()
        else:
            self._overlay_cached_metadata_sync()
        self._maybe_prefetch_active_lyrics()
        net_st = self.net.status_dict()["runtime"]
        safe_fb = self._safe_username(self._catalog_username)
        playback_st = self.soloist.playback_status_dict(fallback_username=safe_fb)
        if playback_st is not None and self._in_custom_detour:
            if self._detour_repeat_ctx and not playback_st.get("repeat_track"):
                playback_st["repeat_context"] = True
            playback_st["shuffle_context"] = bool(getattr(self, "_detour_shuffle_ctx", False))
            if self._saved_context_uri and not playback_st.get("context_uri"):
                playback_st["context_uri"] = self._saved_context_uri
        if playback_st is not None and _is_opaque_spotify_uid(str(playback_st.get("username") or "")):
            playback_st["username"] = self.display_name or "Spotify 已登录"
        if playback_st is None and self._catalog_username:
            playback_st = {
                "username": safe_fb,
                "device_name": "JBL Authentics 200",
                "paused": True,
                "stopped": True,
                "buffering": False,
                "shuffle_context": False,
                "repeat_context": False,
                "repeat_track": False,
                "volume": self.bridge.volume,
                "volume_steps": 100,
                "track": None,
            }
        sol_info = self.soloist.info_dict()
        if _is_opaque_spotify_uid(str(sol_info.get("paired_user") or "")):
            sol_info["paired_user"] = self.display_name or "Spotify 已登录"
        raw_snap = {
            "type": "snapshot",
            "status": playback_st,
            "auth": self._auth_code,
            "soloist": sol_info,
            "queue": self.get_combined_queue(),
            "bridge": {
                "state": self.bridge.state,
                "volume": self.bridge.volume,
                "jbl_ip": self.bridge.jbl_ip or self.net.config.get("jbl_eth_ip") or self.net.config.get("jbl_ip", DEFAULT_JBL_IP),
                "speaker_online": self.bridge.speaker_online,
                "speaker_ms": self.bridge.speaker_ms,
                "speaker_link": self.bridge.speaker_link,
                "last_error": self.bridge.last_error or self.soloist.last_error,
                "flac_enabled": self.soloist.flac_enabled,
                "display_name": self.display_name,
                "avatar_url": self.avatar_url,
                "share_url": self.get_share_url(),
                "smart_qr_url": self.get_smart_qr_url(include_secret=True),
                "net_summary": net_st["effective_proxy"],
                "net_health": self._net_health,
                "gateway_degraded": net_st["gateway_degraded"],
                "proxy_degraded": net_st["proxy_degraded"],
                "active_gateway": net_st["active_gateway"],
                "wifi_share": {
                    "configured": bool(self.wifi_share.get("ssid")),
                    "ssid": str(self.wifi_share.get("ssid") or ""),
                    "security": str(self.wifi_share.get("security") or "WPA"),
                    "hide_plain_pwd": bool(self.wifi_share.get("hide_plain_pwd", False)),
                },
            },
        }
        return self.img_cache.rewrite_payload(raw_snap, is_home=False, prewarm=True)

    def _collect_known_cover_urls_sync(self) -> list[str]:
        urls: list[str] = []
        if self.avatar_url:
            urls.append(self.avatar_url)
        cur = self.soloist.current_track
        if isinstance(cur, dict) and cur.get("album_cover_url"):
            urls.append(str(cur["album_cover_url"]))
        home_entry = self._home_cache.get("music-chip")
        if home_entry is not None and isinstance(home_entry[1], dict):
            h = home_entry[1]
            for it in h.get("shortcuts") or []:
                if isinstance(it, dict) and it.get("image_url"):
                    urls.append(str(it["image_url"]))
            for sec in h.get("sections") or []:
                if isinstance(sec, dict):
                    for it in sec.get("items") or []:
                        if isinstance(it, dict) and it.get("image_url"):
                            urls.append(str(it["image_url"]))
        for seq in (self.custom_queue, self.soloist.upcoming_queue):
            for entry in seq:
                tr = entry.get("track")
                if isinstance(tr, dict) and tr.get("album_cover_url"):
                    urls.append(str(tr["album_cover_url"]))
        return urls

    def _prewarm_known_payload_covers(self) -> None:
        self.snapshot_payload(_trigger_backfill=False)
        for fk in ("music-chip", "podcasts-chip"):
            entry = self._home_cache.get(fk)
            if entry is not None and isinstance(entry[1], dict):
                self.img_cache.rewrite_payload(entry[1], is_home=True, prewarm=True)

    def get_cached_home_sync(self, facet: str = "music-chip") -> dict[str, Any] | None:
        facet = _normalize_home_facet(facet)
        cached_entry = self._home_cache.get(facet)
        if cached_entry is None:
            return None
        ts, cached_payload = cached_entry
        now = time.monotonic()
        if (now - ts) >= HOME_CACHE_TTL_SECONDS and now >= self._home_backoff_until:
            if facet not in self._home_refreshing_facets:
                self._home_refreshing_facets.add(facet)
                with contextlib.suppress(RuntimeError):
                    asyncio.get_running_loop().create_task(self._refresh_home_bg(facet))
        return self.img_cache.rewrite_payload(cached_payload, is_home=True, prewarm=True)

    def get_cached_active_lyrics_sync(self) -> dict[str, Any] | None:
        cur = self.soloist.current_track
        if not isinstance(cur, dict):
            return None
        cu = str(cur.get("uri") or "").strip()
        if not cu:
            return None
        hit = self.catalog._lyrics_lru.get(cu)
        if isinstance(hit, dict) and hit.get("available"):
            return hit
        return None

    def build_instant_boot_payload(self) -> dict[str, Any]:
        return {
            "snapshot": self.snapshot_payload(),
            "home": self.get_cached_home_sync("music-chip"),
            "lyrics": self.get_cached_active_lyrics_sync(),
            "ts": int(time.time() * 1000),
        }

    async def broadcast_bridge_state(self) -> None:
        await self.broadcast(self.snapshot_payload())

    async def broadcast(self, msg: dict[str, Any]) -> None:
        if not self.ws_clients:
            return
        raw = json.dumps(msg, ensure_ascii=False)
        stale: list[web.WebSocketResponse] = []
        for ws in list(self.ws_clients):
            try:
                await ws.send_str(raw)
            except Exception:
                stale.append(ws)
        for ws in stale:
            self.ws_clients.discard(ws)

    async def pause_librespot_quietly(self) -> None:
        with contextlib.suppress(Exception):
            await self.soloist.cmd_pause()

    async def get_cached_access_token(self, *, invalidate: bool = False) -> str:
        """Mint/return cached Login5 bearer token purely in Python (0 go-librespot processes)."""
        try:
            _, tok, _ = await self.catalog.get_tokens(invalidate=invalidate)
            return tok
        except Exception as exc:
            log.warning("Pure-Python Login5 token refresh failed: %s", exc)
            return ""

    async def _post_external_json(
        self, url: str, *, json_body: dict[str, Any], headers: dict[str, str], proxy_url: str | None
    ) -> tuple[int, str]:
        # Reuse persistent warm keep-alive connection pool from SpotifyCatalogClient
        sess, hp = await self.catalog._get_session()
        eff_hp = hp if hp is not None else (proxy_url if (proxy_url and proxy_url.startswith(("http://", "https://"))) else None)
        async with sess.post(url, json=json_body, headers=headers, proxy=eff_hp) as resp:
            return resp.status, await resp.text()

    async def test_connectivity(self, candidate_raw: dict[str, Any] | None = None) -> dict[str, Any]:
        """Live probe of configured proxy, Spotify HTTPS reachability, and JBL speaker AirPlay port."""
        cfg = self.net._sanitize(candidate_raw) if candidate_raw else dict(self.net.config)
        proxy_url = self.net.build_proxy_url(cfg)
        proxy_ok: bool | None = None
        proxy_ms: int | None = None

        if proxy_url:
            t0 = time.monotonic()
            proxy_ok = await asyncio.to_thread(
                is_tcp_reachable, cfg["proxy_host"], int(cfg["proxy_port"]), 1.2
            )
            proxy_ms = round((time.monotonic() - t0) * 1000)

        # Test JBL speaker on LAN (Ethernet + Wi-Fi dual-IP + mDNS fallback)
        candidates = get_jbl_candidate_ips(cfg)
        wifi_ip = str(cfg.get("jbl_ip", DEFAULT_JBL_IP) or DEFAULT_JBL_IP)
        eth_ip = str(cfg.get("jbl_eth_ip", DEFAULT_JBL_ETH_IP) or "")
        lan_ip = get_lan_ip(self.bridge.jbl_ip or candidates[0])
        speaker_ip, speaker_ok, speaker_ms, speaker_link = await resolve_jbl_ip_status(
            candidates,
            lan_ip,
            active_ip=self.bridge.jbl_ip or None,
            eth_ip=eth_ip,
            wifi_ip=wifi_ip,
            prefer_priority=True,
        )

        # Test Spotify HTTPS endpoint via effective proxy (or direct if proxy disabled / auto-fallback)
        use_proxy = proxy_url if (proxy_url and (proxy_ok or not cfg.get("auto_fallback", True))) else None
        spotify_ok = False
        spotify_ms: int | None = None
        spotify_detail = ""
        t_sp = time.monotonic()
        try:
            if use_proxy and ProxyConnector is not None:
                conn = ProxyConnector.from_url(use_proxy, rdns=True)
                async with aiohttp.ClientSession(
                    connector=conn, timeout=aiohttp.ClientTimeout(total=6)
                ) as sess:
                    async with sess.get("https://apresolve.spotify.com/?type=accesspoint") as r:
                        spotify_ok = r.status == 200
                        spotify_detail = f"HTTP {r.status}"
            else:
                assert self.http_session is not None
                hp = use_proxy if (use_proxy and use_proxy.startswith(("http://", "https://"))) else None
                async with self.http_session.get(
                    "https://apresolve.spotify.com/?type=accesspoint",
                    proxy=hp,
                    timeout=aiohttp.ClientTimeout(total=6),
                ) as r:
                    spotify_ok = r.status == 200
                    spotify_detail = f"HTTP {r.status}"
            spotify_ms = round((time.monotonic() - t_sp) * 1000)
        except Exception as e:
            spotify_ms = round((time.monotonic() - t_sp) * 1000)
            spotify_detail = str(e)

        route_note = (
            f"经代理 {self.net.build_proxy_url(cfg, mask_secret=True)}"
            if use_proxy
            else ("代理不可达，已按策略自动回退直连测试" if (proxy_url and not proxy_ok) else f"直连（网关 {self.net.active_gateway or '默认'}）")
        )
        return {
            "ok": spotify_ok and speaker_ok,
            "route_used": route_note,
            "proxy_enabled": bool(proxy_url),
            "proxy_ok": proxy_ok,
            "proxy_ms": proxy_ms,
            "spotify_ok": spotify_ok,
            "spotify_ms": spotify_ms,
            "spotify_detail": spotify_detail,
            "speaker_ok": speaker_ok,
            "speaker_ms": speaker_ms,
            "speaker_ip": speaker_ip,
            "speaker_link": speaker_link,
        }

    async def fetch_spotify_home(self, facet: str = "music-chip", force_refresh: bool = False) -> dict[str, Any]:
        """
        Fetch personalized official Spotify Home recommendations via Pathfinder GraphQL.
        Defaults to pure Music (`music-chip`); Podcasts (`podcasts-chip`) only loaded on explicit tab switch.
        """
        facet = _normalize_home_facet(facet)
        now = time.monotonic()
        cached_entry = self._home_cache.get(facet)
        if cached_entry is not None and not force_refresh:
            ts, cached_payload = cached_entry
            if (now - ts) >= HOME_CACHE_TTL_SECONDS and now >= self._home_backoff_until:
                if facet not in self._home_refreshing_facets:
                    self._home_refreshing_facets.add(facet)
                    asyncio.create_task(self._refresh_home_bg(facet))
            return self.img_cache.rewrite_payload(cached_payload, is_home=True, prewarm=True)
        return await self._fetch_and_store_spotify_home(facet, force_refresh=force_refresh)

    async def _refresh_home_bg(self, facet: str) -> None:
        facet = _normalize_home_facet(facet)
        try:
            res = await self._fetch_and_store_spotify_home(facet, force_refresh=True)
            if isinstance(res, dict):
                await self.img_cache.await_home_above_fold_warm(res, timeout=5.0)
        except Exception as exc:
            log.debug("Background Home SWR refresh skipped (%s): %s", facet, exc)
        finally:
            self._home_refreshing_facets.discard(facet)

    async def _fetch_and_store_spotify_home(self, facet: str = "music-chip", force_refresh: bool = False) -> dict[str, Any]:
        facet = _normalize_home_facet(facet)
        is_music_tab = facet != "podcasts-chip"
        async with self._home_fetch_lock:
            now = time.monotonic()
            cached_entry = self._home_cache.get(facet)
            if cached_entry is not None:
                ts, cached_payload = cached_entry
                age = now - ts
                if not force_refresh and age < HOME_CACHE_TTL_SECONDS:
                    return self.img_cache.rewrite_payload(cached_payload, is_home=True, prewarm=True)
                if force_refresh and age < HOME_MIN_REFRESH_INTERVAL:
                    return self.img_cache.rewrite_payload(cached_payload, is_home=True, prewarm=True)
                if now < self._home_backoff_until:
                    return self.img_cache.rewrite_payload(cached_payload, is_home=True, prewarm=True)

            assert self.http_session is not None
            token = await self.get_cached_access_token()
            if not token:
                return {
                    "authenticated": False,
                    "facet": facet,
                    "greeting": "欢迎使用",
                    "chips": [dict(c) for c in HOME_CHIPS_ONLY],
                    "shortcuts": [],
                    "sections": [],
                }

            async def _query_once(qhash: str, bearer: str) -> tuple[int, dict[str, Any]]:
                headers = {
                    "Authorization": f"Bearer {bearer}",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.7",
                    "App-Platform": "WebPlayer",
                    "User-Agent": (
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
                    ),
                }
                req_body = {
                    "variables": {
                        "includeHomeChapterVideoCards": False,
                        "homeEndUserIntegration": "INTEGRATION_DESKTOP",
                        "timeZone": "Asia/Shanghai",
                        "sp_t": "",
                        "facet": facet,
                        "sectionItemsLimit": 14,
                        "includeEpisodeContentRatingsV2": False,
                    },
                    "operationName": "home",
                    "extensions": {
                        "persistedQuery": {
                            "version": 1,
                            "sha256Hash": qhash,
                        }
                    },
                }
                eff_proxy = self.net.effective_proxy_url
                status_code, txt = await self._post_external_json(
                    SPOTIFY_PATHFINDER_URL, json_body=req_body, headers=headers, proxy_url=eff_proxy
                )
                if status_code == 429:
                    self._home_backoff_until = time.monotonic() + 120.0
                try:
                    data = json.loads(txt) if txt else {}
                except Exception as exc:
                    raise RuntimeError(f"Pathfinder 返回非 JSON (HTTP {status_code})") from exc
                return status_code, data

            try:
                status_code, raw = await _query_once(self._home_query_hash, token)
                if status_code == 401:
                    token = await self.get_cached_access_token(invalidate=True)
                    if token:
                        status_code, raw = await _query_once(self._home_query_hash, token)
                if status_code >= 400 and not (raw.get("data") or {}).get("home"):
                    raise RuntimeError(f"Pathfinder HTTP {status_code}")
                if not (raw.get("data") or {}).get("home") and raw.get("errors"):
                    alt_hash = await asyncio.to_thread(_discover_local_home_hash)
                    if alt_hash and alt_hash != self._home_query_hash:
                        self._home_query_hash = alt_hash
                        status_code, raw = await _query_once(self._home_query_hash, token)
            except Exception as err:
                self._home_backoff_until = time.monotonic() + 60.0
                if cached_entry is not None:
                    log.warning("Serving cached Spotify Home after upstream error: %s", err)
                    return self.img_cache.rewrite_payload(cached_entry[1], is_home=True, prewarm=True)
                raise

            home = (raw.get("data") or {}).get("home") or {}
            greeting = (
                str(((home.get("greeting") or {}).get("transformedLabel")) or "").strip()
                or str(((home.get("greeting") or {}).get("translatedBaseText")) or "").strip()
                or "为你推荐"
            )

            chips = [dict(c) for c in HOME_CHIPS_ONLY]

            shortcuts: list[dict[str, Any]] = []
            sections: list[dict[str, Any]] = []
            baseline_pool: list[dict[str, Any]] = []
            baseline_seen: set[str] = set()

            sec_items = (((home.get("sectionContainer") or {}).get("sections")) or {}).get("items") or []
            for sec in sec_items:
                if not isinstance(sec, dict):
                    continue
                sdata = sec.get("data") or {}
                stype = str(sdata.get("__typename") or "")
                raw_entries = ((sec.get("sectionItems") or {}).get("items")) or []

                title_obj = sdata.get("title") or {}
                sec_title = str(
                    title_obj.get("transformedLabel")
                    or title_obj.get("translatedBaseText")
                    or title_obj.get("text")
                    or ""
                ).strip()
                if not self.display_name and sec_title.startswith("根据 ") and sec_title.endswith(" 的喜好推荐"):
                    cand_dn = sec_title[3:-6].strip()
                    if cand_dn and not _is_opaque_spotify_uid(cand_dn):
                        self.display_name = cand_dn

                if is_music_tab and any(kw in sec_title for kw in NON_MUSIC_SHELF_KEYWORDS):
                    continue

                sub_obj = sdata.get("subtitle") or {}
                sec_sub = str(
                    sub_obj.get("transformedLabel")
                    or sub_obj.get("translatedBaseText")
                    or sub_obj.get("text")
                    or ""
                ).strip()

                parsed_list: list[dict[str, Any]] = []
                seen_uris: set[str] = set()
                for entry in raw_entries:
                    if not isinstance(entry, dict):
                        continue
                    if not self.display_name:
                        attrs = (((entry.get("content") or {}).get("data")) or {}).get("attributes") or []
                        for attr in attrs:
                            if isinstance(attr, dict) and attr.get("key") == "madeFor.username":
                                cand = str(attr.get("value") or "").strip()
                                if cand and not _is_opaque_spotify_uid(cand):
                                    self.display_name = cand
                                    break
                    norm = _normalize_home_item(entry)
                    if not norm or norm["uri"] in seen_uris:
                        continue
                    if is_music_tab and _is_non_music_item(norm):
                        continue
                    seen_uris.add(norm["uri"])
                    parsed_list.append(norm)

                if not parsed_list:
                    continue

                if stype == "HomeShortsSectionData" and not shortcuts:
                    shortcuts = parsed_list[:8]
                    continue

                if stype == "HomeFeedBaselineSectionData" or (len(parsed_list) == 1 and sec_title in ("为你打造", "")):
                    for card in parsed_list:
                        if card["uri"] in baseline_seen:
                            continue
                        baseline_seen.add(card["uri"])
                        if sec_title and sec_title != "为你打造":
                            card = dict(card)
                            card["subtitle"] = f"{sec_title} · {card['subtitle']}" if card["subtitle"] else sec_title
                        baseline_pool.append(card)
                    continue

                sections.append({
                    "uri": str(sec.get("uri") or ""),
                    "title": sec_title or "精选推荐",
                    "subtitle": sec_sub,
                    "items": parsed_list,
                })

            if baseline_pool:
                sections.append({
                    "uri": "spotify:section:baseline-merged",
                    "title": "为你打造与相似探索" if facet != "podcasts-chip" else "为你精选播客单集",
                    "subtitle": "基于你的收听偏好实时生成",
                    "items": baseline_pool[:18],
                })

            result = {
                "authenticated": True,
                "facet": facet,
                "greeting": greeting,
                "chips": chips,
                "shortcuts": shortcuts,
                "sections": sections,
                "fetched_at": int(time.time()),
            }
            self._home_cache[facet] = (time.monotonic(), result)
            asyncio.get_running_loop().run_in_executor(None, self._save_home_cache_sync)
            return self.img_cache.rewrite_payload(result, is_home=True, prewarm=True)

    async def proxy_librespot(
        self, method: str, path: str, *, params: dict[str, str] | None = None, json_body: Any = None
    ) -> web.Response:
        assert self.http_session is not None
        url = f"{LIBRESPOT_API}{path}"
        try:
            async with self.http_session.request(method, url, params=params, json=json_body) as r:
                body = await r.read()
                ctype = r.headers.get("Content-Type", "application/json")
                return web.Response(status=r.status, body=body, content_type=ctype.split(";")[0])
        except Exception as e:
            return web.json_response({"error": f"后台引擎暂未就绪: {e}"}, status=503)


BRAND_LOGO_A_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64" fill="none">'
    '<defs>'
    '<linearGradient id="gEmA" x1="10" y1="6" x2="54" y2="58" gradientUnits="userSpaceOnUse">'
    '<stop stop-color="#25E86B"/>'
    '<stop offset="1" stop-color="#15B850"/>'
    '</linearGradient>'
    '</defs>'
    '<rect x="8" y="21" width="11" height="26" rx="5.5" fill="url(#gEmA)"/>'
    '<rect x="26.5" y="7" width="11" height="50" rx="5.5" fill="url(#gEmA)"/>'
    '<rect x="45" y="15" width="11" height="36" rx="5.5" fill="url(#gEmA)"/>'
    '</svg>'
)
APPLE_TOUCH_ICON_SVG = BRAND_LOGO_A_SVG

_CACHED_LOGO_PNGS: dict[tuple[int, bool], bytes] = {}
_CACHED_FAVICON_ICO: bytes | None = None


def _sd_round_rect(px: float, py: float, cx: float, cy: float, hw: float, hh: float, r: float) -> float:
    qx = abs(px - cx) - (hw - r)
    qy = abs(py - cy) - (hh - r)
    outside = math.hypot(max(qx, 0.0), max(qy, 0.0))
    inside = min(max(qx, qy), 0.0)
    return outside + inside - r


def build_logo_a_png(size: int = 180, *, opaque_corners: bool = False) -> bytes:
    """
    Zero-dependency (pure stdlib `zlib` + `struct`) 4x4 supersampled RGBA PNG renderer
    for Bare Transparent Logo Style A (3 golden-ratio rounded emerald bars on 100% transparent background).
    """
    key = (size, False)
    if key in _CACHED_LOGO_PNGS:
        return _CACHED_LOGO_PNGS[key]

    bars = (
        (13.5, 34.0, 5.5, 13.0, 5.5),
        (32.0, 32.0, 5.5, 25.0, 5.5),
        (50.5, 33.0, 5.5, 18.0, 5.5),
    )
    scale = 64.0 / size
    aa = 0.55 * scale
    cull_dist = aa * 2.6
    sub_offsets = (-0.375, -0.125, 0.125, 0.375)

    raw_rows = bytearray()
    for y in range(size):
        raw_rows.append(0)
        cy_center = (y + 0.5) * scale
        for x in range(size):
            cx_center = (x + 0.5) * scale
            d_coarse = min(
                _sd_round_rect(cx_center, cy_center, bcx, bcy, bhw, bhh, br)
                for bcx, bcy, bhw, bhh, br in bars
            )
            if d_coarse > cull_dist:
                raw_rows.extend((0, 0, 0, 0))
                continue

            acc_r = acc_g = acc_b = acc_a = 0.0
            for oy in sub_offsets:
                gy = (y + 0.5 + oy) * scale
                for ox in sub_offsets:
                    gx = (x + 0.5 + ox) * scale
                    d_bar = min(
                        _sd_round_rect(gx, gy, bcx, bcy, bhw, bhh, br)
                        for bcx, bcy, bhw, bhh, br in bars
                    )
                    if d_bar < aa:
                        cov = max(0.0, min(1.0, 0.5 - d_bar / (2.0 * aa)))
                        t = max(0.0, min(1.0, ((gx - 10.0) * 44.0 + (gy - 6.0) * 52.0) / 4640.0))
                        er = 37.0 + (21.0 - 37.0) * t
                        eg = 232.0 + (184.0 - 232.0) * t
                        eb = 107.0 + (80.0 - 107.0) * t
                        acc_r += er * cov
                        acc_g += eg * cov
                        acc_b += eb * cov
                        acc_a += cov

            if acc_a <= 1e-6:
                raw_rows.extend((0, 0, 0, 0))
            else:
                out_a = int(round((acc_a / 16.0) * 255.0))
                out_r = int(round(acc_r / acc_a))
                out_g = int(round(acc_g / acc_a))
                out_b = int(round(acc_b / acc_a))
                raw_rows.extend((
                    max(0, min(255, out_r)),
                    max(0, min(255, out_g)),
                    max(0, min(255, out_b)),
                    max(0, min(255, out_a)),
                ))

    def _png_chunk(tag: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        return struct.pack("!I", len(payload)) + tag + payload + struct.pack("!I", crc)

    ihdr = struct.pack("!IIBBBBB", size, size, 8, 6, 0, 0, 0)
    idat = zlib.compress(bytes(raw_rows), level=6)
    png_bytes = (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", idat)
        + _png_chunk(b"IEND", b"")
    )
    _CACHED_LOGO_PNGS[key] = png_bytes
    return png_bytes


def build_apple_touch_icon_png(size: int = 180) -> bytes:
    return build_logo_a_png(size, opaque_corners=False)


def build_favicon_ico() -> bytes:
    global _CACHED_FAVICON_ICO
    if _CACHED_FAVICON_ICO is not None:
        return _CACHED_FAVICON_ICO
    png32 = build_logo_a_png(32, opaque_corners=False)
    ico_header = struct.pack("<HHH", 0, 1, 1)
    ico_entry = struct.pack("<BBBBHHII", 32, 32, 0, 0, 1, 32, len(png32), 6 + 16)
    _CACHED_FAVICON_ICO = ico_header + ico_entry + png32
    return _CACHED_FAVICON_ICO


def _prewarm_logo_assets_sync() -> None:
    build_favicon_ico()
    build_apple_touch_icon_png(180)


SERVICE_WORKER_JS = """const IMG_CACHE_NAME = 'party-img-v2';
const MAX_ENTRIES = 420;
const MAX_NET_CONCURRENCY = 6;
const inflight = new Map();
let activeNetCount = 0;
const netWaitQueue = [];

function acquireNetSlot() {
  if (activeNetCount < MAX_NET_CONCURRENCY) {
    activeNetCount++;
    return Promise.resolve();
  }
  return new Promise((resolve) => netWaitQueue.push(resolve));
}

function releaseNetSlot() {
  if (netWaitQueue.length > 0) {
    const next = netWaitQueue.shift();
    next();
  } else {
    activeNetCount = Math.max(0, activeNetCount - 1);
  }
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

let pruneScheduled = false;
async function trimCacheEntries(cache) {
  if (pruneScheduled) return;
  pruneScheduled = true;
  try {
    const keys = await cache.keys();
    if (keys.length > MAX_ENTRIES + 40) {
      const drop = keys.length - MAX_ENTRIES;
      for (let i = 0; i < drop; i++) {
        await cache.delete(keys[i]);
      }
    }
  } catch (_) {
  } finally {
    pruneScheduled = false;
  }
}

async function fetchCoverBytesSingleFlight(urlObj, cache, keyReq) {
  const mapKey = urlObj.origin + urlObj.pathname;
  if (inflight.has(mapKey)) {
    return inflight.get(mapKey);
  }

  const task = (async () => {
    await acquireNetSlot();
    try {
      const targetHref = urlObj.href;
      for (let attempt = 0; attempt < 3; attempt++) {
        if (attempt > 0) {
          await sleep(attempt === 1 ? 95 : 240);
        }
        try {
          const fetchOpts = attempt === 0
            ? { credentials: 'same-origin' }
            : { cache: 'reload', credentials: 'same-origin' };
          const resp = await fetch(targetHref, fetchOpts);
          if (resp && resp.status === 200) {
            const ct = (resp.headers.get('content-type') || 'image/jpeg').split(';')[0].trim();
            if (ct.startsWith('image/')) {
              const bytes = await resp.arrayBuffer();
              if (bytes && bytes.byteLength >= 64) {
                const toCache = new Response(bytes, {
                  status: 200,
                  headers: {
                    'Content-Type': ct,
                    'Cache-Control': 'public, max-age=604800, immutable',
                  },
                });
                cache.put(keyReq, toCache).then(() => trimCacheEntries(cache)).catch(() => {});
                return { ok: true, bytes, ct };
              }
            }
          } else if (resp && resp.status >= 400 && resp.status < 500) {
            break;
          }
        } catch (_) {}
      }
      return { ok: false };
    } finally {
      releaseNetSlot();
      inflight.delete(mapKey);
    }
  })();

  inflight.set(mapKey, task);
  return task;
}

self.addEventListener('install', () => { self.skipWaiting(); });

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    const names = await caches.keys();
    await Promise.all(
      names
        .filter((n) => n.startsWith('party-img-') && n !== IMG_CACHE_NAME)
        .map((n) => caches.delete(n))
    );
    await self.clients.claim();
  })());
});

self.addEventListener('message', (event) => {
  const data = event.data;
  if (!data || data.type !== 'WARM_IMGS' || !Array.isArray(data.urls)) return;
  event.waitUntil((async () => {
    const cache = await caches.open(IMG_CACHE_NAME);
    for (const raw of data.urls.slice(0, 60)) {
      try {
        const u = new URL(raw, self.location.origin);
        if (u.origin !== self.location.origin || !u.pathname.startsWith('/img/')) continue;
        const keyReq = new Request(u.origin + u.pathname);
        const hit = await cache.match(keyReq);
        if (!hit) {
          await fetchCoverBytesSingleFlight(u, cache, keyReq);
        }
      } catch (_) {}
    }
  })());
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin || !url.pathname.startsWith('/img/')) return;

  event.respondWith((async () => {
    const cache = await caches.open(IMG_CACHE_NAME);
    const keyReq = new Request(url.origin + url.pathname);
    const hit = await cache.match(keyReq);
    if (hit) return hit;

    const res = await fetchCoverBytesSingleFlight(url, cache, keyReq);
    if (res && res.ok) {
      return new Response(res.bytes, {
        status: 200,
        headers: {
          'Content-Type': res.ct,
          'Cache-Control': 'public, max-age=604800, immutable',
        },
      });
    }

    const upstream = url.searchParams.get('u');
    if (upstream && /^https:\\/\\/([a-z0-9-]+\\.)*(scdn\\.co|spotifycdn\\.com)\\//i.test(upstream)) {
      try {
        return await fetch(upstream, { mode: 'no-cors' });
      } catch (_) {}
    }
    return new Response('cover unavailable', { status: 502 });
  })());
});
"""

_BOOT_INJECT_MARKER = "<!--__PARTY_BOOT_INJECT__-->"


def create_app(orch: Orchestrator) -> web.Application:
    @web.middleware
    async def cors_pna_middleware(req: web.Request, handler: Any) -> web.StreamResponse:
        cors_paths = ("/api/ping", "/apple-touch-icon.png", "/apple-touch-icon.svg", "/favicon.ico", "/favicon.svg", "/favicon-32x32.png")
        if req.method == "OPTIONS" and (req.path in cors_paths or req.path.startswith("/img/") or "Origin" in req.headers):
            return web.Response(
                status=204,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                    "Access-Control-Allow-Headers": "*",
                    "Access-Control-Allow-Private-Network": "true",
                    "Access-Control-Max-Age": "86400",
                },
            )
        resp = await handler(req)
        if req.path in cors_paths or req.path.startswith("/img/"):
            resp.headers["Access-Control-Allow-Origin"] = "*"
            resp.headers["Access-Control-Allow-Private-Network"] = "true"
            resp.headers["Timing-Allow-Origin"] = "*"
        return resp

    app = web.Application(middlewares=[cors_pna_middleware])

    _index_tpl_cache: dict[str, Any] = {"mtime_ns": -1, "prefix": "", "suffix": ""}

    def _get_index_template_parts() -> tuple[str, str]:
        idx_path = STATIC_DIR / "index.html"
        st = idx_path.stat()
        if st.st_mtime_ns != _index_tpl_cache["mtime_ns"]:
            txt = idx_path.read_text(encoding="utf-8")
            pos = txt.find(_BOOT_INJECT_MARKER)
            if pos != -1:
                prefix = txt[:pos]
                suffix = txt[pos + len(_BOOT_INJECT_MARKER) :]
            else:
                spos = txt.find("<script>")
                prefix = txt[:spos] if spos != -1 else txt
                suffix = txt[spos:] if spos != -1 else ""
            _index_tpl_cache["mtime_ns"] = st.st_mtime_ns
            _index_tpl_cache["prefix"] = prefix
            _index_tpl_cache["suffix"] = suffix
        return _index_tpl_cache["prefix"], _index_tpl_cache["suffix"]

    def json_fast_response(req: web.Request, data: Any, *, status: int = 200) -> web.Response:
        raw = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers: dict[str, str] = {"Vary": "Accept-Encoding"}
        if len(raw) >= 2048 and "gzip" in req.headers.get("Accept-Encoding", "").lower():
            raw = gzip.compress(raw, compresslevel=4)
            headers["Content-Encoding"] = "gzip"
        return web.Response(
            status=status,
            body=raw,
            content_type="application/json",
            charset="utf-8",
            headers=headers,
        )

    async def handle_index(req: web.Request) -> web.StreamResponse:
        await orch.ensure_active_track_ready(timeout=0.35)
        prefix, suffix = _get_index_template_parts()
        boot_obj = orch.build_instant_boot_payload()
        boot_json = (
            json.dumps(boot_obj, ensure_ascii=False, separators=(",", ":"))
            .replace("<", "\\u003c")
            .replace("\u2028", "\\u2028")
            .replace("\u2029", "\\u2029")
        )
        boot_tag = f"<script>window.__PARTY_BOOT__={boot_json};</script>"
        raw_html = (prefix + boot_tag + suffix).encode("utf-8")
        headers: dict[str, str] = {
            "Cache-Control": "no-cache",
            "Vary": "Accept-Encoding",
        }
        if "gzip" in req.headers.get("Accept-Encoding", "").lower():
            raw_html = gzip.compress(raw_html, compresslevel=4)
            headers["Content-Encoding"] = "gzip"
        return web.Response(
            body=raw_html,
            content_type="text/html",
            charset="utf-8",
            headers=headers,
        )

    async def handle_service_worker(_req: web.Request) -> web.Response:
        return web.Response(
            text=SERVICE_WORKER_JS,
            content_type="application/javascript",
            charset="utf-8",
            headers={
                "Cache-Control": "no-cache",
                "Service-Worker-Allowed": "/",
            },
        )

    async def handle_cover_img(req: web.Request) -> web.Response:
        img_id = req.match_info.get("img_id", "").strip().lower()
        if not re.fullmatch(r"[0-9a-f]{20,40}", img_id):
            return web.Response(status=400, text="invalid image id")

        etag = f'"{img_id}"'
        cache_hdrs = {
            "Cache-Control": "public, max-age=604800, immutable",
            "ETag": etag,
        }
        inm = req.headers.get("If-None-Match", "")
        if inm and (etag in inm or inm.strip() == "*") and orch.img_cache.is_cached_fast(img_id):
            return web.Response(status=304, headers=cache_hdrs)

        ram_hit = orch.img_cache.get_ram_sync(img_id)
        if ram_hit is not None:
            ctype, body = ram_hit
            return web.Response(body=body, content_type=ctype, headers=cache_hdrs)

        raw_u = req.query.get("u", "").strip()
        fetched = await orch.img_cache.fetch_and_cache(img_id, raw_u)
        if fetched is not None:
            ctype, body = fetched
            return web.Response(body=body, content_type=ctype, headers=cache_hdrs)

        fallback_u = raw_u or orch.img_cache.lookup_url(img_id)
        if fallback_u and orch.img_cache.is_allowed_url(fallback_u):
            return web.Response(
                status=302,
                headers={
                    "Location": fallback_u,
                    "Cache-Control": "no-store",
                },
            )
        return web.Response(status=404, text="cover not found")

    async def handle_ws(req: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=25)
        await ws.prepare(req)
        orch.ws_clients.add(ws)
        await orch.ensure_active_track_ready(timeout=0.9)
        await ws.send_str(json.dumps(orch.snapshot_payload(), ensure_ascii=False))
        try:
            async for _ in ws:
                pass
        finally:
            orch.ws_clients.discard(ws)
        return ws

    async def handle_snapshot(req: web.Request) -> web.Response:
        await orch.refresh_status()
        await orch.ensure_active_track_ready(timeout=0.9)
        return json_fast_response(req, orch.snapshot_payload())

    async def handle_ping(_req: web.Request) -> web.Response:
        return web.json_response(
            {"ok": True, "app": "party-room", "ts": int(time.time())},
            headers={"Cache-Control": "no-store"},
        )

    async def handle_qrcode(_req: web.Request) -> web.Response:
        url = orch.get_smart_qr_url(include_secret=True)
        qr = qrcode.QRCode(box_size=8, border=2)
        qr.add_data(url)
        qr.make(fit=True)
        img = qr.make_image(image_factory=qrcode.image.svg.SvgPathImage)
        buf = io.BytesIO()
        img.save(buf)
        return web.Response(
            body=buf.getvalue(),
            content_type="image/svg+xml",
            headers={"Cache-Control": "no-store"},
        )

    async def handle_network_get(_req: web.Request) -> web.Response:
        await asyncio.to_thread(orch.net.apply_routing_and_proxy_sync)
        return web.json_response(orch.net.status_dict())

    async def handle_network_save(req: web.Request) -> web.Response:
        body = await req.json()
        # Preserve existing password if UI sends masked placeholder
        if body.get("proxy_pass") == "******":
            body["proxy_pass"] = orch.net.config.get("proxy_pass", "")
        try:
            orch.net.update(body)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

        await asyncio.to_thread(orch.net.apply_routing_and_proxy_sync)
        orch._home_cache.clear()
        await orch.bridge.on_paused_or_stopped()
        ready = await orch.restart_librespot_and_wait(timeout=6.0)
        if orch.soloist.is_configured:
            await orch.soloist.restart_daemon()
        await orch.probe_and_update_net_health(broadcast=False)
        await orch.bridge.probe_speaker_health(broadcast=False, auto_resume_if_wanted=False, force=True)
        await orch.broadcast_bridge_state()
        resp = orch.net.status_dict()
        resp["net_health"] = orch._net_health
        resp["ok"] = True
        resp["ready"] = ready
        return web.json_response(resp)

    async def handle_network_test(req: web.Request) -> web.Response:
        raw = await req.read()
        body = json.loads(raw) if raw else None
        if isinstance(body, dict) and body.get("proxy_pass") == "******":
            body["proxy_pass"] = orch.net.config.get("proxy_pass", "")
        try:
            res = await orch.test_connectivity(body if isinstance(body, dict) else None)
            if body is None or body == orch.net.config:
                asyncio.create_task(orch.probe_and_update_net_health(broadcast=True))
            return web.json_response(res)
        except Exception as e:
            return web.json_response({"ok": False, "error": str(e)}, status=400)

    async def handle_favicon(_req: web.Request) -> web.Response:
        ico = await asyncio.to_thread(build_favicon_ico)
        return web.Response(
            body=ico,
            content_type="image/x-icon",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def handle_favicon_svg(_req: web.Request) -> web.Response:
        return web.Response(
            text=BRAND_LOGO_A_SVG,
            content_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def handle_favicon_32_png(_req: web.Request) -> web.Response:
        png = await asyncio.to_thread(build_logo_a_png, 32, opaque_corners=False)
        return web.Response(
            body=png,
            content_type="image/png",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def handle_apple_touch_icon_svg(_req: web.Request) -> web.Response:
        return web.Response(
            text=APPLE_TOUCH_ICON_SVG,
            content_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def handle_apple_touch_icon_png(_req: web.Request) -> web.Response:
        png = await asyncio.to_thread(build_apple_touch_icon_png, 180)
        return web.Response(
            body=png,
            content_type="image/png",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    async def handle_manifest(_req: web.Request) -> web.Response:
        manifest = {
            "id": "/",
            "name": "579's Jam",
            "short_name": "579's Jam",
            "description": "局域网免登录无损点歌与实时共享队列",
            "lang": "zh-CN",
            "start_url": "/",
            "scope": "/",
            "display": "standalone",
            "orientation": "portrait",
            "background_color": "#000000",
            "theme_color": "#000000",
            "categories": ["music", "entertainment"],
            "icons": [
                {
                    "src": "/favicon.svg?v=a2",
                    "sizes": "any",
                    "type": "image/svg+xml",
                    "purpose": "any",
                },
                {
                    "src": "/apple-touch-icon.png?v=a2",
                    "sizes": "180x180",
                    "type": "image/png",
                    "purpose": "any",
                },
            ],
        }
        return web.Response(
            text=json.dumps(manifest, ensure_ascii=False, indent=2),
            content_type="application/manifest+json",
            charset="utf-8",
            headers={"Cache-Control": "no-cache"},
        )

    async def handle_home(req: web.Request) -> web.Response:
        facet = req.query.get("facet", "")
        force = req.query.get("refresh", "") in ("1", "true")
        try:
            data = await orch.fetch_spotify_home(facet=facet, force_refresh=force)
            return json_fast_response(req, data)
        except Exception as e:
            log.exception("Failed fetching Pathfinder home feed")
            return web.json_response({"error": f"获取 Spotify 首页推荐失败: {e}"}, status=502)

    async def handle_soloist_get(_req: web.Request) -> web.Response:
        return web.json_response(orch.soloist.info_dict())

    async def handle_soloist_setup(req: web.Request) -> web.Response:
        body = await req.json()
        try:
            info = await orch.soloist.configure_and_start(
                api_key=str(body.get("api_key") or ""),
                consent=bool(body.get("consent", False)),
            )
            await orch.broadcast_bridge_state()
            return web.json_response({"ok": True, "soloist": info})
        except Exception as e:
            return web.json_response({"ok": False, "error": str(e)}, status=400)

    async def handle_quality(req: web.Request) -> web.Response:
        body = await req.json()
        want_flac = bool(body.get("flac_enabled", True))
        async with orch._quality_lock:
            if want_flac == orch.soloist.flac_enabled:
                return web.json_response({
                    "ok": True,
                    "flac_enabled": orch.soloist.flac_enabled,
                    "ready": True,
                    "resumed": False,
                })
            was_playing = orch.soloist.playback_status in ("playing", "buffering") and orch.soloist.is_active
            prev_uri = str((orch.soloist.current_track or {}).get("uri") or "")
            prev_pos = orch.soloist.current_position_ms()
            prev_rep_track = orch.soloist.repeat_track

            if prev_uri and orch._is_multi_track_context(orch.soloist.context_uri) and not orch._in_custom_detour:
                async with orch._state_lock:
                    await orch._enter_detour_if_needed(target_uri=prev_uri)
                    orch._detour_track_source = "context"

            await orch.bridge.on_paused_or_stopped()
            await orch.soloist.set_flac_quality(want_flac)

            resumed = False
            if was_playing and prev_uri:
                for _ in range(40):
                    if orch.soloist.ws_ready_and_authed:
                        break
                    await asyncio.sleep(0.15)
                if orch.soloist.info_dict()["ws_connected"]:
                    with contextlib.suppress(Exception):
                        async with orch._state_lock:
                            await orch._play_single_in_detour(prev_uri)
                            if prev_rep_track:
                                await orch.soloist.cmd_repeat_mode("track")
                        if prev_pos > 1500:
                            await asyncio.sleep(0.38)
                            await orch.soloist.cmd_seek(prev_pos)
                        resumed = True

            await orch.broadcast_bridge_state()
            return web.json_response({
                "ok": True,
                "flac_enabled": orch.soloist.flac_enabled,
                "ready": True,
                "resumed": resumed,
            })

    async def handle_reauth(req: web.Request) -> web.Response:
        raw = await req.read()
        body = json.loads(raw) if raw else {}
        if orch._catalog_username and not body.get("force"):
            return web.json_response(orch.snapshot_payload())
        await orch.restart_librespot_and_wait(timeout=4.0, force_pairing=bool(body.get('force')))
        return web.json_response(orch.snapshot_payload())

    async def handle_volume(req: web.Request) -> web.Response:
        body = await req.json()
        vol = max(0, min(100, int(body.get("volume", orch.bridge.volume))))
        await orch.bridge.set_volume(vol)
        return web.json_response({"ok": True, "volume": vol})

    async def handle_speaker_reconnect(_req: web.Request) -> web.Response:
        ok = await orch.bridge.probe_speaker_health(
            broadcast=True,
            auto_resume_if_wanted=True,
            force=True,
        )
        return web.json_response({
            "ok": True,
            "speaker_online": ok,
            "speaker_ms": orch.bridge.speaker_ms,
            "speaker_link": orch.bridge.speaker_link,
            "jbl_ip": orch.bridge.jbl_ip,
            "state": orch.bridge.state,
            "last_error": orch.bridge.last_error,
        })

    async def handle_player_queue(req: web.Request) -> web.Response:
        orch._ensure_metadata_backfill_scheduled()
        q = orch.img_cache.rewrite_payload(orch.get_combined_queue())
        return json_fast_response(req, q)

    async def handle_queue_add(req: web.Request) -> web.Response:
        body = await req.json()
        try:
            q, action = await orch.queue_add(
                str(body.get("uri") or ""),
                body.get("track") if isinstance(body.get("track"), dict) else None,
                position=str(body.get("position") or "end"),
                toggle=bool(body.get("toggle", False)),
                intent=str(body.get("intent") or ""),
            )
            return json_fast_response(
                req,
                {
                    "ok": True,
                    "action": action,
                    "started_immediately": action == "started",
                    "queue": orch.img_cache.rewrite_payload(q),
                },
            )
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

    async def handle_queue_remove(req: web.Request) -> web.Response:
        body = await req.json()
        q = await orch.queue_remove(str(body.get("qid") or ""), str(body.get("uri") or ""))
        return json_fast_response(req, {"ok": True, "queue": orch.img_cache.rewrite_payload(q)})

    async def handle_queue_reorder(req: web.Request) -> web.Response:
        body = await req.json()
        q = await orch.queue_reorder(
            int(body.get("from_index", -1)),
            int(body.get("to_index", -1)),
            qid=str(body.get("qid") or ""),
            uri=str(body.get("uri") or ""),
        )
        return json_fast_response(req, {"ok": True, "queue": orch.img_cache.rewrite_payload(q)})

    async def handle_queue_clear(req: web.Request) -> web.Response:
        raw = await req.read()
        body = json.loads(raw) if raw else {}
        q = await orch.queue_clear(str(body.get("scope") or "all"))
        return json_fast_response(req, {"ok": True, "queue": orch.img_cache.rewrite_payload(q)})

    async def handle_queue_jump(req: web.Request) -> web.Response:
        body = await req.json()
        try:
            await orch.queue_jump(str(body.get("qid") or ""), str(body.get("uri") or ""))
            return json_fast_response(
                req, {"ok": True, "queue": orch.img_cache.rewrite_payload(orch.get_combined_queue())}
            )
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

    async def handle_wifi_share_get(req: web.Request) -> web.Response:
        want_edit = req.query.get("edit", "") in ("1", "true")
        return web.json_response(orch.get_wifi_share_public(include_secret=want_edit))

    async def handle_wifi_share_post(req: web.Request) -> web.Response:
        body = await req.json()
        res = orch.save_wifi_share_config(body if isinstance(body, dict) else {})
        await orch.broadcast_bridge_state()
        return web.json_response({"ok": True, "wifi_share": res})

    async def handle_wifi_qrcode_svg(_req: web.Request) -> web.Response:
        payload = orch.build_wifi_qr_payload()
        if not payload:
            return web.Response(status=404, text="Wi-Fi SSID not configured")
        qr = qrcode.QRCode(box_size=8, border=2)
        qr.add_data(payload)
        qr.make(fit=True)
        img = qr.make_image(image_factory=qrcode.image.svg.SvgPathImage)
        buf = io.BytesIO()
        img.save(buf)
        return web.Response(
            body=buf.getvalue(),
            content_type="image/svg+xml",
            headers={"Cache-Control": "no-store"},
        )

    async def handle_player_cmd(req: web.Request) -> web.Response:
        cmd = req.match_info["cmd"]
        raw = await req.read()
        body = json.loads(raw) if raw else {}
        if cmd == "add_to_queue":
            try:
                await orch.queue_add(
                    str(body.get("uri") or ""),
                    body.get("track") if isinstance(body.get("track"), dict) else None,
                    position=str(body.get("position") or "end"),
                )
                return web.Response(status=204)
            except Exception as e:
                return web.json_response({"error": str(e)}, status=400)
        if cmd == "volume":
            vol = max(0, min(100, int(body.get("volume", orch.bridge.volume))))
            await orch.bridge.set_volume(vol)
            return web.Response(status=204)
        if not orch.soloist.is_configured:
            return web.json_response(
                {"error": "请先在页面上方填入你的 Spotify Soloist 官方 API Key 完成播放引擎激活"},
                status=400,
            )
        try:
            if cmd == "play":
                await orch.player_play(
                    uri=str(body.get("uri") or ""),
                    skip_to_uri=str(body.get("skip_to_uri") or ""),
                    shuffle=bool(body.get("shuffle", False)),
                )
            elif cmd == "playpause":
                await orch.player_playpause()
            elif cmd in ("pause", "stop"):
                await orch.soloist.cmd_pause()
            elif cmd == "next":
                await orch.player_next(
                    target_uri=str(body.get("uri") or ""),
                    expected_from_uri=str(body.get("expected_from_uri") or ""),
                )
            elif cmd == "prev":
                await orch.player_prev()
            elif cmd == "seek":
                await orch.soloist.cmd_seek(int(body.get("position") or 0))
            elif cmd == "shuffle_context":
                await orch.set_shuffle_mode(bool(body.get("shuffle_context", False)))
            elif cmd == "repeat_mode":
                try:
                    await orch.set_repeat_mode(str(body.get("mode") or "off"))
                except ValueError as ve:
                    return web.json_response({"error": str(ve)}, status=400)
            elif cmd == "repeat_context":
                await orch.set_repeat_mode("context" if body.get("repeat_context", False) else "off")
            elif cmd == "repeat_track":
                await orch.set_repeat_mode("track" if body.get("repeat_track", False) else "off")
            else:
                return web.json_response({"error": f"未知播放指令: {cmd}"}, status=404)
            await orch.broadcast_bridge_state()
            return web.Response(status=204)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=503)

    async def handle_context_tracks_ready(req: web.Request) -> web.Response:
        """Resolve context tracks directly from official Spotify spclient (0 sidecar daemon)."""
        uri = req.query.get("uri", "").strip()
        if not uri:
            return web.json_response({"error": "missing uri"}, status=400)
        try:
            data = await orch.catalog.fetch_context_tracks(uri)
            return json_fast_response(req, orch.img_cache.rewrite_payload(data))
        except Exception as e:
            log.warning("Direct context_tracks failed for %s: %s", uri, e)
            return web.json_response({"error": str(e)}, status=502)

    async def handle_lyrics(req: web.Request) -> web.Response:
        uri = req.query.get("uri", "").strip()
        name = req.query.get("name", "").strip()
        artist = req.query.get("artist", "").strip()
        album = req.query.get("album", "").strip()
        dur_raw = req.query.get("duration", "0").strip()
        dur_ms = int(dur_raw) if dur_raw.isdigit() else 0

        cur = orch.soloist.current_track
        if isinstance(cur, dict) and ((not uri and not name) or (uri and cur.get("uri") == uri)):
            uri = uri or str(cur.get("uri") or "")
            if not name:
                name = str(cur.get("name") or "")
            if not artist and cur.get("artist_names"):
                artist = ", ".join(str(a) for a in cur["artist_names"] if a)
            if not album:
                album = str(cur.get("album_name") or "")
            if dur_ms <= 0:
                dur_ms = int(cur.get("duration") or 0)

        try:
            res = await orch.catalog.fetch_track_lyrics(
                uri=uri,
                name=name,
                artist=artist,
                album=album,
                duration_ms=dur_ms,
            )
            return web.json_response(res)
        except Exception as e:
            log.warning("Lyrics lookup failed for %s (%s): %s", uri, name, e)
            return web.json_response(
                {"uri": uri, "available": False, "synced": False, "instrumental": False, "lines": [], "error": str(e)}
            )

    async def handle_direct_search(req: web.Request) -> web.Response:
        kind = req.match_info["kind"].strip().lower()
        q = req.query.get("q", "").strip()
        limit = int(req.query.get("limit", "10") or 10)
        offset = int(req.query.get("offset", "0") or 0)
        try:
            if kind == "all":
                res = await orch.catalog.search_all(q, limit=limit)
            else:
                res = await orch.catalog.search_typed(kind, q, limit=limit, offset=offset)
            return json_fast_response(req, orch.img_cache.rewrite_payload(res))
        except Exception as e:
            log.warning("Direct search (%s, %r) failed: %s", kind, q, e)
            return web.json_response({"error": str(e)}, status=502)

    async def handle_proxy_get(req: web.Request) -> web.Response:
        sub = "/" + req.match_info["subpath"]
        return await orch.proxy_librespot("GET", sub, params=dict(req.query))

    async def handle_proxy_post(req: web.Request) -> web.Response:
        sub = "/" + req.match_info["subpath"]
        raw = await req.read()
        payload = json.loads(raw) if raw else None
        resp = await orch.proxy_librespot("POST", sub, json_body=payload)
        asyncio.create_task(orch.refresh_status())
        return resp

    app.router.add_get("/", handle_index)
    app.router.add_get("/sw.js", handle_service_worker)
    app.router.add_get("/img/{img_id}", handle_cover_img)
    app.router.add_get("/favicon.ico", handle_favicon)
    app.router.add_get("/favicon.svg", handle_favicon_svg)
    app.router.add_get("/favicon-32x32.png", handle_favicon_32_png)
    app.router.add_get("/manifest.webmanifest", handle_manifest)
    app.router.add_get("/apple-touch-icon.svg", handle_apple_touch_icon_svg)
    app.router.add_get("/apple-touch-icon.png", handle_apple_touch_icon_png)
    app.router.add_get("/apple-touch-icon-precomposed.png", handle_apple_touch_icon_png)
    app.router.add_get("/ws", handle_ws)
    app.router.add_get("/api/ping", handle_ping)
    app.router.add_get("/api/snapshot", handle_snapshot)
    app.router.add_get("/api/home", handle_home)
    app.router.add_get("/api/qrcode.svg", handle_qrcode)
    app.router.add_get("/api/wifi_share", handle_wifi_share_get)
    app.router.add_post("/api/wifi_share", handle_wifi_share_post)
    app.router.add_get("/api/wifi_qrcode.svg", handle_wifi_qrcode_svg)
    app.router.add_post("/api/queue/add", handle_queue_add)
    app.router.add_post("/api/queue/remove", handle_queue_remove)
    app.router.add_post("/api/queue/reorder", handle_queue_reorder)
    app.router.add_post("/api/queue/clear", handle_queue_clear)
    app.router.add_post("/api/queue/jump", handle_queue_jump)
    app.router.add_get("/api/network", handle_network_get)
    app.router.add_post("/api/network", handle_network_save)
    app.router.add_post("/api/network/test", handle_network_test)
    app.router.add_get("/api/soloist", handle_soloist_get)
    app.router.add_post("/api/soloist/setup", handle_soloist_setup)
    app.router.add_post("/api/quality", handle_quality)
    app.router.add_post("/api/reauth", handle_reauth)
    app.router.add_post("/api/volume", handle_volume)
    app.router.add_post("/api/speaker/reconnect", handle_speaker_reconnect)
    app.router.add_get("/api/context_tracks", handle_context_tracks_ready)
    app.router.add_get("/api/lyrics", handle_lyrics)
    app.router.add_get("/api/ls/player/queue", handle_player_queue)
    app.router.add_post("/api/ls/player/{cmd}", handle_player_cmd)
    app.router.add_get("/api/ls/search/{kind}", handle_direct_search)
    app.router.add_get("/api/ls/{subpath:.+}", handle_proxy_get)
    app.router.add_post("/api/ls/{subpath:.+}", handle_proxy_post)

    async def on_startup(_app: web.Application) -> None:
        await orch.start()

    async def on_cleanup(_app: web.Application) -> None:
        await orch.stop()

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


async def _run_server() -> None:
    orch = Orchestrator()
    app = create_app(orch)
    runner = web.AppRunner(app, access_log=None, keepalive_timeout=75.0)
    await runner.setup()

    sites: list[web.TCPSite] = []
    if WEB_ENABLE_PORT_80 and WEB_PORT != 80:
        try:
            site80 = web.TCPSite(runner, WEB_HOST, 80)
            await site80.start()
            orch.net.port_80_bound = True
            sites.append(site80)
            log.info("Bound port 80 for zero-port LAN access (%s)", orch.get_share_url())
        except Exception as e:
            log.warning("Could not bind port 80 (%s); continuing on port %d", e, WEB_PORT)

    site_main = web.TCPSite(runner, WEB_HOST, WEB_PORT)
    await site_main.start()
    if WEB_PORT == 80:
        orch.net.port_80_bound = True
    sites.append(site_main)

    ssl_ctx = await orch.tls.ensure_certificate_ready()
    if ssl_ctx is not None:
        try:
            site443 = web.TCPSite(runner, WEB_HOST, 443, ssl_context=ssl_ctx)
            await site443.start()
            orch.https_bound = True
            orch.tls.start_auto_renewal()
            sites.append(site443)
            log.info("Bound port 443 HTTPS for %s (12h auto-renew active)", orch.get_share_url())
        except Exception as e:
            log.warning("Could not bind port 443 HTTPS (%s)", e)

    log.info("JBL Shared Spotify Web Controller ready at %s (and :%d)", orch.get_share_url(), WEB_PORT)
    stop_ev = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_ev.set)
    await stop_ev.wait()
    await runner.cleanup()


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_run_server())


if __name__ == "__main__":
    main()
