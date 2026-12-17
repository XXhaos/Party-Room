#!/usr/bin/env python3
"""
Pure-Python Headless Spotify Catalog, Login5 & Pathfinder Client.

Eliminates the 24/7 `go-librespot` daemon (`JBL Catalog Sidecar`) completely when
permanent `stored_credentials` already exist in `state.json`:
  - Mints & caches `ClientToken` + `Login5` OAuth bearer tokens directly over HTTPS
    (with SHA-1 Hashcash challenge solver) without opening any `dealer.spotify.com`
    or `connect-state` session — so NO extra device EVER appears in Spotify Connect!
  - Implements Search (`tracks`, `albums`, `artists`, `playlists`), Context Tracks
    (`playlist`, `album`, `artist`, `collection` Liked Songs, single `track`/`episode`),
    and Liked Songs (`contains` & `write`) directly against Spotify `Pathfinder` and
    `spclient.wg.spotify.com`.
"""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict
import contextlib
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any, Callable
import urllib.parse

import aiohttp
try:
    from aiohttp_socks import ProxyConnector
except ImportError:
    ProxyConnector = None  # type: ignore[assignment]

log = logging.getLogger("jbl-catalog")

CLIENT_ID_HEX = "65b708073fc0480ea92a077233ca87bd"
SPOTIFY_LIKE_UA = "Spotify/127700358 Linux/0 (go-librespot/0.10.8)"
GO_LIBRESPOT_UA = "go-librespot/0.10.8 Go/go1.24"
PATHFINDER_URL = "https://api-partner.spotify.com/pathfinder/v2/query"
SPCLIENT_BASE = "https://spclient.wg.spotify.com"
COLLECTION_MIME = "application/vnd.collection-v2.spotify.proto"

SEARCH_OPS: dict[str, tuple[str, str]] = {
    "tracks": ("searchTracks", "b02683192a98dde7966b5e6655a79eeb62713eab703eda9902c932818dd52751"),
    "albums": ("searchAlbums", "202cb3305e31e5a0767ba7925f28bd728cf8f8b0217e6da43909056071cd70e9"),
    "artists": ("searchArtists", "7bf95d754fdbe32c8b161fbbe54d1ae50974900df4dce4c8f1afcbcad153224d"),
    "playlists": ("searchPlaylists", "d520014e748f9ea44f7707d8df1819867ac1205e8b7f3e28f22fe5fc858921b1"),
}

_B62_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
_B62_INDEX = {ch: idx for idx, ch in enumerate(_B62_ALPHABET)}
_OPAQUE_UID_RE = re.compile(r"^(?:[0-9]{8,}|(?:21|31)[a-z0-9]{20,})$", re.IGNORECASE)
_TRACK_URI_RE = re.compile(r"spotify:track:[A-Za-z0-9]{22}")


def b62_to_hex(b62: str) -> str:
    n = 0
    for ch in b62.strip():
        n = n * 62 + _B62_INDEX[ch]
    return f"{n:032x}"


def hex_to_b62(hex_gid: str) -> str:
    n = int(hex_gid.strip(), 16)
    chars: list[str] = []
    for _ in range(22):
        n, rem = divmod(n, 62)
        chars.append(_B62_ALPHABET[rem])
    return "".join(reversed(chars))


# ============ MINIMAL ZERO-DEPENDENCY PROTOBUF WIRE CODEC ============
def _pb_varint(n: int) -> bytes:
    if n < 0:
        n &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _pb_tag(field_no: int, wire_type: int) -> bytes:
    return _pb_varint((field_no << 3) | wire_type)


def _pb_int(field_no: int, val: int) -> bytes:
    return _pb_tag(field_no, 0) + _pb_varint(val)


def _pb_bytes(field_no: int, data: bytes) -> bytes:
    return _pb_tag(field_no, 2) + _pb_varint(len(data)) + data


def _pb_str(field_no: int, text: str) -> bytes:
    return _pb_bytes(field_no, text.encode("utf-8"))


def _pb_parse(buf: bytes) -> dict[int, list[Any]]:
    res: dict[int, list[Any]] = {}
    i = 0
    n = len(buf)
    while i < n:
        shift = 0
        tag = 0
        while True:
            b = buf[i]
            i += 1
            tag |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        fno, wt = tag >> 3, tag & 7
        if wt == 0:
            shift = 0
            val = 0
            while True:
                b = buf[i]
                i += 1
                val |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            res.setdefault(fno, []).append(val)
        elif wt == 2:
            shift = 0
            ln = 0
            while True:
                b = buf[i]
                i += 1
                ln |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            res.setdefault(fno, []).append(buf[i : i + ln])
            i += ln
        elif wt == 5:
            res.setdefault(fno, []).append(buf[i : i + 4])
            i += 4
        elif wt == 1:
            res.setdefault(fno, []).append(buf[i : i + 8])
            i += 8
        else:
            raise ValueError(f"Unsupported protobuf wire type: {wt}")
    return res


def _pb_unpack_varints(buf: bytes) -> list[int]:
    out: list[int] = []
    i = 0
    n = len(buf)
    while i < n:
        shift = 0
        val = 0
        while True:
            b = buf[i]
            i += 1
            val |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        out.append(val)
    return out


# ============ LOGIN5 HASHCASH SOLVER ============
def _check_hashcash(digest: bytes, length: int) -> bool:
    idx = len(digest) - 1
    while idx >= 0:
        b = digest[idx]
        zeros = 8 if b == 0 else ((b & -b).bit_length() - 1)
        if zeros >= length:
            return True
        if zeros < 8:
            return False
        length -= 8
        idx -= 1
    return False


def _inc_be8(buf: bytearray, offset: int) -> None:
    for i in range(offset + 7, offset - 1, -1):
        buf[i] = (buf[i] + 1) & 0xFF
        if buf[i] != 0:
            break


def _solve_hashcash(login_ctx: bytes, prefix: bytes, length: int) -> tuple[bytes, int]:
    t0 = time.monotonic()
    ctx_sum = hashlib.sha1(login_ctx).digest()
    suffix = bytearray(16)
    suffix[0:8] = ctx_sum[12:20]
    while True:
        h = hashlib.sha1(prefix + suffix).digest()
        if _check_hashcash(h, length):
            elapsed_ns = max(1, int((time.monotonic() - t0) * 1_000_000_000))
            return bytes(suffix), elapsed_ns
        _inc_be8(suffix, 0)
        _inc_be8(suffix, 8)


def _pick_best_image(sources: list[dict[str, Any]] | None, want_width: int = 300) -> str:
    if not isinstance(sources, list) or not sources:
        return ""
    best_url = ""
    best_diff = 10**9
    best_w = -1
    for src in sources:
        if not isinstance(src, dict):
            continue
        url = str(src.get("url") or "").strip()
        if not url:
            continue
        w = src.get("width")
        if isinstance(w, int) and w > 0:
            diff = abs(w - want_width)
            if diff < best_diff or (diff == best_diff and w > best_w):
                best_diff = diff
                best_w = w
                best_url = url
        elif not best_url:
            best_url = url
    return best_url


def _pick_cover_group_url(cover_group: dict[str, Any] | None) -> str:
    if not isinstance(cover_group, dict):
        return ""
    imgs = cover_group.get("image")
    if not isinstance(imgs, list) or not imgs:
        return ""
    chosen_fid = ""
    for pref in ("LARGE", "DEFAULT", "SMALL"):
        for im in imgs:
            if isinstance(im, dict) and im.get("size") == pref and im.get("file_id"):
                chosen_fid = str(im["file_id"])
                break
        if chosen_fid:
            break
    if not chosen_fid:
        for im in imgs:
            if isinstance(im, dict) and im.get("file_id"):
                chosen_fid = str(im["file_id"])
                break
    return f"https://i.scdn.co/image/{chosen_fid}" if chosen_fid else ""


class SpotifyCatalogClient:
    """Headless pure-Python Spotify catalog client (0 Spotify Connect device footprint)."""

    def __init__(
        self,
        state_file: Path,
        bak_file: Path,
        cache_file: Path,
        get_proxy_cb: Callable[[], str | None],
        on_proxy_error_cb: Callable[[], None] | None = None,
    ) -> None:
        self.state_file = state_file
        self.bak_file = bak_file
        self.cache_file = cache_file
        self._get_proxy = get_proxy_cb
        self._on_proxy_error = on_proxy_error_cb
        self._last_proxy_err_mono: float = 0.0

        self._auth_lock = asyncio.Lock()
        self._client_token: str = ""
        self._client_token_exp: float = 0.0
        self._access_token: str = ""
        self._access_token_exp: float = 0.0

        self._session: aiohttp.ClientSession | None = None
        self._session_proxy: str | None = "__uninit__"

        self._track_lru: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._search_lru: OrderedDict[tuple[str, str, int, int], tuple[float, dict[str, Any]]] = OrderedDict()
        self._context_lru: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
        self._lyrics_lru: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._lyrics_miss_ts: dict[str, float] = {}
        self.lyrics_cache_file: Path = cache_file.parent / "lyrics_cache.json"
        self._lyrics_dirty: bool = False
        self._lru_dirty: bool = False
        self._purged_sidecar_ids: set[str] = set()
        self._load_track_cache()
        self._load_lyrics_cache()

    def _load_lyrics_cache(self) -> None:
        if not self.lyrics_cache_file.exists():
            return
        with contextlib.suppress(Exception):
            raw = json.loads(self.lyrics_cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in list(raw.items())[-1000:]:
                    if isinstance(v, dict) and v.get("available"):
                        self._lyrics_lru[k] = v

    def flush_lyrics_cache_sync(self) -> None:
        if not self._lyrics_dirty:
            return
        self._lyrics_dirty = False
        with contextlib.suppress(Exception):
            self.lyrics_cache_file.parent.mkdir(parents=True, exist_ok=True)
            items = dict(list(self._lyrics_lru.items())[-1000:])
            tmp = self.lyrics_cache_file.with_suffix(".json.tmp")
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, json.dumps(items, ensure_ascii=False).encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.lyrics_cache_file)

    def _load_track_cache(self) -> None:
        if not self.cache_file.exists():
            return
        with contextlib.suppress(Exception):
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in list(raw.items())[-5000:]:
                    if isinstance(v, dict) and v.get("name"):
                        self._track_lru[k] = v

    def flush_track_cache_sync(self) -> None:
        if not self._lru_dirty:
            return
        self._lru_dirty = False
        with contextlib.suppress(Exception):
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            items = dict(list(self._track_lru.items())[-5000:])
            tmp = self.cache_file.with_suffix(".json.tmp")
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, json.dumps(items, ensure_ascii=False).encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.cache_file)

    async def close(self) -> None:
        self.flush_track_cache_sync()
        self.flush_lyrics_cache_sync()
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    def invalidate_tokens(self) -> None:
        self._access_token = ""
        self._access_token_exp = 0.0
        self._client_token = ""
        self._client_token_exp = 0.0

    def read_stored_credentials(self) -> tuple[str, str, bytes] | None:
        """Return (device_id, username, raw_cred_bytes) from state.json or None."""
        for candidate in (self.state_file, self.bak_file):
            if not candidate.exists():
                continue
            with contextlib.suppress(Exception):
                obj = json.loads(candidate.read_text(encoding="utf-8"))
                if not isinstance(obj, dict):
                    continue
                dev_id = str(obj.get("device_id") or "").strip()
                creds = obj.get("credentials")
                if not isinstance(creds, dict):
                    continue
                uid = str(creds.get("username") or "").strip()
                b64_data = str(creds.get("data") or "").strip()
                if dev_id and uid and len(b64_data) >= 64:
                    return (dev_id, uid, base64.b64decode(b64_data))
        return None

    def _persist_refreshed_credential(self, uid: str, new_cred: bytes) -> None:
        if not new_cred or len(new_cred) < 32 or not self.state_file.exists():
            return
        with contextlib.suppress(Exception):
            obj = json.loads(self.state_file.read_text(encoding="utf-8"))
            if not isinstance(obj, dict):
                return
            b64_new = base64.b64encode(new_cred).decode("ascii")
            creds = obj.setdefault("credentials", {})
            if creds.get("data") == b64_new:
                return
            creds["username"] = uid
            creds["data"] = b64_new
            raw_out = json.dumps(obj, indent=2).encode("utf-8")
            for target in (self.state_file, self.bak_file):
                tmp = target.with_suffix(target.suffix + ".tmp")
                fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                try:
                    os.write(fd, raw_out)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(tmp, target)

    async def _get_session(self) -> tuple[aiohttp.ClientSession, str | None]:
        eff = self._get_proxy()
        use_socks = bool(eff and eff.startswith("socks") and ProxyConnector is not None)
        key = eff if use_socks else None
        if self._session is None or self._session.closed or self._session_proxy != key:
            if self._session and not self._session.closed:
                with contextlib.suppress(Exception):
                    await self._session.close()
            timeout = aiohttp.ClientTimeout(total=14, sock_connect=6, sock_read=10)
            if use_socks and eff:
                conn = ProxyConnector.from_url(eff, rdns=True, limit=48, keepalive_timeout=90)
                self._session = aiohttp.ClientSession(connector=conn, timeout=timeout)
            else:
                self._session = aiohttp.ClientSession(
                    connector=aiohttp.TCPConnector(limit=48, keepalive_timeout=90, ttl_dns_cache=300),
                    timeout=timeout,
                )
            self._session_proxy = key
        http_proxy = eff if (eff and eff.startswith(("http://", "https://"))) else None
        return self._session, http_proxy

    def _notify_proxy_error(self, exc: BaseException) -> None:
        if self._on_proxy_error is None or not self._get_proxy():
            return
        if not isinstance(exc, (aiohttp.ClientError, asyncio.TimeoutError, OSError)):
            return
        now = time.monotonic()
        if (now - self._last_proxy_err_mono) < 3.0:
            return
        self._last_proxy_err_mono = now
        with contextlib.suppress(Exception):
            self._on_proxy_error()

    async def _ensure_client_token(self, device_id: str, *, force: bool = False) -> str:
        now = time.monotonic()
        if not force and self._client_token and now < self._client_token_exp:
            return self._client_token

        linux_pb = _pb_str(1, "Linux") + _pb_str(2, "6.6.127") + _pb_str(4, "x86_64")
        plat_pb = _pb_bytes(5, linux_pb)
        conn_sdk_pb = _pb_bytes(1, plat_pb) + _pb_str(2, device_id)
        cdata_pb = _pb_str(1, "0.10.8") + _pb_str(2, CLIENT_ID_HEX) + _pb_bytes(3, conn_sdk_pb)
        req_pb = _pb_int(1, 1) + _pb_bytes(2, cdata_pb)

        sess, hp = await self._get_session()
        try:
            async with sess.post(
                "https://clienttoken.spotify.com/v1/clienttoken",
                data=req_pb,
                proxy=hp,
                headers={
                    "Accept": "application/x-protobuf",
                    "Content-Type": "application/x-protobuf",
                    "User-Agent": GO_LIBRESPOT_UA,
                },
            ) as resp:
                body = await resp.read()
                if resp.status != 200:
                    raise RuntimeError(f"clienttoken HTTP {resp.status}")
                parsed = _pb_parse(body)
                if 2 not in parsed:
                    raise RuntimeError("clienttoken returned challenge/empty")
                gt = _pb_parse(parsed[2][0])
                tok = gt[1][0].decode("utf-8")
                refresh_s = int(gt.get(3, [7200])[0] or 7200)
                self._client_token = tok
                self._client_token_exp = time.monotonic() + max(600, min(refresh_s - 120, 7200))
                return tok
        except Exception as exc:
            self._notify_proxy_error(exc)
            raise

    async def get_tokens(self, *, invalidate: bool = False) -> tuple[str, str, str]:
        """Return (username, access_token, client_token) minted directly via pure-Python Login5."""
        creds = self.read_stored_credentials()
        if creds is None:
            return ("", "", "")
        device_id, uid, cred_bytes = creds

        async with self._auth_lock:
            now = time.monotonic()
            if (
                not invalidate
                and self._access_token
                and now < self._access_token_exp
                and self._client_token
                and now < self._client_token_exp
            ):
                return (uid, self._access_token, self._client_token)

            client_token = await self._ensure_client_token(device_id, force=invalidate)
            client_info_pb = _pb_str(1, CLIENT_ID_HEX) + _pb_str(2, device_id)
            stored_cred_pb = _pb_str(1, uid) + _pb_bytes(2, cred_bytes)
            req1 = _pb_bytes(1, client_info_pb) + _pb_bytes(100, stored_cred_pb)
            hdrs = {
                "Accept": "application/x-protobuf",
                "Content-Type": "application/x-protobuf",
                "Client-Token": client_token,
                "User-Agent": SPOTIFY_LIKE_UA,
            }

            sess, hp = await self._get_session()
            try:
                async with sess.post("https://login5.spotify.com/v3/login", data=req1, proxy=hp, headers=hdrs) as r1:
                    b1 = await r1.read()
                    if r1.status != 200:
                        raise RuntimeError(f"Login5 HTTP {r1.status}")
                    m = _pb_parse(b1)

                if 3 in m and 1 not in m:
                    login_ctx = m[5][0]
                    ch_list = _pb_parse(m[3][0]).get(1, [])
                    sols = bytearray()
                    for ch_raw in ch_list:
                        ch_inner = _pb_parse(ch_raw)
                        if 1 not in ch_inner:
                            raise RuntimeError("Unsupported non-hashcash Login5 challenge")
                        hc = _pb_parse(ch_inner[1][0])
                        prefix = hc[1][0]
                        length = int(hc[2][0])
                        suf, ns = await asyncio.to_thread(_solve_hashcash, login_ctx, prefix, length)
                        dur_pb = _pb_int(1, ns // 1_000_000_000) + _pb_int(2, ns % 1_000_000_000)
                        hc_sol = _pb_bytes(1, suf) + _pb_bytes(2, dur_pb)
                        sols += _pb_bytes(1, _pb_bytes(1, hc_sol))
                    req2 = (
                        _pb_bytes(1, client_info_pb)
                        + _pb_bytes(2, login_ctx)
                        + _pb_bytes(3, bytes(sols))
                        + _pb_bytes(100, stored_cred_pb)
                    )
                    async with sess.post("https://login5.spotify.com/v3/login", data=req2, proxy=hp, headers=hdrs) as r2:
                        b2 = await r2.read()
                        if r2.status != 200:
                            raise RuntimeError(f"Login5 challenge HTTP {r2.status}")
                        m = _pb_parse(b2)
            except Exception as exc:
                self._notify_proxy_error(exc)
                raise

            if 1 not in m:
                err_code = m.get(2, [-1])[0]
                raise RuntimeError(f"Login5 error code={err_code}")

            ok = _pb_parse(m[1][0])
            ret_uid = ok[1][0].decode("utf-8") if 1 in ok else uid
            access_token = ok[2][0].decode("utf-8")
            exp_in = int(ok.get(4, [3600])[0] or 3600)
            if 3 in ok and ok[3][0]:
                self._persist_refreshed_credential(ret_uid, ok[3][0])

            self._access_token = access_token
            self._access_token_exp = time.monotonic() + max(300, min(exp_in - 300, 3000))
            log.info("Minted pure-Python Login5 token (0 Connect devices, ttl=%ds)", exp_in)

            if device_id and device_id not in self._purged_sidecar_ids:
                self._purged_sidecar_ids.add(device_id)
                try:
                    del_hdrs = {
                        "Authorization": f"Bearer {access_token}",
                        "Client-Token": client_token,
                        "App-Platform": "Linux",
                        "User-Agent": SPOTIFY_LIKE_UA,
                    }
                    async with sess.delete(
                        f"{SPCLIENT_BASE}/connect-state/v1/devices/{device_id}",
                        headers=del_hdrs,
                        proxy=hp,
                    ) as dr:
                        log.info("Purged stale sidecar connect-state (%s -> HTTP %d)", device_id[:10], dr.status)
                except Exception:
                    pass

            return (ret_uid, access_token, client_token)

    async def _spclient_req(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        data: bytes | None = None,
        json_body: Any = None,
    ) -> tuple[int, bytes]:
        for attempt in range(2):
            _, access_tok, client_tok = await self.get_tokens(invalidate=(attempt > 0))
            if not access_tok:
                raise RuntimeError("Spotify 曲库凭证尚未绑定")
            hdrs = {
                "Authorization": f"Bearer {access_tok}",
                "Client-Token": client_tok,
                "App-Platform": "Linux",
                "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.7",
                "User-Agent": SPOTIFY_LIKE_UA,
            }
            if headers:
                hdrs.update(headers)
            prev_proxy = self._get_proxy()
            sess, hp = await self._get_session()
            try:
                async with sess.request(method, url, headers=hdrs, data=data, json=json_body, proxy=hp) as resp:
                    raw = await resp.read()
                    if resp.status == 401 and attempt == 0:
                        continue
                    return resp.status, raw
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                self._notify_proxy_error(exc)
                if attempt == 0 and prev_proxy:
                    await asyncio.sleep(0.55)
                    if self._get_proxy() != prev_proxy:
                        continue
                raise
        return 401, b""

    # ============ PATHFINDER SEARCH (WITH FAST IN-MEMORY LRU CACHE) ============
    def _search_cache_get(self, key: tuple[str, str, int, int]) -> dict[str, Any] | None:
        hit = self._search_lru.get(key)
        if hit is None:
            return None
        ts, val = hit
        if (time.monotonic() - ts) > 180.0:
            self._search_lru.pop(key, None)
            return None
        self._search_lru.move_to_end(key)
        return val

    def _search_cache_put(self, key: tuple[str, str, int, int], val: dict[str, Any]) -> None:
        self._search_lru[key] = (time.monotonic(), val)
        self._search_lru.move_to_end(key)
        while len(self._search_lru) > 250:
            self._search_lru.popitem(last=False)

    async def search_all(self, query: str, limit: int = 8) -> dict[str, Any]:
        query = query.strip()
        limit = max(1, min(20, int(limit)))
        if not query:
            empty = {"total": 0, "offset": 0, "limit": limit, "items": []}
            return {"tracks": empty, "playlists": empty, "albums": empty, "artists": empty}

        q_norm = query.lower()
        all_key = ("all", q_norm, limit, 0)
        cached_all = self._search_cache_get(all_key)
        if cached_all is not None:
            return cached_all

        async def _safe(k: str) -> dict[str, Any]:
            try:
                return await self.search_typed(k, query, limit=limit, offset=0)
            except Exception:
                return {"total": 0, "offset": 0, "limit": limit, "items": []}

        tr_res, pl_res, al_res, ar_res = await asyncio.gather(
            _safe("tracks"),
            _safe("playlists"),
            _safe("albums"),
            _safe("artists"),
        )
        combined = {
            "tracks": tr_res,
            "playlists": pl_res,
            "albums": al_res,
            "artists": ar_res,
        }
        if any(combined[k]["items"] for k in ("tracks", "playlists", "albums", "artists")):
            self._search_cache_put(all_key, combined)
        return combined

    async def search_typed(self, kind: str, query: str, limit: int = 10, offset: int = 0) -> dict[str, Any]:
        kind = kind.strip().lower()
        if kind not in SEARCH_OPS:
            raise ValueError(f"Unsupported search type: {kind}")
        query = query.strip()
        if not query:
            return {"total": 0, "offset": offset, "limit": limit, "items": []}

        op_name, sha256_hash = SEARCH_OPS[kind]
        limit = max(1, min(50, int(limit)))
        offset = max(0, int(offset))
        cache_key = (kind, query.lower(), limit, offset)
        cached_res = self._search_cache_get(cache_key)
        if cached_res is not None:
            return cached_res
        payload = {
            "variables": {
                "searchTerm": query,
                "offset": offset,
                "limit": limit,
                "numberOfTopResults": 20,
                "includeAudiobooks": True,
                "includePreReleases": False,
                "includeAuthors": True,
                "includeEpisodeContentRatingsV2": True,
            },
            "operationName": op_name,
            "extensions": {"persistedQuery": {"version": 1, "sha256Hash": sha256_hash}},
        }
        st, raw = await self._spclient_req(
            "POST",
            PATHFINDER_URL,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            json_body=payload,
        )
        if st != 200:
            raise RuntimeError(f"Pathfinder {op_name} HTTP {st}")
        doc = json.loads(raw.decode("utf-8"))
        sv2 = ((doc.get("data") or {}).get("searchV2")) or {}

        items_out: list[dict[str, Any]] = []
        total = 0

        if kind == "tracks":
            page = sv2.get("tracksV2") or {}
            total = int(page.get("totalCount") or 0)
            for hit in page.get("items") or []:
                wrapper = (hit or {}).get("item") or {}
                d = wrapper.get("data") or {}
                if d.get("__typename") != "Track" or not d.get("uri"):
                    continue
                alb = d.get("albumOfTrack") or {}
                cover = _pick_best_image(((alb.get("coverArt") or {}).get("sources")), 300)
                artists = [
                    str(((a or {}).get("profile") or {}).get("name") or "").strip()
                    for a in ((d.get("artists") or {}).get("items") or [])
                ]
                artists = [a for a in artists if a]
                dur_ms = int(((d.get("duration") or {}).get("totalMilliseconds")) or 0)
                tr_obj = {
                    "uri": str(d["uri"]),
                    "name": str(d.get("name") or ""),
                    "artist_names": artists,
                    "album_name": str(alb.get("name") or ""),
                    "album_cover_url": cover,
                    "duration": dur_ms,
                }
                self._cache_put_track(tr_obj["uri"], tr_obj)
                items_out.append(tr_obj)

        elif kind == "albums":
            page = sv2.get("albumsV2") or {}
            total = int(page.get("totalCount") or 0)
            for wrapper in page.get("items") or []:
                d = (wrapper or {}).get("data") or {}
                if d.get("__typename") != "Album" or not d.get("uri"):
                    continue
                artists = [
                    str(((a or {}).get("profile") or {}).get("name") or "").strip()
                    for a in ((d.get("artists") or {}).get("items") or [])
                ]
                items_out.append({
                    "uri": str(d["uri"]),
                    "name": str(d.get("name") or ""),
                    "artist_names": [a for a in artists if a],
                    "year": int(((d.get("date") or {}).get("year")) or 0),
                    "image_url": _pick_best_image(((d.get("coverArt") or {}).get("sources")), 300),
                })

        elif kind == "artists":
            page = sv2.get("artists") or {}
            total = int(page.get("totalCount") or 0)
            for wrapper in page.get("items") or []:
                d = (wrapper or {}).get("data") or {}
                if d.get("__typename") != "Artist" or not d.get("uri"):
                    continue
                av = ((d.get("visuals") or {}).get("avatarImage") or {}).get("sources")
                items_out.append({
                    "uri": str(d["uri"]),
                    "name": str(((d.get("profile") or {}).get("name")) or ""),
                    "image_url": _pick_best_image(av, 300),
                })

        elif kind == "playlists":
            page = sv2.get("playlists") or {}
            total = int(page.get("totalCount") or 0)
            for wrapper in page.get("items") or []:
                d = (wrapper or {}).get("data") or {}
                if d.get("__typename") != "Playlist" or not d.get("uri"):
                    continue
                owner_d = ((d.get("ownerV2") or {}).get("data")) or {}
                owner_disp = str(owner_d.get("name") or "").strip()
                owner_uid = str(owner_d.get("username") or "").strip()
                owner_final = owner_disp if (owner_disp and not _OPAQUE_UID_RE.match(owner_disp)) else (
                    "" if _OPAQUE_UID_RE.match(owner_uid) else owner_uid
                )
                img_items = ((d.get("images") or {}).get("items")) or []
                img_sources = (img_items[0] or {}).get("sources") if img_items else None
                items_out.append({
                    "uri": str(d["uri"]),
                    "name": str(d.get("name") or ""),
                    "description": str(d.get("description") or ""),
                    "owner_username": owner_final,
                    "image_url": _pick_best_image(img_sources, 300),
                })

        res_obj = {"total": total, "offset": offset, "limit": limit, "items": items_out}
        self._search_cache_put(cache_key, res_obj)
        if self._lru_dirty:
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop().run_in_executor(None, self.flush_track_cache_sync)
        return res_obj

    # ============ METADATA & CONTEXT TRACKS ============
    @staticmethod
    def _is_placeholder_name(name: str, uri: str = "") -> bool:
        n = name.strip()
        if not n or n in ("加载中...", "未知曲目"):
            return True
        if uri and n == uri.split(":")[-1]:
            return True
        return False

    def _cache_put_track(self, uri: str, meta: dict[str, Any]) -> None:
        name = str(meta.get("name") or "").strip()
        if not uri or self._is_placeholder_name(name, uri):
            return
        clean = {
            "uri": uri,
            "name": name,
            "artist_names": [str(a) for a in (meta.get("artist_names") or []) if str(a).strip()],
            "album_name": str(meta.get("album_name") or ""),
            "album_cover_url": str(meta.get("album_cover_url") or ""),
            "duration": int(meta.get("duration") or 0),
        }
        prev = self._track_lru.get(uri)
        if isinstance(prev, dict):
            if not clean["artist_names"] and prev.get("artist_names"):
                clean["artist_names"] = list(prev["artist_names"])
            if not clean["album_name"] and prev.get("album_name"):
                clean["album_name"] = str(prev["album_name"])
            if not clean["album_cover_url"] and prev.get("album_cover_url"):
                clean["album_cover_url"] = str(prev["album_cover_url"])
            if clean["duration"] <= 0 and int(prev.get("duration") or 0) > 0:
                clean["duration"] = int(prev["duration"])
            if prev == clean:
                self._track_lru.move_to_end(uri)
                return
        self._track_lru[uri] = clean
        self._track_lru.move_to_end(uri)
        while len(self._track_lru) > 5000:
            self._track_lru.popitem(last=False)
        self._lru_dirty = True

    def get_cached_track_sync(self, uri: str) -> dict[str, Any] | None:
        if not uri:
            return None
        cached = self._track_lru.get(uri)
        if cached is not None:
            self._track_lru.move_to_end(uri)
            return dict(cached)
        return None

    def remember_track_sync(self, uri: str, meta: dict[str, Any]) -> None:
        if not uri or not uri.startswith(("spotify:track:", "spotify:episode:")):
            return
        name = str(meta.get("name") or "").strip()
        if self._is_placeholder_name(name, uri):
            return
        if not meta.get("artist_names") and not meta.get("album_cover_url"):
            return
        self._cache_put_track(uri, meta)

    async def fetch_single_track_meta(
        self,
        uri: str,
        *,
        fallback_album_name: str = "",
        fallback_cover_url: str = "",
    ) -> dict[str, Any] | None:
        cached = self._track_lru.get(uri)
        if cached is not None:
            self._track_lru.move_to_end(uri)
            return cached

        parts = uri.split(":")
        if len(parts) != 3 or parts[0] != "spotify" or parts[1] not in ("track", "episode"):
            return None
        kind, b62 = parts[1], parts[2]
        try:
            hex_gid = b62_to_hex(b62)
        except Exception:
            return None

        st, raw = await self._spclient_req(
            "GET",
            f"{SPCLIENT_BASE}/metadata/4/{kind}/{hex_gid}?market=from_token",
            headers={"Accept": "application/json"},
        )
        if st != 200 or not raw:
            return None
        d = json.loads(raw.decode("utf-8"))
        if kind == "track":
            alb = d.get("album") or {}
            cover = _pick_cover_group_url(alb.get("cover_group")) or fallback_cover_url
            artists = [str(a.get("name") or "").strip() for a in (d.get("artist") or []) if isinstance(a, dict)]
            meta = {
                "uri": uri,
                "name": str(d.get("name") or ""),
                "artist_names": [a for a in artists if a],
                "album_name": str(alb.get("name") or fallback_album_name),
                "album_cover_url": cover,
                "duration": int(d.get("duration") or 0),
            }
        else:
            show = d.get("show") or {}
            cover = _pick_cover_group_url(d.get("cover_image") or show.get("cover_image")) or fallback_cover_url
            show_name = str(show.get("name") or fallback_album_name)
            meta = {
                "uri": uri,
                "name": str(d.get("name") or ""),
                "artist_names": [show_name] if show_name else [],
                "album_name": show_name,
                "album_cover_url": cover,
                "duration": int(d.get("duration") or 0),
            }
        self._cache_put_track(uri, meta)
        return meta

    async def batch_resolve_tracks(
        self,
        uris: list[str],
        *,
        fallback_album_name: str = "",
        fallback_cover_url: str = "",
    ) -> list[dict[str, Any]]:
        sem = asyncio.Semaphore(24)

        async def _one(u: str) -> dict[str, Any] | None:
            if u in self._track_lru:
                self._track_lru.move_to_end(u)
                return self._track_lru[u]
            async with sem:
                with contextlib.suppress(Exception):
                    return await self.fetch_single_track_meta(
                        u,
                        fallback_album_name=fallback_album_name,
                        fallback_cover_url=fallback_cover_url,
                    )
            return None

        resolved = await asyncio.gather(*(_one(u) for u in uris))
        out: list[dict[str, Any]] = []
        for u, meta in zip(uris, resolved):
            if meta and meta.get("name"):
                out.append({"uri": u, "track": meta})
        if self._lru_dirty:
            asyncio.get_running_loop().run_in_executor(None, self.flush_track_cache_sync)
        return out

    async def fetch_context_tracks(self, uri: str) -> dict[str, Any]:
        uri = uri.strip()
        if not uri:
            return {"ready": True, "length": 0, "cached": 0, "tracks": []}

        ctx_hit = self._context_lru.get(uri)
        if ctx_hit is not None:
            ctx_ts, ctx_val = ctx_hit
            if (time.monotonic() - ctx_ts) <= 300.0:
                self._context_lru.move_to_end(uri)
                return ctx_val
            self._context_lru.pop(uri, None)

        res = await self._fetch_context_tracks_uncached(uri)
        if res.get("tracks"):
            self._context_lru[uri] = (time.monotonic(), res)
            self._context_lru.move_to_end(uri)
            while len(self._context_lru) > 80:
                self._context_lru.popitem(last=False)
        return res

    async def _fetch_context_tracks_uncached(self, uri: str) -> dict[str, Any]:

        # 1) Single track / episode
        if uri.startswith(("spotify:track:", "spotify:episode:")):
            tr = await self.fetch_single_track_meta(uri)
            lst = [{"uri": uri, "track": tr}] if tr else []
            return {"ready": True, "length": len(lst), "cached": len(lst), "tracks": lst}

        parts = uri.split(":")
        if len(parts) >= 3 and parts[0] == "spotify":
            kind, b62 = parts[1], parts[2]

            # 3) Playlist
            if kind == "playlist":
                st, raw = await self._spclient_req(
                    "GET",
                    f"{SPCLIENT_BASE}/playlist/v2/playlist/{b62}",
                    headers={"Accept": "application/json"},
                )
                if st != 200:
                    raise RuntimeError(f"读取歌单失败 (HTTP {st})")
                pl = json.loads(raw.decode("utf-8"))
                raw_items = ((pl.get("contents") or {}).get("items")) or []
                uris = [
                    str(it.get("uri") or "")
                    for it in raw_items
                    if isinstance(it, dict)
                    and str(it.get("uri") or "").startswith(("spotify:track:", "spotify:episode:"))
                ][:100]
                tracks = await self.batch_resolve_tracks(uris)
                return {"ready": True, "length": len(tracks), "cached": len(tracks), "tracks": tracks}

            # 4) Album
            if kind == "album":
                hex_gid = b62_to_hex(b62)
                st, raw = await self._spclient_req(
                    "GET",
                    f"{SPCLIENT_BASE}/metadata/4/album/{hex_gid}?market=from_token",
                    headers={"Accept": "application/json"},
                )
                if st != 200:
                    raise RuntimeError(f"读取专辑失败 (HTTP {st})")
                al = json.loads(raw.decode("utf-8"))
                alb_name = str(al.get("name") or "")
                alb_cover = _pick_cover_group_url(al.get("cover_group"))
                uris: list[str] = []
                for disc in al.get("disc") or []:
                    if not isinstance(disc, dict):
                        continue
                    for tr_stub in disc.get("track") or []:
                        if isinstance(tr_stub, dict) and tr_stub.get("gid"):
                            uris.append(f"spotify:track:{hex_to_b62(str(tr_stub['gid']))}")
                tracks = await self.batch_resolve_tracks(
                    uris[:100], fallback_album_name=alb_name, fallback_cover_url=alb_cover
                )
                return {"ready": True, "length": len(tracks), "cached": len(tracks), "tracks": tracks}

            # 5) Artist
            if kind == "artist":
                st, raw = await self._spclient_req(
                    "GET",
                    f"{SPCLIENT_BASE}/artistview/v1/artist/{b62}?purchase_allowed=false&time_format=24h",
                    headers={"Accept": "application/json"},
                )
                if st != 200:
                    raise RuntimeError(f"读取艺人热门曲目失败 (HTTP {st})")
                txt = raw.decode("utf-8", errors="ignore")
                seen: set[str] = set()
                uris = []
                for m in _TRACK_URI_RE.findall(txt):
                    if m not in seen:
                        seen.add(m)
                        uris.append(m)
                    if len(uris) >= 25:
                        break
                tracks = await self.batch_resolve_tracks(uris)
                return {"ready": True, "length": len(tracks), "cached": len(tracks), "tracks": tracks}

            # 6) Podcast Show
            if kind == "show":
                hex_gid = b62_to_hex(b62)
                st, raw = await self._spclient_req(
                    "GET",
                    f"{SPCLIENT_BASE}/metadata/4/show/{hex_gid}?market=from_token",
                    headers={"Accept": "application/json"},
                )
                if st == 200 and raw:
                    sh = json.loads(raw.decode("utf-8"))
                    sh_name = str(sh.get("name") or "")
                    sh_cover = _pick_cover_group_url(sh.get("cover_image"))
                    ep_uris = [
                        f"spotify:episode:{hex_to_b62(str(ep['gid']))}"
                        for ep in (sh.get("episode") or [])[:40]
                        if isinstance(ep, dict) and ep.get("gid")
                    ]
                    tracks = await self.batch_resolve_tracks(
                        ep_uris, fallback_album_name=sh_name, fallback_cover_url=sh_cover
                    )
                    return {"ready": True, "length": len(tracks), "cached": len(tracks), "tracks": tracks}

        return {"ready": True, "length": 0, "cached": 0, "tracks": []}

    # ============ REAL-TIME SYNCED LYRICS ENGINE ============
    @staticmethod
    def _titles_compatible(a: str, b: str, *, same_len_cjk_fuzzy: bool = True) -> bool:
        if not a or not b:
            return False
        if a == b or a in b or b in a:
            return True
        if same_len_cjk_fuzzy and len(a) == len(b) and len(a) >= 2:
            same = sum(1 for ca, cb in zip(a, b) if ca == cb)
            if same >= max(1, (len(a) + 1) // 2):
                return True
        return False

    @staticmethod
    def _norm_cmp(val: str) -> str:
        s = re.sub(r"\(.*?\)|\[.*?\]|（.*?）|【.*?】|- .*?(remaster|live|edit|mix|version).*$", "", val.lower())
        return re.sub(r"[\s\W_]+", "", s, flags=re.UNICODE)

    @staticmethod
    def parse_lrc_lines(lrc_text: str, tlyric_text: str = "") -> list[dict[str, Any]]:
        ts_re = re.compile(r"\[(\d{1,3}):(\d{1,2})(?:[.:](\d{1,3}))?\]")
        sub_map: dict[int, str] = {}
        if tlyric_text:
            for raw_ln in tlyric_text.splitlines():
                matches = list(ts_re.finditer(raw_ln))
                if not matches:
                    continue
                txt = ts_re.sub("", raw_ln).strip()
                if not txt or txt == "//":
                    continue
                for m in matches:
                    mm, ss, frac = int(m.group(1)), int(m.group(2)), (m.group(3) or "0")
                    ms_frac = int(frac.ljust(3, "0")[:3])
                    sub_map[(mm * 60 + ss) * 1000 + ms_frac] = txt

        parsed: list[dict[str, Any]] = []
        for raw_ln in lrc_text.splitlines():
            matches = list(ts_re.finditer(raw_ln))
            if not matches:
                continue
            txt = ts_re.sub("", raw_ln).strip()
            if not txt:
                continue
            for m in matches:
                mm, ss, frac = int(m.group(1)), int(m.group(2)), (m.group(3) or "0")
                ms_frac = int(frac.ljust(3, "0")[:3])
                t_ms = (mm * 60 + ss) * 1000 + ms_frac
                sub_txt = sub_map.get(t_ms, "")
                if not sub_txt and sub_map:
                    # Match translation within +-180ms
                    for sk, sv in sub_map.items():
                        if abs(sk - t_ms) <= 180:
                            sub_txt = sv
                            break
                item: dict[str, Any] = {"ms": t_ms, "text": txt}
                if sub_txt and sub_txt != txt:
                    item["sub"] = sub_txt
                parsed.append(item)

        parsed.sort(key=lambda x: int(x["ms"]))
        return parsed

    def _put_lyrics_cache(self, key: str, obj: dict[str, Any]) -> None:
        if not key or not obj.get("available"):
            return
        self._lyrics_lru[key] = obj
        self._lyrics_lru.move_to_end(key)
        while len(self._lyrics_lru) > 1000:
            self._lyrics_lru.popitem(last=False)
        self._lyrics_dirty = True
        with contextlib.suppress(RuntimeError):
            asyncio.get_running_loop().run_in_executor(None, self.flush_lyrics_cache_sync)

    async def fetch_track_lyrics(
        self,
        uri: str = "",
        name: str = "",
        artist: str = "",
        album: str = "",
        duration_ms: int = 0,
    ) -> dict[str, Any]:
        uri = uri.strip()
        name = name.strip()
        artist = artist.strip()
        album = album.strip()

        if uri and (not name or self._is_placeholder_name(name, uri) or not artist):
            tr_meta = self.get_cached_track_sync(uri)
            if tr_meta is None:
                with contextlib.suppress(Exception):
                    tr_meta = await self.fetch_single_track_meta(uri)
            if isinstance(tr_meta, dict):
                if not name or self._is_placeholder_name(name, uri):
                    name = str(tr_meta.get("name") or "").strip()
                if not artist and tr_meta.get("artist_names"):
                    artist = ", ".join(str(a) for a in tr_meta["artist_names"] if a)
                if not album:
                    album = str(tr_meta.get("album_name") or "").strip()
                if duration_ms <= 0:
                    duration_ms = int(tr_meta.get("duration") or 0)

        cache_key = uri or f"{name.lower()}|{artist.lower()}"
        if not cache_key:
            return {"uri": uri, "available": False, "synced": False, "instrumental": False, "lines": [], "source": ""}

        cached = self._lyrics_lru.get(cache_key)
        if cached is not None:
            self._lyrics_lru.move_to_end(cache_key)
            return cached

        miss_ts = self._lyrics_miss_ts.get(cache_key, 0.0)
        if miss_ts > 0 and (time.monotonic() - miss_ts) < 300.0:
            return {"uri": uri, "available": False, "synced": False, "instrumental": False, "lines": [], "source": ""}

        # Tier 1: Official Spotify spclient color-lyrics/v2
        if uri.startswith("spotify:track:"):
            b62 = uri.split(":")[-1]
            with contextlib.suppress(Exception):
                st, raw = await asyncio.wait_for(
                    self._spclient_req(
                        "GET",
                        f"{SPCLIENT_BASE}/color-lyrics/v2/track/{b62}?format=json&vocalRemoval=false&market=from_token",
                        headers={"Accept": "application/json", "App-Platform": "WebPlayer"},
                    ),
                    timeout=3.2,
                )
                if st == 200 and raw:
                    doc = json.loads(raw.decode("utf-8"))
                    lyr = doc.get("lyrics") or {}
                    raw_lines = lyr.get("lines") or []
                    sync_type = str(lyr.get("syncType") or "")
                    lines_out = []
                    for ln in raw_lines:
                        if not isinstance(ln, dict):
                            continue
                        w = str(ln.get("words") or "").strip()
                        if not w or w == "♪":
                            continue
                        lines_out.append({
                            "ms": max(0, int(ln.get("startTimeMs") or 0)),
                            "text": w,
                        })
                    if lines_out:
                        res = {
                            "uri": uri,
                            "available": True,
                            "synced": sync_type == "LINE_SYNCED",
                            "instrumental": False,
                            "lines": lines_out,
                            "source": "Spotify",
                        }
                        self._put_lyrics_cache(cache_key, res)
                        return res

        if not name or self._is_placeholder_name(name, uri):
            return {"uri": uri, "available": False, "synced": False, "instrumental": False, "lines": [], "source": ""}

        primary_artist = re.split(r"[,、/&]", artist)[0].strip() if artist else ""
        dur_sec = round(duration_ms / 1000) if duration_ms > 0 else 0
        plain_fallback_lines: list[dict[str, Any]] = []

        sess, hp = await self._get_session()

        # Tier 2: LRCLIB exact match (/api/get)
        if primary_artist:
            params: dict[str, Any] = {"track_name": name, "artist_name": primary_artist}
            if album:
                params["album_name"] = album
            if dur_sec > 0:
                params["duration"] = dur_sec
            lrclib_get_url = "https://lrclib.net/api/get?" + urllib.parse.urlencode(params)
            with contextlib.suppress(Exception):
                async with sess.get(
                    lrclib_get_url,
                    proxy=hp,
                    headers={"User-Agent": "PartyRoom/2.0", "Accept": "application/json"},
                    timeout=aiohttp.ClientTimeout(total=4.5),
                ) as resp:
                    if resp.status == 200:
                        d = await resp.json()
                        if isinstance(d, dict):
                            if d.get("instrumental"):
                                res = {
                                    "uri": uri,
                                    "available": True,
                                    "synced": False,
                                    "instrumental": True,
                                    "lines": [],
                                    "source": "LRCLIB",
                                }
                                self._put_lyrics_cache(cache_key, res)
                                return res
                            synced_txt = str(d.get("syncedLyrics") or "").strip()
                            if synced_txt:
                                lns = self.parse_lrc_lines(synced_txt)
                                if lns:
                                    res = {
                                        "uri": uri,
                                        "available": True,
                                        "synced": True,
                                        "instrumental": False,
                                        "lines": lns,
                                        "source": "LRCLIB",
                                    }
                                    self._put_lyrics_cache(cache_key, res)
                                    return res
                            plain_txt = str(d.get("plainLyrics") or "").strip()
                            if plain_txt:
                                plain_fallback_lines = [
                                    {"ms": 0, "text": ln.strip()}
                                    for ln in plain_txt.splitlines()
                                    if ln.strip()
                                ]

        # Tier 3: LRCLIB fuzzy search (/api/search) — handles localized artist aliases & title editions
        clean_title = re.sub(r"\s*-\s*.*?(Remaster|Live|Version|Edit|Mix).*$", "", name, flags=re.IGNORECASE).strip() or name
        search_queries = [f"{name} {primary_artist}".strip()]
        stripped_title = re.sub(r"\s*[\(（\[].*?[\)）\]]", "", clean_title).strip()
        if stripped_title and stripped_title != name:
            search_queries.append(f"{stripped_title} {primary_artist}".strip())
        if primary_artist and len(search_queries) < 3:
            search_queries.append(name)

        want_title_norm = self._norm_cmp(name)
        want_artist_norm = self._norm_cmp(primary_artist)

        for sq in search_queries[:2]:
            if not sq:
                continue
            s_url = "https://lrclib.net/api/search?" + urllib.parse.urlencode({"q": sq})
            with contextlib.suppress(Exception):
                async with sess.get(
                    s_url,
                    proxy=hp,
                    headers={"User-Agent": "PartyRoom/2.0", "Accept": "application/json"},
                    timeout=aiohttp.ClientTimeout(total=4.5),
                ) as resp:
                    if resp.status != 200:
                        continue
                    arr = await resp.json()
                    if not isinstance(arr, list) or not arr:
                        continue
                    best_synced: list[dict[str, Any]] = []
                    best_score = -999
                    for cand in arr[:12]:
                        if not isinstance(cand, dict):
                            continue
                        c_title = self._norm_cmp(str(cand.get("trackName") or cand.get("name") or ""))
                        c_artist = self._norm_cmp(str(cand.get("artistName") or ""))
                        if not c_title:
                            continue
                        c_dur = float(cand.get("duration") or 0)
                        dur_tight = bool(dur_sec > 0 and c_dur > 0 and abs(c_dur - dur_sec) <= 3.0)
                        title_ok = self._titles_compatible(c_title, want_title_norm, same_len_cjk_fuzzy=True)
                        if not title_ok and not (dur_tight and cand is arr[0] and len(c_title) == len(want_title_norm)):
                            continue
                        score = 0
                        if c_title == want_title_norm:
                            score += 40
                        else:
                            score += 18
                        if want_artist_norm and c_artist:
                            if want_artist_norm in c_artist or c_artist in want_artist_norm:
                                score += 35
                        c_dur = float(cand.get("duration") or 0)
                        if dur_sec > 0 and c_dur > 0:
                            diff = abs(c_dur - dur_sec)
                            if diff <= 3:
                                score += 30
                            elif diff <= 10:
                                score += 15
                            elif diff > 25:
                                score -= 35
                        s_lrc = str(cand.get("syncedLyrics") or "").strip()
                        if s_lrc:
                            lns = self.parse_lrc_lines(s_lrc)
                            if lns and score > best_score:
                                best_score = score
                                best_synced = lns
                        elif not plain_fallback_lines and score >= 35:
                            p_txt = str(cand.get("plainLyrics") or "").strip()
                            if p_txt:
                                plain_fallback_lines = [
                                    {"ms": 0, "text": ln.strip()}
                                    for ln in p_txt.splitlines()
                                    if ln.strip()
                                ]
                    if best_synced and best_score >= 25:
                        res = {
                            "uri": uri,
                            "available": True,
                            "synced": True,
                            "instrumental": False,
                            "lines": best_synced,
                            "source": "LRCLIB",
                        }
                        self._put_lyrics_cache(cache_key, res)
                        return res

        # Tier 4: Direct Domestic NetEase Cloud Music LRC Fallback (strictly verified match)
        with contextlib.suppress(Exception):
            ne_body = urllib.parse.urlencode(
                {"s": f"{clean_title} {primary_artist}".strip(), "type": 1, "limit": 6, "offset": 0}
            ).encode("utf-8")
            ne_headers = {
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
                "Referer": "https://music.163.com/",
                "Content-Type": "application/x-www-form-urlencoded",
            }
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4.0)) as direct_sess:
                async with direct_sess.post(
                    "https://music.163.com/api/search/get", data=ne_body, headers=ne_headers
                ) as s_resp:
                    if s_resp.status == 200:
                        s_raw = await s_resp.text()
                        s_doc = json.loads(s_raw) if s_raw else {}
                        songs = ((s_doc.get("result") or {}).get("songs")) or []
                        chosen_id = 0
                        for sg_idx, sg in enumerate(songs):
                            if not isinstance(sg, dict) or not sg.get("id"):
                                continue
                            sg_title = self._norm_cmp(str(sg.get("name") or ""))
                            sg_dur_ms = int(sg.get("duration") or 0)
                            dur_tight = bool(duration_ms > 0 and sg_dur_ms > 0 and abs(sg_dur_ms - duration_ms) <= 3000)
                            title_compat = self._titles_compatible(sg_title, want_title_norm, same_len_cjk_fuzzy=True)
                            if not sg_title or (not title_compat and not (sg_idx == 0 and dur_tight and len(sg_title) == len(want_title_norm))):
                                continue
                            sg_artists = [
                                self._norm_cmp(str(a.get("name") or ""))
                                for a in (sg.get("artists") or [])
                                if isinstance(a, dict)
                            ]
                            artist_match = bool(
                                want_artist_norm
                                and any(
                                    self._titles_compatible(a, want_artist_norm, same_len_cjk_fuzzy=True)
                                    for a in sg_artists
                                    if a
                                )
                            )
                            if artist_match or dur_tight:
                                chosen_id = int(sg["id"])
                                break
                        if chosen_id > 0:
                            async with direct_sess.get(
                                f"https://music.163.com/api/song/lyric?id={chosen_id}&lv=1&tv=1",
                                headers={"User-Agent": ne_headers["User-Agent"], "Referer": "https://music.163.com/"},
                            ) as l_resp:
                                if l_resp.status == 200:
                                    l_raw = await l_resp.text()
                                    l_doc = json.loads(l_raw) if l_raw else {}
                                    lrc_str = str(((l_doc.get("lrc") or {}).get("lyric")) or "").strip()
                                    tlrc_str = str(((l_doc.get("tlyric") or {}).get("lyric")) or "").strip()
                                    if lrc_str:
                                        lns = self.parse_lrc_lines(lrc_str, tlrc_str)
                                        if lns:
                                            res = {
                                                "uri": uri,
                                                "available": True,
                                                "synced": True,
                                                "instrumental": False,
                                                "lines": lns,
                                                "source": "LRC",
                                            }
                                            self._put_lyrics_cache(cache_key, res)
                                            return res

        if plain_fallback_lines:
            res = {
                "uri": uri,
                "available": True,
                "synced": False,
                "instrumental": False,
                "lines": plain_fallback_lines,
                "source": "LRCLIB",
            }
            self._put_lyrics_cache(cache_key, res)
            return res

        self._lyrics_miss_ts[cache_key] = time.monotonic()
        return {"uri": uri, "available": False, "synced": False, "instrumental": False, "lines": [], "source": ""}
