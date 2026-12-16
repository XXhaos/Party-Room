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
    ) -> None:
        self.state_file = state_file
        self.bak_file = bak_file
        self.cache_file = cache_file
        self._get_proxy = get_proxy_cb

        self._auth_lock = asyncio.Lock()
        self._client_token: str = ""
        self._client_token_exp: float = 0.0
        self._access_token: str = ""
        self._access_token_exp: float = 0.0

        self._session: aiohttp.ClientSession | None = None
        self._session_proxy: str | None = "__uninit__"

        self._track_lru: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._lru_dirty: bool = False
        self._purged_sidecar_ids: set[str] = set()
        self._load_track_cache()

    def _load_track_cache(self) -> None:
        if not self.cache_file.exists():
            return
        with contextlib.suppress(Exception):
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in list(raw.items())[-2500:]:
                    if isinstance(v, dict) and v.get("name"):
                        self._track_lru[k] = v

    def flush_track_cache_sync(self) -> None:
        if not self._lru_dirty:
            return
        self._lru_dirty = False
        with contextlib.suppress(Exception):
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            items = dict(list(self._track_lru.items())[-2500:])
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
                conn = ProxyConnector.from_url(eff, rdns=True, limit=24)
                self._session = aiohttp.ClientSession(connector=conn, timeout=timeout)
            else:
                self._session = aiohttp.ClientSession(
                    connector=aiohttp.TCPConnector(limit=24), timeout=timeout
                )
            self._session_proxy = key
        http_proxy = eff if (eff and eff.startswith(("http://", "https://"))) else None
        return self._session, http_proxy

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
            sess, hp = await self._get_session()
            async with sess.request(method, url, headers=hdrs, data=data, json=json_body, proxy=hp) as resp:
                raw = await resp.read()
                if resp.status == 401 and attempt == 0:
                    continue
                return resp.status, raw
        return 401, b""

    # ============ PATHFINDER SEARCH ============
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

        return {"total": total, "offset": offset, "limit": limit, "items": items_out}

    # ============ METADATA & CONTEXT TRACKS ============
    def _cache_put_track(self, uri: str, meta: dict[str, Any]) -> None:
        if not uri or not meta.get("name"):
            return
        self._track_lru[uri] = meta
        self._track_lru.move_to_end(uri)
        while len(self._track_lru) > 2500:
            self._track_lru.popitem(last=False)
        self._lru_dirty = True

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
        sem = asyncio.Semaphore(14)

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

        # 1) Single track / episode
        if uri.startswith(("spotify:track:", "spotify:episode:")):
            tr = await self.fetch_single_track_meta(uri)
            lst = [{"uri": uri, "track": tr}] if tr else []
            return {"ready": True, "length": len(lst), "cached": len(lst), "tracks": lst}

        # 2) Liked Songs Collection
        if uri == "spotify:collection:tracks" or uri.endswith(":collection"):
            uris = await self.fetch_liked_track_uris(limit=100)
            tracks = await self.batch_resolve_tracks(uris[:80])
            return {"ready": True, "length": len(tracks), "cached": len(tracks), "tracks": tracks}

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

    # ============ COLLECTION V2 (LIKED SONGS) ============
    async def fetch_liked_track_uris(self, limit: int = 100) -> list[str]:
        creds = self.read_stored_credentials()
        if creds is None:
            return []
        _, uid, _ = creds
        scored: list[tuple[int, str]] = []
        page_token = ""
        for _ in range(12):
            req_pb = _pb_str(1, uid) + _pb_str(2, "collection")
            if page_token:
                req_pb += _pb_str(3, page_token)
            req_pb += _pb_int(4, 300)
            st, raw = await self._spclient_req(
                "POST",
                f"{SPCLIENT_BASE}/collection/v2/paging",
                headers={"Content-Type": COLLECTION_MIME, "Accept": COLLECTION_MIME},
                data=req_pb,
            )
            if st != 200:
                break
            pm = _pb_parse(raw)
            for item_raw in pm.get(1, []):
                im = _pb_parse(item_raw)
                u = im[1][0].decode("utf-8") if 1 in im else ""
                ts = int(im.get(2, [0])[0])
                rem = bool(im.get(3, [0])[0])
                if not rem and u.startswith("spotify:track:"):
                    scored.append((ts, u))
            nxt = pm[2][0].decode("utf-8") if 2 in pm and pm[2][0] else ""
            if not nxt:
                break
            page_token = nxt
        scored.sort(key=lambda item: item[0], reverse=True)
        return [u for _, u in scored[:limit]]

    async def check_liked(self, uris: list[str]) -> list[dict[str, Any]]:
        uris = [u.strip() for u in uris if u.strip()]
        if not uris:
            return []
        creds = self.read_stored_credentials()
        if creds is None:
            return [{"uri": u, "liked": False} for u in uris]
        _, uid, _ = creds
        req_pb = _pb_str(1, uid) + _pb_str(2, "collection")
        for u in uris:
            req_pb += _pb_bytes(3, _pb_str(1, u))
        st, raw = await self._spclient_req(
            "POST",
            f"{SPCLIENT_BASE}/collection/v2/contains",
            headers={"Content-Type": COLLECTION_MIME, "Accept": COLLECTION_MIME},
            data=req_pb,
        )
        if st != 200:
            raise RuntimeError(f"collection contains HTTP {st}")
        cm = _pb_parse(raw)
        found_bools: list[bool] = []
        for entry in cm.get(1, []):
            if isinstance(entry, (bytes, bytearray)):
                found_bools.extend(bool(v) for v in _pb_unpack_varints(bytes(entry)))
            else:
                found_bools.append(bool(entry))
        while len(found_bools) < len(uris):
            found_bools.append(False)
        return [{"uri": u, "liked": found_bools[idx]} for idx, u in enumerate(uris)]

    async def set_liked(self, uris: list[str], liked: bool) -> None:
        uris = [u.strip() for u in uris if u.strip()]
        if not uris:
            return
        creds = self.read_stored_credentials()
        if creds is None:
            raise RuntimeError("Spotify 曲库凭证尚未绑定")
        _, uid, _ = creds
        now_ts = int(time.time())
        req_pb = _pb_str(1, uid) + _pb_str(2, "collection")
        for u in uris:
            item_pb = _pb_str(1, u)
            if liked:
                item_pb += _pb_int(2, now_ts)
            else:
                item_pb += _pb_int(3, 1)
            req_pb += _pb_bytes(3, item_pb)
        st, _ = await self._spclient_req(
            "POST",
            f"{SPCLIENT_BASE}/collection/v2/write",
            headers={"Content-Type": COLLECTION_MIME, "Accept": COLLECTION_MIME},
            data=req_pb,
        )
        if st != 200:
            raise RuntimeError(f"collection write HTTP {st}")
