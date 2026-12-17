#!/usr/bin/env python3
"""
Official Spotify Soloist (headless Linux Spotify Connect & Lossless FLAC engine)
supervisor, private PulseAudio pipe-sink manager, 90-day binary auto-updater,
and local WebSocket controller.
"""

from __future__ import annotations

import asyncio
from collections import deque
import contextlib
import hashlib
import io
import json
import logging
import os
import platform
import re
import shutil
import tarfile
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

import aiohttp
try:
    from aiohttp_socks import ProxyConnector
except ImportError:
    ProxyConnector = None  # type: ignore[assignment]

log = logging.getLogger("jbl-soloist")

CDN_URL_TEMPLATE = "https://soloist-builds.spotifycdn.com/soloist_release_{arch}.tar.gz"
EXIT_CODE_BUILD_EXPIRED = 10
BUILD_EXPIRY_SECONDS = 90 * 24 * 3600
REFRESH_AGE_SECONDS = 76 * 24 * 3600
DAILY_CHECK_SECONDS = 24 * 3600

_BUILD_EPOCH_RE = re.compile(r"\bbuild\s+(\d{9,11})\b")


def resolve_soloist_arch() -> str:
    m = platform.machine().lower()
    if m in ("x86_64", "amd64"):
        return "x86_64"
    if m in ("aarch64", "arm64"):
        return "arm64"
    if m in ("armv7l", "armv8l"):
        return "arm32"
    raise RuntimeError(f"当前架构 {m} 暂无官方 Spotify Soloist 构建包")


def write_soloist_audio_prefs(data_dir: Path, *, flac_enabled: bool) -> None:
    """
    Write bit-perfect audio preferences to global and per-user Soloist prefs stores:
      - crossfade disabled (0ms)
      - loudness normalization disabled (unity gain)
      - bitrate tier: 5 = Lossless FLAC (up to 24-bit/44.1kHz), 4 = Very High (320kbps Ogg)
    """
    tier = 5 if flac_enabled else 4
    managed_keys = {
        "audio.crossfade_v2",
        "audio.crossfade.time_v2",
        "audio.normalize_v2",
        "audio.play_bitrate_enumeration",
        "audio.play_bitrate_non_metered_enumeration",
        "audio.play_bitrate_non_metered_migrated",
    }
    managed_lines = [
        "audio.crossfade_v2=false",
        "audio.normalize_v2=false",
        f"audio.play_bitrate_enumeration={tier}",
        f"audio.play_bitrate_non_metered_enumeration={tier}",
        "audio.play_bitrate_non_metered_migrated=true",
    ]

    settings_dir = data_dir / "settings"
    targets = [settings_dir / "prefs"]
    users_dir = settings_dir / "Users"
    if users_dir.is_dir():
        for udir in users_dir.iterdir():
            if udir.is_dir():
                targets.append(udir / "prefs")

    for pfile in targets:
        with contextlib.suppress(Exception):
            existing: list[str] = []
            if pfile.is_file():
                existing = [
                    ln
                    for ln in pfile.read_text(encoding="utf-8", errors="ignore").splitlines()
                    if ln.split("=", 1)[0] not in managed_keys
                ]
            pfile.parent.mkdir(parents=True, exist_ok=True)
            tmp = pfile.with_suffix(".tmp")
            tmp.write_text("\n".join([*existing, *managed_lines]) + "\n", encoding="utf-8")
            os.replace(tmp, pfile)


class PulseCaptureManager:
    """Supervises a private PulseAudio server rendering s16le/44.1kHz/2ch PCM into PCM_FIFO."""

    def __init__(self, run_dir: Path, pcm_fifo_path: Path) -> None:
        self.base_dir = run_dir / "pulse"
        self.socket_path = self.base_dir / "native"
        self.config_path = self.base_dir / "pulse.pa"
        self.pcm_fifo_path = pcm_fifo_path
        self.sink_name = "spotify_sink"
        self.proc: asyncio.subprocess.Process | None = None
        self.generation: int = 0
        self.shutting_down: bool = False
        self._sup_task: asyncio.Task[None] | None = None
        self._ready_ev = asyncio.Event()

    @property
    def server_address(self) -> str:
        return f"unix:{self.socket_path}"

    def inject_env(self, env: dict[str, str]) -> dict[str, str]:
        out = dict(env)
        out["PULSE_SERVER"] = self.server_address
        out["PULSE_SINK"] = self.sink_name
        return out

    async def start(self) -> None:
        self.shutting_down = False
        self._sup_task = asyncio.create_task(self._supervise())
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._ready_ev.wait(), timeout=8.0)

    async def stop(self) -> None:
        self.shutting_down = True
        if self._sup_task and not self._sup_task.done():
            self._sup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sup_task
        await self._kill_proc()

    async def _kill_proc(self) -> None:
        p = self.proc
        self.proc = None
        if p and p.returncode is None:
            p.terminate()
            try:
                await asyncio.wait_for(p.wait(), timeout=2.0)
            except TimeoutError:
                p.kill()

    async def _supervise(self) -> None:
        backoff = 1.0
        while not self.shutting_down:
            self._ready_ev.clear()
            try:
                self.base_dir.mkdir(parents=True, exist_ok=True)
                self.base_dir.chmod(0o700)
                self.socket_path.unlink(missing_ok=True)
                (self.base_dir / "pid").unlink(missing_ok=True)

                if self.pcm_fifo_path.exists() and not self.pcm_fifo_path.is_fifo():
                    self.pcm_fifo_path.unlink()
                if not self.pcm_fifo_path.exists():
                    os.mkfifo(self.pcm_fifo_path, 0o600)

                pa_cfg = (
                    f"load-module module-native-protocol-unix socket={self.socket_path} auth-anonymous=1\n"
                    f"load-module module-pipe-sink sink_name={self.sink_name} "
                    f"file={self.pcm_fifo_path} format=s16le rate=44100 channels=2\n"
                    f"set-default-sink {self.sink_name}\n"
                )
                self.config_path.write_text(pa_cfg, encoding="utf-8")

                env = os.environ.copy()
                env.update({
                    "HOME": str(self.base_dir),
                    "XDG_RUNTIME_DIR": str(self.base_dir),
                    "PULSE_RUNTIME_PATH": str(self.base_dir),
                    "PULSE_STATE_PATH": str(self.base_dir),
                })
                args = [
                    "pulseaudio",
                    "--daemonize=no",
                    "-n",
                    "--exit-idle-time=-1",
                    "--disallow-exit",
                    f"--file={self.config_path}",
                ]
                if os.geteuid() == 0:
                    # PulseAudio warns when root without --system=false; private HOME handles auth
                    pass
                self.proc = await asyncio.create_subprocess_exec(
                    *args,
                    env=env,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                t0 = time.monotonic()
                while not self.socket_path.exists():
                    if self.proc.returncode is not None:
                        err_out = b""
                        if self.proc.stderr:
                            err_out = await self.proc.stderr.read()
                        raise RuntimeError(
                            f"pulseaudio exited code={self.proc.returncode}: {err_out.decode(errors='ignore')[:200]}"
                        )
                    if time.monotonic() - t0 > 6.0:
                        raise RuntimeError("pulseaudio socket startup timeout")
                    await asyncio.sleep(0.08)

                self.generation += 1
                self._ready_ev.set()
                backoff = 1.0
                log.info("Private PulseAudio pipe-sink ready (gen=%d, fifo=%s)",
                         self.generation, self.pcm_fifo_path)

                assert self.proc.stderr is not None
                while True:
                    ln = await self.proc.stderr.readline()
                    if not ln:
                        break
                await self.proc.wait()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error("PulseAudio supervisor error: %s", e)
            await self._kill_proc()
            if not self.shutting_down:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 15.0)


class SoloistEngine:
    """
    Manages Spotify's official Soloist headless daemon:
      - Secure API key & consent persistence (`data/soloist_config.json`, 0600)
      - Managed official CDN download + 90-day build expiry auto-refresh
      - Automatic permanent session backup (`data/soloist-backup`)
      - Real-time local WebSocket control & event translation
    """

    def __init__(
        self,
        data_dir: Path,
        run_dir: Path,
        pcm_fifo_path: Path,
        get_proxy_cb: Callable[[], str | None],
        on_state_change_cb: Callable[[], Awaitable[None]],
        bridge: Any,
        on_auto_advance_cb: Callable[[str, str, str, str], Awaitable[bool]] | None = None,
        lookup_track_cb: Callable[[str], dict[str, Any] | None] | None = None,
        remember_track_cb: Callable[[str, dict[str, Any]], None] | None = None,
        on_track_history_cb: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.root_data_dir = data_dir
        self.config_path = data_dir / "soloist_config.json"
        self.bin_dir = data_dir / "soloist-bin"
        self.bin_path = self.bin_dir / "soloist"
        self.meta_path = self.bin_dir / "soloist.meta.json"
        self.soloist_data_dir = data_dir / "soloist-state"
        self.soloist_backup_dir = data_dir / "soloist-state-bak"
        self.soloist_cache_dir = data_dir / "soloist-cache"

        self.pulse = PulseCaptureManager(run_dir, pcm_fifo_path)
        self._get_proxy = get_proxy_cb
        self._on_state_change = on_state_change_cb
        self._on_auto_advance = on_auto_advance_cb
        self._lookup_track = lookup_track_cb
        self._remember_track = remember_track_cb
        self._on_track_history = on_track_history_cb
        self.bridge = bridge
        self._last_manual_cmd_mono: float = -100.0
        self._last_auto_intercept_mono: float = -100.0
        self._manual_cmd_kind: str = ""
        self._manual_target_uri: str = ""
        self._fast_fail_skip_streak: int = 0
        self._suppress_broadcast_depth: int = 0
        self._delayed_q_task: asyncio.Task[None] | None = None

        self.api_key: str = ""
        self.consent: bool = False
        self.flac_enabled: bool = True

        self.version_str: str = ""
        self.installing: bool = False
        self.last_error: str | None = None

        self.logged_in: bool = False
        self.is_active: bool = False
        self.paired_user: str = ""
        self.playback_status: str = "idle"  # idle | buffering | playing | paused | stopped
        self.current_track: dict[str, Any] | None = None
        self.context_uri: str | None = None
        self.shuffle_context: bool = False
        self.repeat_context: bool = False
        self.repeat_track: bool = False
        self.pos_ms: int = 0
        self.pos_ts_mono: float = time.monotonic()
        self.upcoming_queue: list[dict[str, Any]] = []

        self.proc: asyncio.subprocess.Process | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._ws_session: aiohttp.ClientSession | None = None
        self._pending_acks: dict[str, deque[asyncio.Future[None]]] = {}
        self._install_lock = asyncio.Lock()
        self._fast_restart: bool = False
        self.shutting_down: bool = False
        self._tasks: list[asyncio.Task[None]] = []

        self.load_config()

    def load_config(self) -> None:
        self.root_data_dir.mkdir(parents=True, exist_ok=True)
        if self.config_path.exists():
            with contextlib.suppress(Exception):
                d = json.loads(self.config_path.read_text(encoding="utf-8"))
                if isinstance(d, dict):
                    self.api_key = str(d.get("api_key") or "").strip()
                    self.consent = bool(d.get("consent", False))
                    if isinstance(d.get("flac_enabled"), bool):
                        self.flac_enabled = d["flac_enabled"]
        self._detect_paired_user_on_disk()

    def save_config(self) -> None:
        self.root_data_dir.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(
            {
                "api_key": self.api_key,
                "consent": self.consent,
                "flac_enabled": self.flac_enabled,
            },
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8")
        tmp = self.config_path.with_suffix(".tmp")
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.config_path)

    def _detect_paired_user_on_disk(self) -> str:
        users_dir = self.soloist_data_dir / "settings" / "Users"
        if users_dir.is_dir():
            for d in users_dir.iterdir():
                if d.is_dir() and d.name.endswith("-user"):
                    self.paired_user = d.name[:-5]
                    return self.paired_user
        return ""

    def sync_session_backup(self) -> None:
        """Mirror paired Soloist session folder to backup; auto-restore if corrupted."""
        users_dir = self.soloist_data_dir / "settings" / "Users"
        has_user = any(
            d.is_dir() and d.name.endswith("-user")
            for d in (users_dir.iterdir() if users_dir.is_dir() else [])
        )
        if has_user:
            with contextlib.suppress(Exception):
                tmp_bak = self.root_data_dir / "soloist-state-bak.tmp"
                if tmp_bak.exists():
                    shutil.rmtree(tmp_bak, ignore_errors=True)
                shutil.copytree(self.soloist_data_dir / "settings", tmp_bak / "settings")
                if self.soloist_backup_dir.exists():
                    shutil.rmtree(self.soloist_backup_dir, ignore_errors=True)
                os.replace(tmp_bak, self.soloist_backup_dir)
                self.soloist_backup_dir.chmod(0o700)
            self._detect_paired_user_on_disk()
            return

        bak_users = self.soloist_backup_dir / "settings" / "Users"
        if bak_users.is_dir() and any(d.name.endswith("-user") for d in bak_users.iterdir() if d.is_dir()):
            with contextlib.suppress(Exception):
                self.soloist_data_dir.mkdir(parents=True, exist_ok=True)
                self.soloist_data_dir.chmod(0o700)
                dst_settings = self.soloist_data_dir / "settings"
                if dst_settings.exists():
                    shutil.rmtree(dst_settings, ignore_errors=True)
                shutil.copytree(self.soloist_backup_dir / "settings", dst_settings)
                self._detect_paired_user_on_disk()
                log.warning("Restored permanent Soloist Spotify session from backup!")

    @property
    def is_configured(self) -> bool:
        return bool(self.api_key and self.consent)

    @property
    def ws_ready_and_authed(self) -> bool:
        return bool(self._ws and not self._ws.closed and self.logged_in)

    @contextlib.contextmanager
    def suppress_broadcast(self):
        self._suppress_broadcast_depth += 1
        try:
            yield
        finally:
            self._suppress_broadcast_depth = max(0, self._suppress_broadcast_depth - 1)

    async def _emit_state_change(self) -> None:
        if self._suppress_broadcast_depth <= 0:
            await self._on_state_change()

    def _schedule_delayed_queue_refresh(self, delay_s: float = 0.48) -> None:
        if self._delayed_q_task and not self._delayed_q_task.done():
            self._delayed_q_task.cancel()

        async def _later() -> None:
            await asyncio.sleep(delay_s)
            if self._ws and not self._ws.closed:
                with contextlib.suppress(Exception):
                    await self.send_cmd("get_queue", limit=50)

        with contextlib.suppress(RuntimeError):
            self._delayed_q_task = asyncio.get_running_loop().create_task(_later())

    async def start(self) -> None:
        self.shutting_down = False
        self.sync_session_backup()
        await self.pulse.start()
        self._ws_session = aiohttp.ClientSession()
        self._tasks = [
            asyncio.create_task(self._supervise_daemon()),
            asyncio.create_task(self._consume_ws_events()),
            asyncio.create_task(self._periodic_binary_refresh()),
        ]

    async def stop(self) -> None:
        self.shutting_down = True
        for t in self._tasks:
            t.cancel()
        await self._stop_daemon()
        if self._ws_session:
            await self._ws_session.close()
        await self.pulse.stop()

    async def configure_and_start(self, *, api_key: str, consent: bool) -> dict[str, Any]:
        key = api_key.strip()
        if not consent:
            raise ValueError("需勾选同意从 Spotify 官方 CDN 下载 Soloist 客户端二进制")
        if len(key) < 16:
            raise ValueError("请输入有效的 Spotify Soloist API Key")
        self.api_key = key
        self.consent = True
        self.last_error = None
        self.save_config()
        await self.ensure_binary_fresh(force=False)
        await self.restart_daemon()
        return self.info_dict()

    async def set_flac_quality(self, flac: bool) -> None:
        if flac == self.flac_enabled:
            return
        self.flac_enabled = flac
        if isinstance(self.current_track, dict):
            cu = str(self.current_track.get("uri") or "")
            is_spoken = cu.startswith(("spotify:episode:", "spotify:chapter:"))
            self.current_track["codec"] = "ogg" if is_spoken else ("flac" if self.flac_enabled else "ogg")
            self.current_track["bitrate"] = 320 if (not self.flac_enabled or is_spoken) else 1000
        self.save_config()
        await asyncio.to_thread(
            write_soloist_audio_prefs, self.soloist_data_dir, flac_enabled=self.flac_enabled
        )
        if self.is_configured:
            await self.restart_daemon()

    async def restart_daemon(self) -> None:
        self._fast_restart = True
        await self._stop_daemon()

    async def _stop_daemon(self) -> None:
        if self._delayed_q_task and not self._delayed_q_task.done():
            self._delayed_q_task.cancel()
        if self._ws and not self._ws.closed:
            with contextlib.suppress(Exception):
                await self._ws.close()
        p = self.proc
        self.proc = None
        if p and p.returncode is None:
            p.terminate()
            try:
                await asyncio.wait_for(p.wait(), timeout=2.5)
            except TimeoutError:
                p.kill()
        self.is_active = False
        self.logged_in = False
        if self.playback_status in ("playing", "buffering"):
            self.playback_status = "stopped"

    async def _check_binary_version(self) -> tuple[int, str, int | None]:
        if not self.bin_path.is_file():
            return (-1, "", None)
        try:
            proc = await asyncio.create_subprocess_exec(
                str(self.bin_path), "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=6.0)
            txt = out.decode("utf-8", errors="ignore").strip()
            m = _BUILD_EPOCH_RE.search(txt)
            b_ts = int(m.group(1)) if m else None
            return (proc.returncode or 0, txt, b_ts)
        except Exception:
            return (-1, "", None)

    async def _download_cdn_tarball(self, url: str, proxy_url: str | None) -> bytes:
        """
        Download official Soloist tarball with parallel HTTP Range slices + automatic byte-offset
        resume so transient CDN resets / per-stream proxy throttling never abort installation.
        """
        def _make_session() -> tuple[aiohttp.ClientSession, str | None]:
            timeout = aiohttp.ClientTimeout(total=240, sock_connect=12, sock_read=35)
            if proxy_url and proxy_url.startswith("socks") and ProxyConnector is not None:
                conn = ProxyConnector.from_url(proxy_url, rdns=True, limit=16)
                return aiohttp.ClientSession(connector=conn, timeout=timeout), None
            hp = proxy_url if (proxy_url and proxy_url.startswith(("http://", "https://"))) else None
            return aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=16), timeout=timeout), hp

        sess, hp = _make_session()
        try:
            total_len = 0
            etag = ""
            accept_ranges = False
            with contextlib.suppress(Exception):
                async with sess.head(url, proxy=hp) as hresp:
                    if hresp.status == 200:
                        total_len = int(hresp.headers.get("Content-Length") or 0)
                        etag = str(hresp.headers.get("ETag") or "").strip()
                        accept_ranges = "bytes" in str(hresp.headers.get("Accept-Ranges") or "").lower()

            async def _fetch_slice(start: int, end: int) -> bytes:
                buf = bytearray()
                want = end - start + 1
                for attempt in range(6):
                    cur = start + len(buf)
                    if cur > end:
                        break
                    hdrs = {"Range": f"bytes={cur}-{end}"}
                    if etag:
                        hdrs["If-Range"] = etag
                    try:
                        async with sess.get(url, headers=hdrs, proxy=hp) as resp:
                            if resp.status == 206:
                                async for chunk in resp.content.iter_chunked(65536):
                                    if chunk:
                                        buf.extend(chunk)
                            elif resp.status == 200 and cur == 0 and start == 0:
                                async for chunk in resp.content.iter_chunked(65536):
                                    if chunk:
                                        buf.extend(chunk)
                                return bytes(buf)
                            else:
                                raise RuntimeError(f"HTTP {resp.status} on Range {cur}-{end}")
                    except Exception as exc:
                        if len(buf) >= want:
                            break
                        if attempt == 5:
                            raise RuntimeError(f"下载 Soloist 分片失败 ({len(buf)}/{want} bytes): {exc}") from exc
                        await asyncio.sleep(0.4 * (attempt + 1))
                if len(buf) != want:
                    raise RuntimeError(f"Soloist 分片长度不完整 ({len(buf)}/{want})")
                return bytes(buf[:want])

            if total_len > 1024 * 1024 and accept_ranges:
                parts_n = 8
                step = (total_len + parts_n - 1) // parts_n
                ranges = [
                    (i * step, min(total_len - 1, (i + 1) * step - 1))
                    for i in range(parts_n)
                    if i * step < total_len
                ]
                slices = await asyncio.gather(*(_fetch_slice(s, e) for s, e in ranges))
                joined = b"".join(slices)
                if len(joined) != total_len:
                    raise RuntimeError(f"Soloist 总大小校验失败 ({len(joined)} != {total_len})")
                return joined

            # Sequential fallback with resume
            buf = bytearray()
            expected: int | None = total_len if total_len > 0 else None
            for attempt in range(6):
                hdrs = {"Range": f"bytes={len(buf)}-"} if (buf and accept_ranges) else {}
                try:
                    async with sess.get(url, headers=hdrs, proxy=hp) as resp:
                        if resp.status == 200:
                            buf.clear()
                            cl = resp.headers.get("Content-Length")
                            if cl and cl.isdigit():
                                expected = int(cl)
                        elif resp.status != 206:
                            raise RuntimeError(f"下载 Soloist 失败: HTTP {resp.status}")
                        async for chunk in resp.content.iter_chunked(65536):
                            if chunk:
                                buf.extend(chunk)
                        if expected is None or len(buf) >= expected:
                            return bytes(buf)
                except Exception as exc:
                    if expected is not None and len(buf) >= expected:
                        return bytes(buf)
                    if attempt == 5:
                        raise RuntimeError(f"下载 Soloist 中断 ({len(buf)} bytes): {exc}") from exc
                    await asyncio.sleep(0.5 * (attempt + 1))
            return bytes(buf)
        finally:
            await sess.close()

    async def ensure_binary_fresh(self, *, force: bool = False) -> Path:
        if not self.consent:
            raise RuntimeError("尚未授权下载 Spotify Soloist 官方引擎")
        arch = resolve_soloist_arch()
        async with self._install_lock:
            rc, ver_txt, build_ts = await self._check_binary_version()
            now = time.time()
            expired = (rc == EXIT_CODE_BUILD_EXPIRED) or (
                build_ts is not None and (now - build_ts) >= BUILD_EXPIRY_SECONDS
            )
            due_refresh = (build_ts is None) or ((now - build_ts) >= REFRESH_AGE_SECONDS)

            if rc == 0 and not expired and not force and not due_refresh:
                self.version_str = ver_txt
                return self.bin_path

            # Download from official Spotify CDN
            url = CDN_URL_TEMPLATE.format(arch=arch)
            self.installing = True
            await self._on_state_change()
            try:
                log.info("Downloading official Spotify Soloist (%s) from %s", arch, url)
                proxy_url = self._get_proxy()
                raw_tar = await self._download_cdn_tarball(url, proxy_url)

                def _extract_and_swap() -> None:
                    self.bin_dir.mkdir(parents=True, exist_ok=True)
                    extracted_bytes: bytes | None = None
                    with tarfile.open(fileobj=io.BytesIO(raw_tar), mode="r:gz") as tf:
                        for member in tf.getmembers():
                            if member.isfile() and Path(member.name).name == "soloist":
                                fobj = tf.extractfile(member)
                                if fobj:
                                    extracted_bytes = fobj.read()
                                    break
                    if not extracted_bytes or not extracted_bytes.startswith(b"\x7fELF"):
                        raise RuntimeError("Soloist 压缩包校验失败（非有效 Linux ELF 二进制）")
                    tmp_bin = self.bin_dir / "soloist.new"
                    fd = os.open(str(tmp_bin), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o755)
                    try:
                        os.write(fd, extracted_bytes)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    os.replace(tmp_bin, self.bin_path)
                    meta = {
                        "installed_at": int(time.time()),
                        "sha256": hashlib.sha256(extracted_bytes).hexdigest(),
                        "arch": arch,
                    }
                    self.meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

                await asyncio.to_thread(_extract_and_swap)
                rc2, ver2, _ = await self._check_binary_version()
                if rc2 != 0:
                    raise RuntimeError(f"Soloist 启动自检失败 (exit={rc2})")
                self.version_str = ver2
                log.info("Official Spotify Soloist installed: %s", ver2)
                return self.bin_path
            except Exception as err:
                if rc == 0 and not expired:
                    log.warning("Soloist refresh failed (%s); keeping valid existing build", err)
                    self.version_str = ver_txt
                    return self.bin_path
                self.last_error = str(err)
                raise
            finally:
                self.installing = False
                await self._on_state_change()

    async def _periodic_binary_refresh(self) -> None:
        while not self.shutting_down:
            await asyncio.sleep(DAILY_CHECK_SECONDS)
            if not self.is_configured:
                continue
            with contextlib.suppress(Exception):
                old_ver = self.version_str
                await self.ensure_binary_fresh(force=False)
                if self.version_str and self.version_str != old_ver:
                    log.info("Soloist updated (%s -> %s); reloading daemon", old_ver, self.version_str)
                    await self.restart_daemon()

    async def _supervise_daemon(self) -> None:
        backoff = 1.5
        while not self.shutting_down:
            if not self.is_configured:
                await asyncio.sleep(1.0)
                continue
            try:
                bin_p = await self.ensure_binary_fresh(force=False)
            except Exception as e:
                self.last_error = f"Soloist 准备失败: {e}"
                await self._on_state_change()
                await asyncio.sleep(5.0)
                continue

            self.sync_session_backup()
            self.soloist_data_dir.mkdir(parents=True, exist_ok=True)
            self.soloist_data_dir.chmod(0o700)
            self.soloist_cache_dir.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(
                write_soloist_audio_prefs, self.soloist_data_dir, flac_enabled=self.flac_enabled
            )

            # Remove stale ws endpoint files before spawning
            for fn in ("ws.addr", "ws.port"):
                (self.soloist_data_dir / fn).unlink(missing_ok=True)

            pulse_gen = self.pulse.generation
            env = self.pulse.inject_env(os.environ.copy())
            # SECURITY: Never log argv containing self.api_key
            args = [
                str(bin_p),
                "--device-name", "JBL Authentics 200",
                "--api-key", self.api_key,
                "--data-dir", str(self.soloist_data_dir),
                "--cache-dir", str(self.soloist_cache_dir),
                "--cache-size", "1024",
                "--initial-volume", "100",
                "--ws", "127.0.0.1:0",
            ]
            log.info("Starting persistent official Spotify Soloist daemon (FLAC=%s)", self.flac_enabled)
            self.proc = await asyncio.create_subprocess_exec(
                *args,
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            proc = self.proc

            async def _read_stdout() -> None:
                assert proc.stdout is not None
                while True:
                    raw = await proc.stdout.readline()
                    if not raw:
                        break
                    txt = raw.decode("utf-8", errors="ignore").strip()
                    if not txt:
                        continue
                    if self.api_key:
                        txt = txt.replace(self.api_key, "***")
                    log.info("[soloist] %s", txt)
                    low = txt.lower()
                    if "logged in as " in low or "creating session from stored credentials" in low:
                        self.logged_in = True
                        self.last_error = None
                        self.sync_session_backup()
                        await self._on_state_change()
                    elif "login failed" in low:
                        self.last_error = "Soloist API Key 认证失败，请确认密钥有效且属于 Premium 账号"
                        await self._on_state_change()

            async def _watch_pulse_gen() -> None:
                while proc.returncode is None and not self.shutting_down:
                    await asyncio.sleep(2.0)
                    if self.pulse.generation != pulse_gen:
                        log.warning("PulseAudio restarted; respawning Soloist against fresh sink")
                        self._fast_restart = True
                        proc.terminate()
                        return

            t_out = asyncio.create_task(_read_stdout())
            t_gen = asyncio.create_task(_watch_pulse_gen())
            rc = await proc.wait()
            t_out.cancel()
            t_gen.cancel()

            was_running_audio = self.playback_status in ("playing", "buffering")
            self.is_active = False
            self.logged_in = False
            if was_running_audio:
                self.playback_status = "stopped"

            if self.shutting_down:
                break

            if not self._fast_restart:
                if was_running_audio:
                    with contextlib.suppress(Exception):
                        await self.bridge.on_paused_or_stopped()
                with contextlib.suppress(Exception):
                    await self._emit_state_change()

            if rc == EXIT_CODE_BUILD_EXPIRED:
                log.warning("Soloist reported 90-day build expiry (code 10); auto-updating from Spotify CDN")
                with contextlib.suppress(Exception):
                    await self.ensure_binary_fresh(force=True)
                await asyncio.sleep(0.5)
                continue

            if self._fast_restart:
                self._fast_restart = False
                backoff = 1.5
                await asyncio.sleep(0.15)
            else:
                log.warning("Soloist daemon exited (code=%s), restarting in %.1fs", rc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 15.0)

    def _read_ws_endpoint(self) -> tuple[str, int] | None:
        try:
            addr = (self.soloist_data_dir / "ws.addr").read_text(encoding="utf-8").strip()
            port = int((self.soloist_data_dir / "ws.port").read_text(encoding="utf-8").strip())
            if addr and 0 < port <= 65535:
                return (addr, port)
        except Exception:
            pass
        return None

    async def _consume_ws_events(self) -> None:
        while not self.shutting_down:
            if not self.is_configured or self.proc is None or self.proc.returncode is not None:
                await asyncio.sleep(0.4)
                continue
            ep = self._read_ws_endpoint()
            if ep is None:
                await asyncio.sleep(0.25)
                continue
            addr, port = ep
            host = f"[{addr}]" if ":" in addr else addr
            try:
                assert self._ws_session is not None
                async with self._ws_session.ws_connect(f"ws://{host}:{port}/", heartbeat=20) as ws:
                    self._ws = ws
                    log.info("Connected to Soloist local WebSocket at %s:%d", addr, port)
                    await self.send_cmd("get_auth_state")
                    await self.send_cmd("get_state")
                    await self.send_cmd("get_queue", limit=50)
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle_ws_frame(msg.data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                self._ws = None
                self._fail_all_acks()
            if not self.shutting_down:
                await asyncio.sleep(0.6)

    def _fail_all_acks(self) -> None:
        for q in self._pending_acks.values():
            while q:
                fut = q.popleft()
                if not fut.done():
                    fut.set_exception(RuntimeError("Soloist WebSocket reconnecting"))
        self._pending_acks.clear()

    async def send_cmd(self, command: str, *, await_ack: bool = False, timeout: float = 4.0, **fields: Any) -> None:
        ws = self._ws
        if ws is None or ws.closed:
            raise RuntimeError("官方 Soloist 播放引擎正在启动或等待连接")
        fut: asyncio.Future[None] | None = None
        if await_ack:
            fut = asyncio.get_running_loop().create_future()
            self._pending_acks.setdefault(command, deque()).append(fut)
        try:
            await ws.send_json({"type": "command", "command": command, **fields})
            if fut is not None:
                await asyncio.wait_for(fut, timeout=timeout)
        finally:
            if fut is not None and command in self._pending_acks:
                with contextlib.suppress(ValueError):
                    self._pending_acks[command].remove(fut)

    async def _handle_ws_frame(self, raw_text: str) -> None:
        try:
            ev = json.loads(raw_text)
        except Exception:
            return
        if not isinstance(ev, dict):
            return
        etype = str(ev.get("type") or "")

        if etype == "command_result":
            cmd = str(ev.get("command") or "")
            q = self._pending_acks.get(cmd)
            if q:
                while q:
                    f = q.popleft()
                    if not f.done():
                        f.set_result(None)
                        break
            return

        if etype == "auth_state":
            self.logged_in = bool(ev.get("logged_in", self.logged_in))
            self.is_active = bool(ev.get("is_active", self.is_active))
            if self.logged_in:
                self.sync_session_backup()
            await self._emit_state_change()
            return

        if etype == "device_changed":
            was_active = self.is_active
            self.is_active = bool(ev.get("is_active", False))
            if was_active and not self.is_active:
                self.playback_status = "paused"
                await self.bridge.on_paused_or_stopped()
            elif not was_active and self.is_active:
                asyncio.create_task(self.send_cmd("get_state"))
                asyncio.create_task(self.send_cmd("get_queue", limit=50))
            await self._emit_state_change()
            return

        if etype in ("playback_state", "playback_changed"):
            if isinstance(ev.get("is_active"), bool):
                self.is_active = ev["is_active"]
            # Keep Soloist software gain pinned at 100% so JBL AirPlay hardware volume owns gain
            if isinstance(ev.get("volume"), int) and ev["volume"] != 100:
                asyncio.create_task(self._pin_unity_volume())

            prev_ctx = self.context_uri
            if "context" in ev:
                ctx_obj = ev.get("context")
                self.context_uri = (
                    str(ctx_obj["uri"])
                    if (isinstance(ctx_obj, dict) and ctx_obj.get("uri"))
                    else None
                )

            if isinstance(ev.get("options"), dict):
                self._apply_options(ev["options"])

            prev_track_obj = dict(self.current_track) if isinstance(self.current_track, dict) else None
            prev_uri = (prev_track_obj or {}).get("uri")
            ev_item = ev.get("item") if isinstance(ev.get("item"), dict) else None
            ev_item_uri = str(ev_item.get("uri") or "") if ev_item else ""
            if ev_item and ev_item_uri:
                parsed_cur = self._parse_entity_track(ev_item)
                if self.current_track and prev_uri == parsed_cur["uri"]:
                    parsed_cur = self._merge_track_fields(parsed_cur, self.current_track)
                self.current_track = parsed_cur
                self.bridge.update_metadata(self.current_track)

            if isinstance(ev.get("position"), dict):
                pos_obj = ev["position"]
                p_ms = int(pos_obj.get("position_ms") or 0)
                ts_ms = pos_obj.get("timestamp_ms")
                spd = float(pos_obj.get("speed") or 1.0)
                if isinstance(ts_ms, (int, float)) and ts_ms > 0 and ev.get("status") == "playing":
                    p_ms = int(p_ms + max(0.0, time.time() * 1000 - ts_ms) * spd)
                self.pos_ms = max(0, p_ms)
                self.pos_ts_mono = time.monotonic()
                if self.current_track:
                    self.current_track["position"] = self.pos_ms

            new_uri = (self.current_track or {}).get("uri")
            new_status = str(ev.get("status") or self.playback_status)
            prev_status = self.playback_status
            self.playback_status = new_status

            if new_status == "playing" and self.pos_ms > 1500:
                self._fast_fail_skip_streak = 0

            if self.is_active:
                now_m = time.monotonic()
                manual_elapsed = now_m - self._last_manual_cmd_mono
                auto_dup_recent = (now_m - self._last_auto_intercept_mono) < 0.85
                matches_manual_target = bool(
                    self._manual_target_uri
                    and new_uri == self._manual_target_uri
                    and manual_elapsed < 10.0
                )
                manual_switch_recent = matches_manual_target or (
                    manual_elapsed < 3.5
                    and self._manual_cmd_kind in ("play", "next", "prev", "auto_intercept")
                )
                is_gray_track_fast_fail = (
                    manual_elapsed < 1.2
                    and self._manual_cmd_kind in ("play", "next")
                    and bool(self._manual_target_uri)
                    and ev_item_uri == self._manual_target_uri
                    and prev_status == "playing"
                    and self._fast_fail_skip_streak < 3
                )
                suppress_ended = (
                    auto_dup_recent
                    or (
                        manual_elapsed < 1.2
                        and self._manual_cmd_kind != "resume"
                        and not is_gray_track_fast_fail
                    )
                )
                if new_status in ("stopped", "idle") and prev_status in ("playing", "buffering") and not suppress_ended:
                    if is_gray_track_fast_fail:
                        self._fast_fail_skip_streak += 1
                    if self._on_auto_advance:
                        intercepted = await self._on_auto_advance(
                            "track_ended", str(prev_uri or ""), "", str(self.context_uri or "")
                        )
                        if intercepted:
                            self._last_auto_intercept_mono = time.monotonic()
                            self._last_manual_cmd_mono = self._last_auto_intercept_mono
                            self._manual_cmd_kind = "auto_intercept"
                            return
                if new_uri and prev_uri and new_uri != prev_uri and new_status in ("playing", "buffering"):
                    if not manual_switch_recent and not auto_dup_recent and self._on_auto_advance:
                        intercepted = await self._on_auto_advance(
                            "track_changed", str(prev_uri), str(new_uri), str(self.context_uri or "")
                        )
                        if intercepted:
                            self._last_auto_intercept_mono = time.monotonic()
                            self._last_manual_cmd_mono = self._last_auto_intercept_mono
                            self._manual_cmd_kind = "auto_intercept"
                            return
                    if not manual_switch_recent and self._on_track_history and prev_track_obj:
                        with contextlib.suppress(Exception):
                            self._on_track_history(prev_track_obj)
                    await self.bridge.on_track_transition_or_seek(buffering=(new_status == "buffering"))
                    asyncio.create_task(self.send_cmd("get_queue", limit=50))
                elif new_status == "buffering":
                    self.bridge.on_buffering()
                elif new_status == "playing":
                    await self.bridge.on_playing()
                    if self.context_uri and (self.context_uri != prev_ctx or not self.upcoming_queue):
                        asyncio.create_task(self.send_cmd("get_queue", limit=50))
                elif new_status in ("paused", "stopped", "idle") and prev_status in ("playing", "buffering"):
                    await self.bridge.on_paused_or_stopped()

            await self._emit_state_change()
            return

        if etype == "track_changed":
            if isinstance(ev.get("item"), dict) and ev["item"].get("uri"):
                prev_track_obj = dict(self.current_track) if isinstance(self.current_track, dict) else None
                prev_uri = (prev_track_obj or {}).get("uri")
                next_tr = self._parse_entity_track(ev["item"])
                if self.current_track and prev_uri == next_tr["uri"]:
                    next_tr = self._merge_track_fields(next_tr, self.current_track)
                now_m = time.monotonic()
                manual_elapsed = now_m - self._last_manual_cmd_mono
                matches_manual_target = bool(
                    self._manual_target_uri
                    and next_tr["uri"] == self._manual_target_uri
                    and manual_elapsed < 10.0
                )
                manual_switch_recent = matches_manual_target or (
                    manual_elapsed < 3.5
                    and self._manual_cmd_kind in ("play", "next", "prev", "auto_intercept")
                )
                auto_dup_recent = (now_m - self._last_auto_intercept_mono) < 0.85
                if (
                    self.is_active
                    and next_tr["uri"] != prev_uri
                    and not manual_switch_recent
                    and not auto_dup_recent
                    and self._on_auto_advance
                ):
                    intercepted = await self._on_auto_advance(
                        "track_changed", str(prev_uri or ""), str(next_tr["uri"]), str(self.context_uri or "")
                    )
                    if intercepted:
                        self._last_auto_intercept_mono = time.monotonic()
                        self._last_manual_cmd_mono = self._last_auto_intercept_mono
                        self._manual_cmd_kind = "auto_intercept"
                        return
                if self.is_active and next_tr["uri"] != prev_uri and not manual_switch_recent and self._on_track_history and prev_track_obj:
                    with contextlib.suppress(Exception):
                        self._on_track_history(prev_track_obj)
                self.current_track = next_tr
                self.pos_ms = 0
                self.pos_ts_mono = time.monotonic()
                self.bridge.update_metadata(self.current_track)
                if self.is_active and self.current_track["uri"] != prev_uri:
                    await self.bridge.on_track_transition_or_seek(
                        buffering=(self.playback_status == "buffering")
                    )
                asyncio.create_task(self.send_cmd("get_queue", limit=50))
            await self._emit_state_change()
            return

        if etype == "position_sync":
            pos_obj = ev.get("position") or {}
            if isinstance(pos_obj, dict):
                self.pos_ms = max(0, int(pos_obj.get("position_ms") or 0))
                self.pos_ts_mono = time.monotonic()
                if self.current_track:
                    self.current_track["position"] = self.pos_ms
            if self.is_active and self.playback_status == "playing" and getattr(self.bridge, "is_buffering", False):
                await self.bridge.on_playing()
            await self._emit_state_change()
            return

        if etype == "options_changed":
            if isinstance(ev.get("options"), dict):
                self._apply_options(ev["options"])
            await self._emit_state_change()
            return

        if etype == "queue_changed":
            upcoming = ev.get("upcoming") or []
            parsed_q: list[dict[str, Any]] = []
            for entry in upcoming:
                if not isinstance(entry, dict):
                    continue
                item = entry.get("item")
                if not isinstance(item, dict) or not item.get("uri"):
                    continue
                tr = self._parse_entity_track(item)
                src = str(entry.get("source") or "")
                parsed_q.append({
                    "uri": tr["uri"],
                    "provider": "queue" if "queue" in src.lower() else "context",
                    "track": tr,
                })
            self.upcoming_queue = parsed_q
            await self._emit_state_change()
            return

        if etype == "volume_changed":
            vol = ev.get("volume")
            if isinstance(vol, int) and vol != 100:
                asyncio.create_task(self._pin_unity_volume())
            return

        if etype == "error":
            msg = str(ev.get("message") or "")
            if msg:
                log.warning("[soloist ws error] %s", msg)
                self.last_error = msg
                low_msg = msg.lower()
                now_m = time.monotonic()
                if (
                    self.is_active
                    and self._on_auto_advance
                    and self._manual_cmd_kind in ("play", "next")
                    and self._manual_target_uri
                    and (now_m - self._last_manual_cmd_mono) < 2.5
                    and (now_m - self._last_auto_intercept_mono) >= 0.85
                    and self._fast_fail_skip_streak < 3
                    and any(k in low_msg for k in ("unplayable", "unavailable", "cannot play", "not available", "restriction"))
                ):
                    self._fast_fail_skip_streak += 1
                    intercepted = await self._on_auto_advance(
                        "track_ended", self._manual_target_uri, "", str(self.context_uri or "")
                    )
                    if intercepted:
                        self._last_auto_intercept_mono = time.monotonic()
                        self._last_manual_cmd_mono = self._last_auto_intercept_mono
                        self._manual_cmd_kind = "auto_intercept"
                        return
                await self._emit_state_change()

    async def _pin_unity_volume(self) -> None:
        with contextlib.suppress(Exception):
            await self.send_cmd("set_volume", volume=100)

    def _apply_options(self, opts: dict[str, Any]) -> None:
        self.shuffle_context = bool(opts.get("shuffle", False))
        rep = str(opts.get("repeat") or "off").lower()
        self.repeat_track = rep == "track"
        self.repeat_context = rep in ("context", "track")

    @staticmethod
    def _merge_track_fields(primary: dict[str, Any], fallback: dict[str, Any] | None) -> dict[str, Any]:
        if not isinstance(fallback, dict):
            return primary
        uri = str(primary.get("uri") or fallback.get("uri") or "")
        out = dict(primary)
        p_name = str(out.get("name") or "").strip()
        f_name = str(fallback.get("name") or "").strip()
        if (not p_name or p_name in ("加载中...", "未知曲目", uri.split(":")[-1])) and f_name and f_name not in ("加载中...", "未知曲目"):
            out["name"] = f_name
        if not out.get("artist_names") and fallback.get("artist_names"):
            out["artist_names"] = list(fallback["artist_names"])
        if not out.get("album_name") and fallback.get("album_name"):
            out["album_name"] = str(fallback["album_name"])
        if not out.get("album_cover_url") and fallback.get("album_cover_url"):
            out["album_cover_url"] = str(fallback["album_cover_url"])
        if int(out.get("duration") or 0) <= 0 and int(fallback.get("duration") or 0) > 0:
            out["duration"] = int(fallback["duration"])
        return out

    def _parse_entity_track(self, item: dict[str, Any]) -> dict[str, Any]:
        uri = str(item.get("uri") or "")
        dec = item.get("decorations") if isinstance(item.get("decorations"), dict) else {}
        ident = dec.get("identity") if isinstance(dec.get("identity"), dict) else {}
        name = str(ident.get("name") or ident.get("title") or "加载中...")

        artists: list[str] = []
        creators = dec.get("creators")
        if isinstance(creators, list):
            for cr in creators:
                if isinstance(cr, dict):
                    ent = cr.get("entity") if isinstance(cr.get("entity"), dict) else {}
                    edec = ent.get("decorations") if isinstance(ent.get("decorations"), dict) else {}
                    eident = edec.get("identity") if isinstance(edec.get("identity"), dict) else {}
                    aname = str(eident.get("name") or ent.get("name") or "").strip()
                    if aname:
                        artists.append(aname)

        album_name = ""
        parent = dec.get("parent")
        if isinstance(parent, dict):
            pent = parent.get("entity") if isinstance(parent.get("entity"), dict) else {}
            pdec = pent.get("decorations") if isinstance(pent.get("decorations"), dict) else {}
            pident = pdec.get("identity") if isinstance(pdec.get("identity"), dict) else {}
            album_name = str(pident.get("name") or pent.get("name") or "").strip()

        cover_url = ""
        vis = dec.get("visual_identity") if isinstance(dec.get("visual_identity"), dict) else {}
        covers = vis.get("cover")
        if isinstance(covers, list) and covers:
            for c in covers:
                if isinstance(c, dict) and c.get("size") == "large" and c.get("url"):
                    cover_url = str(c["url"])
                    break
            if not cover_url:
                for c in reversed(covers):
                    if isinstance(c, dict) and c.get("url"):
                        cover_url = str(c["url"])
                        break

        pb = dec.get("playback") if isinstance(dec.get("playback"), dict) else {}
        dur_ms = int(pb.get("duration_ms") or 0)
        is_spoken = uri.startswith(("spotify:episode:", "spotify:chapter:"))
        parsed = {
            "uri": uri,
            "name": name,
            "artist_names": artists,
            "album_name": album_name,
            "album_cover_url": cover_url,
            "duration": dur_ms,
            "position": self.current_position_ms(),
            "codec": ("ogg" if is_spoken else ("flac" if self.flac_enabled else "ogg")),
            "bitrate": (320 if (not self.flac_enabled or is_spoken) else 1000),
        }
        if self._remember_track and name != "加载中..." and (artists or cover_url):
            with contextlib.suppress(Exception):
                self._remember_track(uri, parsed)
        if self._lookup_track and (name == "加载中..." or not artists or not cover_url or dur_ms <= 0):
            with contextlib.suppress(Exception):
                cached = self._lookup_track(uri)
                if cached:
                    parsed = self._merge_track_fields(parsed, cached)
        return parsed

    def current_position_ms(self) -> int:
        if self.playback_status != "playing":
            return self.pos_ms
        elapsed = int((time.monotonic() - self.pos_ts_mono) * 1000)
        dur = int((self.current_track or {}).get("duration") or 0)
        cur = self.pos_ms + max(0, elapsed)
        return min(dur, cur) if dur > 0 else cur

    # ============ HIGH-LEVEL PLAYER COMMANDS ============
    def _optimistic_preseed_track(self, track_uri: str) -> None:
        if not track_uri or not track_uri.startswith(("spotify:track:", "spotify:episode:")):
            return
        if not self._lookup_track:
            return
        cached = None
        with contextlib.suppress(Exception):
            cached = self._lookup_track(track_uri)
        if not isinstance(cached, dict) or not cached.get("name"):
            return
        is_spoken = track_uri.startswith(("spotify:episode:", "spotify:chapter:"))
        self.current_track = {
            "uri": track_uri,
            "name": str(cached.get("name") or ""),
            "artist_names": list(cached.get("artist_names") or []),
            "album_name": str(cached.get("album_name") or ""),
            "album_cover_url": str(cached.get("album_cover_url") or ""),
            "duration": int(cached.get("duration") or 0),
            "position": 0,
            "codec": ("ogg" if is_spoken else ("flac" if self.flac_enabled else "ogg")),
            "bitrate": (320 if (not self.flac_enabled or is_spoken) else 1000),
        }
        self.pos_ms = 0
        self.pos_ts_mono = time.monotonic()
        self.playback_status = "buffering"
        self.bridge.update_metadata(self.current_track)
        asyncio.create_task(self._emit_state_change())

    async def cmd_play(self, uri: str = "", skip_to_uri: str = "", *, await_ack: bool = False) -> None:
        target = (skip_to_uri or uri).strip()
        self._last_manual_cmd_mono = time.monotonic()
        if target:
            self._last_auto_intercept_mono = -100.0
        self._manual_cmd_kind = "play" if target else "resume"
        self._manual_target_uri = (
            target if target.startswith(("spotify:track:", "spotify:episode:", "spotify:chapter:")) else ""
        )
        if not self.is_active:
            await self.send_cmd("activate", await_ack=True)
        self._optimistic_preseed_track(target)
        flush_task = asyncio.create_task(
            self.bridge.on_track_transition_or_seek(buffering=bool(target))
        )
        try:
            if target:
                await self.send_cmd("play", uri=target, await_ack=await_ack)
            else:
                await self.send_cmd("play", await_ack=await_ack)
        finally:
            self._last_manual_cmd_mono = time.monotonic()
            with contextlib.suppress(Exception):
                await flush_task
        asyncio.create_task(self.send_cmd("get_queue", limit=50))
        if target and not self._manual_target_uri:
            self._schedule_delayed_queue_refresh(0.48)

    async def cmd_playpause(self) -> None:
        self._last_manual_cmd_mono = time.monotonic()
        if self.playback_status == "playing" and self.is_active:
            self._manual_cmd_kind = "pause"
            self._manual_target_uri = ""
            await self.send_cmd("pause")
            await self.bridge.on_paused_or_stopped()
        else:
            self._manual_cmd_kind = "resume"
            self._manual_target_uri = ""
            if not self.is_active:
                await self.send_cmd("activate", await_ack=True)
            await self.send_cmd("play")

    async def cmd_pause(self) -> None:
        self._last_manual_cmd_mono = time.monotonic()
        self._manual_cmd_kind = "pause"
        self._manual_target_uri = ""
        await self.send_cmd("pause")
        await self.bridge.on_paused_or_stopped()

    async def cmd_next(self, target_uri: str = "") -> None:
        self._last_manual_cmd_mono = time.monotonic()
        self._last_auto_intercept_mono = -100.0
        self._manual_cmd_kind = "next"
        nxt_u = target_uri.strip()
        if nxt_u:
            self._optimistic_preseed_track(nxt_u)
        elif self.upcoming_queue and not self.repeat_track:
            nxt_u = str(self.upcoming_queue[0].get("uri") or "")
            self._optimistic_preseed_track(nxt_u)
        self._manual_target_uri = (
            nxt_u if nxt_u.startswith(("spotify:track:", "spotify:episode:", "spotify:chapter:")) else ""
        )
        flush_task = asyncio.create_task(self.bridge.on_track_transition_or_seek(buffering=True))
        try:
            if target_uri:
                await self.send_cmd("play", uri=target_uri)
            else:
                await self.send_cmd("skip_next")
        finally:
            self._last_manual_cmd_mono = time.monotonic()
            with contextlib.suppress(Exception):
                await flush_task
        asyncio.create_task(self.send_cmd("get_queue", limit=50))

    async def cmd_prev(self) -> None:
        self._last_manual_cmd_mono = time.monotonic()
        self._manual_cmd_kind = "prev"
        self._manual_target_uri = ""
        flush_task = asyncio.create_task(
            self.bridge.on_track_transition_or_seek(buffering=(self.playback_status == "buffering"))
        )
        try:
            await self.send_cmd("skip_prev")
        finally:
            with contextlib.suppress(Exception):
                await flush_task
        asyncio.create_task(self.send_cmd("get_queue", limit=50))

    async def cmd_seek(self, position_ms: int) -> None:
        self.pos_ms = max(0, int(position_ms))
        self.pos_ts_mono = time.monotonic()
        if self.current_track:
            self.current_track["position"] = self.pos_ms
            self.bridge.update_metadata(self.current_track)
        flush_task = asyncio.create_task(
            self.bridge.on_track_transition_or_seek(buffering=(self.playback_status == "buffering"))
        )
        try:
            await self.send_cmd("seek", position_ms=self.pos_ms)
        finally:
            with contextlib.suppress(Exception):
                await flush_task

    async def cmd_shuffle(self, enabled: bool) -> None:
        if not self.is_active:
            await self.send_cmd("activate", await_ack=True)
        with self.suppress_broadcast():
            await self.send_cmd("set_shuffle", enabled=bool(enabled), await_ack=True)
            self.shuffle_context = bool(enabled)
        asyncio.create_task(self.send_cmd("get_queue", limit=50))

    async def cmd_repeat_mode(self, mode: str) -> None:
        m = mode.strip().lower()
        if m not in ("off", "context", "track"):
            raise ValueError(f"不支持的循环模式: {mode}")
        if not self.is_active:
            await self.send_cmd("activate", await_ack=True)
        with self.suppress_broadcast():
            if m == "track":
                await self.send_cmd("set_repeat_context", enabled=False, await_ack=True)
                await self.send_cmd("set_repeat_track", enabled=True, await_ack=True)
                self.repeat_track = True
                self.repeat_context = True
            elif m == "context":
                await self.send_cmd("set_repeat_track", enabled=False, await_ack=True)
                await self.send_cmd("set_repeat_context", enabled=True, await_ack=True)
                self.repeat_track = False
                self.repeat_context = True
            else:
                await self.send_cmd("set_repeat_track", enabled=False, await_ack=True)
                await self.send_cmd("set_repeat_context", enabled=False, await_ack=True)
                self.repeat_track = False
                self.repeat_context = False

    async def cmd_repeat_context(self, enabled: bool) -> None:
        await self.cmd_repeat_mode("context" if enabled else "off")

    async def cmd_repeat_track(self, enabled: bool) -> None:
        if enabled:
            await self.cmd_repeat_mode("track")
        else:
            with self.suppress_broadcast():
                await self.send_cmd("set_repeat_track", enabled=False, await_ack=True)
                self.repeat_track = False
                self.repeat_context = False

    async def cmd_add_to_queue(self, uri: str) -> None:
        if not self.is_active:
            await self.send_cmd("activate", await_ack=True)
        await self.send_cmd("add_to_queue", uri=uri, await_ack=True)
        await self.send_cmd("get_queue", limit=50)

    def info_dict(self) -> dict[str, Any]:
        return {
            "configured": self.is_configured,
            "installing": self.installing,
            "binary_installed": self.bin_path.is_file(),
            "version": self.version_str,
            "ws_connected": bool(self._ws and not self._ws.closed),
            "logged_in": self.logged_in or bool(self.paired_user),
            "is_active": self.is_active,
            "paired_user": self.paired_user,
            "flac_enabled": self.flac_enabled,
            "last_error": self.last_error,
        }

    def playback_status_dict(self, fallback_username: str = "") -> dict[str, Any] | None:
        uname = self.paired_user or fallback_username
        if not uname and not self.logged_in:
            return None
        tr = dict(self.current_track) if self.current_track else None
        if tr is not None:
            tr["position"] = self.current_position_ms()
        return {
            "username": uname or "spotify",
            "device_name": "JBL Authentics 200",
            "context_uri": self.context_uri,
            "paused": self.playback_status == "paused",
            "stopped": self.playback_status in ("idle", "stopped"),
            "buffering": self.playback_status == "buffering",
            "shuffle_context": self.shuffle_context,
            "repeat_context": self.repeat_context,
            "repeat_track": self.repeat_track,
            "volume": self.bridge.volume,
            "volume_steps": 100,
            "track": tr,
        }

    def queue_dict(self) -> dict[str, Any]:
        cur = {"uri": self.current_track["uri"], "track": self.current_track} if self.current_track else None
        return {
            "track": cur,
            "next_tracks": self.upcoming_queue,
        }
