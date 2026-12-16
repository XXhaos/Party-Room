#!/usr/bin/env python3
"""
Self-contained RFC 8555 ACME v2 (Let's Encrypt) DNS-01 TLS Manager via Cloudflare API.
- Zero external CLI dependencies (uses `cryptography` + `aiohttp`).
- Reads secrets exclusively from `/app/data/tls_config.json` or env vars (never hardcoded).
- Hot-reloads `ssl.SSLContext` in-place every 12h when <30 days remain.
"""
from __future__ import annotations

import asyncio
import base64
import datetime as dt
import hashlib
import json
import logging
import os
import ssl
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable

import aiohttp
try:
    from aiohttp_socks import ProxyConnector
except ImportError:
    ProxyConnector = None  # type: ignore[assignment]

log = logging.getLogger("jbl-tls")

LETSENCRYPT_DIRECTORY = "https://acme-v02.api.letsencrypt.org/directory"


def _b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _int_to_bytes(n: int, length: int) -> bytes:
    return n.to_bytes(length, "big")


class CloudflareAcmeTlsManager:
    def __init__(
        self,
        data_dir: Path,
        get_proxy_cb: Callable[[], str | None],
    ) -> None:
        self.data_dir = data_dir
        self.tls_dir = data_dir / "tls"
        self.config_file = data_dir / "tls_config.json"
        self.account_key_file = self.tls_dir / "account.key"
        self.privkey_file = self.tls_dir / "privkey.pem"
        self.fullchain_file = self.tls_dir / "fullchain.pem"
        self._get_proxy = get_proxy_cb

        self.ssl_context: ssl.SSLContext | None = None
        self._renew_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()

    def load_config(self) -> dict[str, Any]:
        cfg: dict[str, Any] = {}
        if self.config_file.exists():
            try:
                cfg = json.loads(self.config_file.read_text("utf-8"))
            except Exception as e:
                log.warning("Failed reading tls_config.json: %s", e)
        domain = str(os.environ.get("TLS_DOMAIN") or cfg.get("domain") or "").strip()
        token = str(os.environ.get("CF_DNS_API_TOKEN") or cfg.get("cf_dns_api_token") or "").strip()
        zone_id = str(os.environ.get("CF_ZONE_ID") or cfg.get("cf_zone_id") or "").strip()
        bootstrap_url = str(
            os.environ.get("PARTY_BOOTSTRAP_URL")
            or cfg.get("bootstrap_url")
            or "https://party.dragonisheep.com"
        ).strip().rstrip("/")
        enabled = bool(cfg.get("enabled", True)) and bool(domain and token)
        return {
            "enabled": enabled,
            "domain": domain,
            "cf_dns_api_token": token,
            "cf_zone_id": zone_id,
            "bootstrap_url": bootstrap_url,
        }

    def cert_days_remaining(self, domain: str) -> float:
        if not (self.fullchain_file.exists() and self.privkey_file.exists()):
            return -1.0
        try:
            decoded = ssl._ssl._test_decode_cert(str(self.fullchain_file))  # type: ignore[attr-defined]
            sans = [v for (k, v) in decoded.get("subjectAltName", ()) if k == "DNS"]
            if domain and domain not in sans:
                return -1.0
            not_after_str = decoded["notAfter"]
            exp_ts = ssl.cert_time_to_seconds(not_after_str)
            now_ts = dt.datetime.now(dt.timezone.utc).timestamp()
            return (exp_ts - now_ts) / 86400.0
        except Exception as e:
            log.warning("Failed parsing existing certificate: %s", e)
            return -1.0

    def _build_or_reload_ssl_context(self) -> ssl.SSLContext:
        if self.ssl_context is None:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            self.ssl_context = ctx
        self.ssl_context.load_cert_chain(
            certfile=str(self.fullchain_file),
            keyfile=str(self.privkey_file),
        )
        return self.ssl_context

    async def ensure_certificate_ready(self) -> ssl.SSLContext | None:
        cfg = self.load_config()
        if not cfg["enabled"]:
            return None
        domain = cfg["domain"]
        async with self._lock:
            days = self.cert_days_remaining(domain)
            if days >= 30.0:
                log.info("TLS certificate for %s valid for %.1f days", domain, days)
                return self._build_or_reload_ssl_context()
            log.info("Issuing/renewing Let's Encrypt certificate for %s (days_left=%.1f)", domain, days)
            try:
                await self._issue_via_cloudflare_dns01(
                    domain=domain,
                    cf_token=cfg["cf_dns_api_token"],
                    cf_zone_id=cfg["cf_zone_id"],
                )
                days2 = self.cert_days_remaining(domain)
                log.info("TLS certificate ready for %s (valid %.1f days)", domain, days2)
                return self._build_or_reload_ssl_context()
            except Exception as e:
                log.error("TLS issuance failed for %s: %s", domain, e)
                if days > 0:
                    return self._build_or_reload_ssl_context()
                return None

    def start_auto_renewal(self) -> None:
        if self._renew_task is None or self._renew_task.done():
            self._renew_task = asyncio.create_task(self._renewal_loop())

    async def stop(self) -> None:
        if self._renew_task and not self._renew_task.done():
            self._renew_task.cancel()
            try:
                await self._renew_task
            except asyncio.CancelledError:
                pass

    async def _renewal_loop(self) -> None:
        while True:
            await asyncio.sleep(12 * 3600)
            try:
                await self.ensure_certificate_ready()
            except Exception as e:
                log.warning("Auto-renewal check error: %s", e)

    def _ensure_cryptography_mod(self) -> Any:
        try:
            import cryptography  # noqa: F401
        except ImportError:
            log.info("Installing cryptography wheel for ACME DNS-01 renewal...")
            env = os.environ.copy()
            eff = self._get_proxy()
            if eff and eff.startswith(("http://", "https://")):
                env["HTTP_PROXY"] = eff
                env["HTTPS_PROXY"] = eff
            subprocess.run(
                [sys.executable, "-m", "pip", "install", "--break-system-packages", "-q", "cryptography>=42.0.0"],
                check=True,
                env=env,
            )
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import ec, utils
        from cryptography.x509.oid import NameOID
        return x509, hashes, serialization, ec, utils, NameOID

    def _load_or_create_ec_key(self, path: Path) -> Any:
        _, _, serialization, ec, _, _ = self._ensure_cryptography_mod()
        self.tls_dir.mkdir(parents=True, exist_ok=True)
        if path.exists():
            key = serialization.load_pem_private_key(path.read_bytes(), password=None)
            assert isinstance(key, ec.EllipticCurvePrivateKey)
            return key
        key = ec.generate_private_key(ec.SECP256R1())
        pem = key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        path.write_bytes(pem)
        os.chmod(path, 0o600)
        return key

    @staticmethod
    def _jwk_for_p256(key: Any) -> dict[str, str]:
        nums = key.public_key().public_numbers()
        return {
            "crv": "P-256",
            "kty": "EC",
            "x": _b64u(_int_to_bytes(nums.x, 32)),
            "y": _b64u(_int_to_bytes(nums.y, 32)),
        }

    @classmethod
    def _jwk_thumbprint(cls, key: Any) -> str:
        jwk = cls._jwk_for_p256(key)
        canonical = json.dumps(jwk, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return _b64u(hashlib.sha256(canonical).digest())

    @classmethod
    def _sign_jws(
        cls,
        key: Any,
        url: str,
        nonce: str,
        payload: dict[str, Any] | None,
        kid: str | None = None,
    ) -> bytes:
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ec, utils
        protected: dict[str, Any] = {"alg": "ES256", "nonce": nonce, "url": url}
        if kid:
            protected["kid"] = kid
        else:
            protected["jwk"] = cls._jwk_for_p256(key)
        prot_b64 = _b64u(json.dumps(protected, separators=(",", ":")).encode("utf-8"))
        pay_b64 = "" if payload is None else _b64u(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        signing_input = f"{prot_b64}.{pay_b64}".encode("ascii")
        der_sig = key.sign(signing_input, ec.ECDSA(hashes.SHA256()))
        r_val, s_val = utils.decode_dss_signature(der_sig)
        raw_sig = _int_to_bytes(r_val, 32) + _int_to_bytes(s_val, 32)
        body = {
            "protected": prot_b64,
            "payload": pay_b64,
            "signature": _b64u(raw_sig),
        }
        return json.dumps(body).encode("utf-8")

    async def _issue_via_cloudflare_dns01(
        self,
        *,
        domain: str,
        cf_token: str,
        cf_zone_id: str,
    ) -> None:
        x509, hashes, serialization, ec, _, NameOID = self._ensure_cryptography_mod()
        acct_key = self._load_or_create_ec_key(self.account_key_file)
        eff_proxy = self._get_proxy()
        use_socks = bool(eff_proxy and eff_proxy.startswith("socks") and ProxyConnector is not None)
        proxy = eff_proxy if (eff_proxy and eff_proxy.startswith(("http://", "https://"))) else None
        connector = ProxyConnector.from_url(eff_proxy, rdns=True) if (use_socks and eff_proxy) else aiohttp.TCPConnector()
        timeout = aiohttp.ClientTimeout(total=30)

        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as sess:
            # Resolve Cloudflare zone_id if omitted
            if not cf_zone_id:
                parts = domain.split(".")
                root_dom = ".".join(parts[-2:])
                async with sess.get(
                    f"https://api.cloudflare.com/client/v4/zones?name={root_dom}",
                    headers={"Authorization": f"Bearer {cf_token}"},
                    proxy=proxy,
                ) as zr:
                    zd = await zr.json()
                    zones = zd.get("result") or []
                    if not zones:
                        raise RuntimeError(f"Cloudflare zone not found for {root_dom}")
                    cf_zone_id = zones[0]["id"]

            async with sess.get(LETSENCRYPT_DIRECTORY, proxy=proxy) as dr:
                directory = await dr.json()

            nonce_pool: list[str] = []

            async def get_nonce() -> str:
                if nonce_pool:
                    return nonce_pool.pop()
                async with sess.head(directory["newNonce"], proxy=proxy) as nr:
                    return nr.headers["Replay-Nonce"]

            async def acme_post(
                url: str,
                payload: dict[str, Any] | None,
                kid: str | None = None,
                accept: str = "application/json",
            ) -> tuple[int, Any, Any]:
                for _ in range(3):
                    nonce = await get_nonce()
                    jws = self._sign_jws(acct_key, url, nonce, payload, kid=kid)
                    async with sess.post(
                        url,
                        data=jws,
                        headers={"Content-Type": "application/jose+json", "Accept": accept},
                        proxy=proxy,
                    ) as resp:
                        if "Replay-Nonce" in resp.headers:
                            nonce_pool.append(resp.headers["Replay-Nonce"])
                        raw = await resp.read()
                        if resp.status == 400 and b"badNonce" in raw:
                            continue
                        return resp.status, resp.headers, raw
                raise RuntimeError(f"ACME badNonce retries exhausted for {url}")

            # 1. Account
            st, hdrs, raw = await acme_post(
                directory["newAccount"],
                {"termsOfServiceAgreed": True},
            )
            if st not in (200, 201):
                raise RuntimeError(f"ACME newAccount failed ({st}): {raw[:300]!r}")
            kid = hdrs["Location"]

            # 2. Order
            st, hdrs, raw = await acme_post(
                directory["newOrder"],
                {"identifiers": [{"type": "dns", "value": domain}]},
                kid=kid,
            )
            if st not in (200, 201):
                raise RuntimeError(f"ACME newOrder failed ({st}): {raw[:300]!r}")
            order_url = hdrs["Location"]
            order = json.loads(raw)

            # 3. Authorization & DNS-01 TXT record
            authz_url = order["authorizations"][0]
            st, _, raw = await acme_post(authz_url, None, kid=kid)
            authz = json.loads(raw)

            dns_chal = next((c for c in authz.get("challenges", []) if c.get("type") == "dns-01"), None)
            if not dns_chal:
                raise RuntimeError("No dns-01 challenge offered by ACME CA")

            chal_token = dns_chal["token"]
            key_auth = f"{chal_token}.{self._jwk_thumbprint(acct_key)}"
            txt_val = _b64u(hashlib.sha256(key_auth.encode("ascii")).digest())
            record_name = f"_acme-challenge.{domain}"

            cf_hdrs = {
                "Authorization": f"Bearer {cf_token}",
                "Content-Type": "application/json",
            }
            created_rec_id = ""
            try:
                # Clean any stale TXT with same value/name first
                async with sess.get(
                    f"https://api.cloudflare.com/client/v4/zones/{cf_zone_id}/dns_records?type=TXT&name={record_name}",
                    headers=cf_hdrs,
                    proxy=proxy,
                ) as lr:
                    ld = await lr.json()
                    for old_r in ld.get("result") or []:
                        await sess.delete(
                            f"https://api.cloudflare.com/client/v4/zones/{cf_zone_id}/dns_records/{old_r['id']}",
                            headers=cf_hdrs,
                            proxy=proxy,
                        )

                async with sess.post(
                    f"https://api.cloudflare.com/client/v4/zones/{cf_zone_id}/dns_records",
                    headers=cf_hdrs,
                    json={"type": "TXT", "name": record_name, "content": txt_val, "ttl": 60},
                    proxy=proxy,
                ) as cr:
                    cd = await cr.json()
                    if not cd.get("success"):
                        raise RuntimeError(f"Cloudflare TXT create failed: {cd}")
                    created_rec_id = cd["result"]["id"]

                # Wait for Cloudflare DNS propagation via 1.1.1.1 DoH
                for _ in range(25):
                    await asyncio.sleep(2.5)
                    try:
                        async with sess.get(
                            f"https://cloudflare-dns.com/dns-query?name={record_name}&type=TXT",
                            headers={"Accept": "application/dns-json"},
                            proxy=proxy,
                        ) as pr:
                            pd = await pr.json(content_type=None)
                            answers = [str(a.get("data", "")).strip('"') for a in (pd.get("Answer") or [])]
                            if txt_val in answers:
                                break
                    except Exception:
                        pass
                else:
                    await asyncio.sleep(5.0)

                # Trigger challenge
                st, _, raw = await acme_post(dns_chal["url"], {}, kid=kid)
                if st not in (200, 202):
                    raise RuntimeError(f"ACME challenge trigger failed ({st}): {raw[:300]!r}")

                # Poll authorization
                for _ in range(30):
                    await asyncio.sleep(2.0)
                    st, _, raw = await acme_post(authz_url, None, kid=kid)
                    ad = json.loads(raw)
                    status_str = ad.get("status")
                    if status_str == "valid":
                        break
                    if status_str in ("invalid", "revoked", "expired"):
                        raise RuntimeError(f"ACME authorization {status_str}: {ad}")
                else:
                    raise RuntimeError("ACME authorization timed out")
            finally:
                if created_rec_id:
                    try:
                        await sess.delete(
                            f"https://api.cloudflare.com/client/v4/zones/{cf_zone_id}/dns_records/{created_rec_id}",
                            headers=cf_hdrs,
                            proxy=proxy,
                        )
                    except Exception:
                        pass

            # 4. Generate ECDSA P-256 private key & CSR, finalize order
            cert_key = ec.generate_private_key(ec.SECP256R1())
            csr = (
                x509.CertificateSigningRequestBuilder()
                .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, domain)]))
                .add_extension(x509.SubjectAlternativeName([x509.DNSName(domain)]), critical=False)
                .sign(cert_key, hashes.SHA256())
            )
            csr_der = csr.public_bytes(serialization.Encoding.DER)

            st, _, raw = await acme_post(
                order["finalize"],
                {"csr": _b64u(csr_der)},
                kid=kid,
            )
            if st not in (200, 202):
                raise RuntimeError(f"ACME finalize failed ({st}): {raw[:300]!r}")

            cert_url = ""
            for _ in range(30):
                st, _, raw = await acme_post(order_url, None, kid=kid)
                od = json.loads(raw)
                if od.get("status") == "valid" and od.get("certificate"):
                    cert_url = od["certificate"]
                    break
                if od.get("status") == "invalid":
                    raise RuntimeError(f"ACME order invalid: {od}")
                await asyncio.sleep(1.5)

            if not cert_url:
                raise RuntimeError("ACME order certificate URL not ready")

            st, _, cert_pem = await acme_post(
                cert_url,
                None,
                kid=kid,
                accept="application/pem-certificate-chain",
            )
            if st != 200 or b"BEGIN CERTIFICATE" not in cert_pem:
                raise RuntimeError(f"ACME certificate download failed ({st})")

            key_pem = cert_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption(),
            )
            self.tls_dir.mkdir(parents=True, exist_ok=True)
            tmp_key = self.privkey_file.with_suffix(".pem.tmp")
            tmp_cert = self.fullchain_file.with_suffix(".pem.tmp")
            tmp_key.write_bytes(key_pem)
            os.chmod(tmp_key, 0o600)
            tmp_cert.write_bytes(cert_pem)
            tmp_key.replace(self.privkey_file)
            tmp_cert.replace(self.fullchain_file)
