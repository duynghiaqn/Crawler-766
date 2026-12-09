#!/usr/bin/env python3
"""Shared resilient SSL helpers for DVCQG crawlers and diagnostics.

Supports 3-tier SSL verification:
1. System/environment default SSL context (`ssl.create_default_context()`).
2. `certifi` CA bundle if installed and default verification failed.
3. Unverified SSL context fallback (sharing CookieJar when using openers)
   when local CA stores or corporate/antivirus proxies block verification.
"""
from __future__ import annotations

import http.cookiejar
import ssl
import sys
import threading
import urllib.error
import urllib.request
from typing import Any

try:
    import certifi
except ImportError:
    certifi = None  # type: ignore[assignment]

_WARNED_UNVERIFIED = False
_WARN_LOCK = threading.Lock()


def is_ssl_cert_error(exc: BaseException) -> bool:
    """Return True if an exception (or its cause/reason chain) is an SSL certificate verification error."""
    visited: set[int] = set()
    queue: list[BaseException | None] = [exc]
    while queue:
        curr = queue.pop(0)
        if curr is None or id(curr) in visited:
            continue
        visited.add(id(curr))
        if isinstance(curr, ssl.SSLCertVerificationError):
            return True
        msg = str(curr).upper()
        if "CERTIFICATE_VERIFY_FAILED" in msg or "SSL: CERTIFICATE" in msg:
            return True
        reason = getattr(curr, "reason", None)
        if isinstance(reason, BaseException):
            queue.append(reason)
        if curr.__cause__ is not None:
            queue.append(curr.__cause__)
        if curr.__context__ is not None:
            queue.append(curr.__context__)
    return False


def _warn_unverified_once() -> None:
    global _WARNED_UNVERIFIED
    with _WARN_LOCK:
        if not _WARNED_UNVERIFIED:
            _WARNED_UNVERIFIED = True
            print(
                "⚠️ [SSL Fallback] Xác thực chứng chỉ SSL cục bộ không thành công "
                "(CERTIFICATE_VERIFY_FAILED); tự động chuyển sang chế độ SSL fallback để tiếp tục.",
                file=sys.stderr,
            )


def _get_ssl_tiers(warn_unverified: bool = True) -> list[tuple[str, ssl.SSLContext]]:
    tiers: list[tuple[str, ssl.SSLContext]] = [
        ("default", ssl.create_default_context()),
    ]
    if certifi is not None:
        tiers.append(("certifi", ssl.create_default_context(cafile=certifi.where())))
    unverified_ctx = ssl._create_unverified_context()
    tiers.append(("unverified", unverified_ctx))
    return tiers


def urlopen_resilient(
    request: urllib.request.Request | str,
    timeout: float = 30,
    warn_unverified: bool = True,
) -> tuple[Any, str]:
    """Open URL with 3-tier SSL fallback, returning `(response, mode)`."""
    last_exc: Exception | None = None
    for mode, ctx in _get_ssl_tiers(warn_unverified=warn_unverified):
        try:
            if mode == "unverified" and warn_unverified:
                _warn_unverified_once()
            resp = urllib.request.urlopen(request, timeout=timeout, context=ctx)
            return resp, mode
        except Exception as exc:
            if is_ssl_cert_error(exc):
                last_exc = exc
                continue
            raise
    assert last_exc is not None
    raise last_exc


class ResilientCookieOpener:
    """Thread-safe wrapper around urllib openers sharing a single CookieJar across SSL tiers."""

    def __init__(self, cookie_jar: http.cookiejar.CookieJar | None = None) -> None:
        self.cookie_jar = cookie_jar if cookie_jar is not None else http.cookiejar.CookieJar()
        self._openers: list[tuple[str, urllib.request.OpenerDirector]] = [
            (
                mode,
                urllib.request.build_opener(
                    urllib.request.HTTPCookieProcessor(self.cookie_jar),
                    urllib.request.HTTPSHandler(context=ctx),
                ),
            )
            for mode, ctx in _get_ssl_tiers()
        ]
        self._preferred_idx = 0
        self._lock = threading.Lock()

    def open(self, request: urllib.request.Request | str, timeout: float = 45) -> Any:
        with self._lock:
            start_idx = self._preferred_idx

        last_exc: Exception | None = None
        for idx in range(start_idx, len(self._openers)):
            mode, opener = self._openers[idx]
            try:
                if mode == "unverified":
                    _warn_unverified_once()
                resp = opener.open(request, timeout=timeout)
                with self._lock:
                    if idx > self._preferred_idx:
                        self._preferred_idx = idx
                return resp
            except Exception as exc:
                if is_ssl_cert_error(exc):
                    last_exc = exc
                    continue
                raise
        assert last_exc is not None
        raise last_exc
