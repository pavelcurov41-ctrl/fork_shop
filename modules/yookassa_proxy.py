import asyncio
import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlparse, urlunparse

import requests

from shop_bot.data_manager import remnawave_repository as rw_repo

logger = logging.getLogger(__name__)

CHECK_INTERVAL_SECONDS = 600
CHECK_TIMEOUT_SECONDS = 8
YOOKASSA_API_URL = "https://api.yookassa.ru/v3"

_thread_state = threading.local()
_patch_lock = threading.Lock()
_original_request = None
_monitor_task = None
_current_proxy = None


def _normalize_proxy(proxy: str | None) -> str | None:
    value = (proxy or "").strip()
    if not value:
        return None
    if "://" not in value:
        value = f"http://{value}"
    return value


def _mask_proxy(proxy: str | None) -> str:
    value = _normalize_proxy(proxy)
    if not value:
        return ""
    try:
        parsed = urlparse(value)
        if not parsed.username:
            return value
        host = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port else ""
        netloc = f"{parsed.username}:***@{host}{port}"
        return urlunparse((parsed.scheme, netloc, parsed.path, parsed.params, parsed.query, parsed.fragment))
    except Exception:
        return value


def _load_proxy_list() -> list[str]:
    raw = rw_repo.get_setting("yookassa_proxies") or ""
    items = [p.strip() for p in re.split(r"[\n,;]+", raw) if p.strip()]
    result = []
    seen = set()
    for item in items:
        proxy = _normalize_proxy(item)
        if proxy and proxy not in seen:
            seen.add(proxy)
            result.append(proxy)
    return result


def _proxy_dict(proxy: str) -> dict[str, str]:
    return {"http": proxy, "https": proxy}


def _is_yookassa_url(url: str) -> bool:
    try:
        host = urlparse(url).hostname or ""
        return host.endswith("yookassa.ru")
    except Exception:
        return "yookassa.ru" in str(url)


def _install_requests_patch() -> None:
    global _original_request
    with _patch_lock:
        if _original_request is not None:
            return
        _original_request = requests.sessions.Session.request

        def request_with_yookassa_proxy(session, method, url, **kwargs):
            proxy = getattr(_thread_state, "proxy", None)
            if proxy and _is_yookassa_url(str(url)) and not kwargs.get("proxies"):
                kwargs["proxies"] = _proxy_dict(proxy)
            return _original_request(session, method, url, **kwargs)

        requests.sessions.Session.request = request_with_yookassa_proxy


def get_active_proxy() -> str | None:
    global _current_proxy
    active = _normalize_proxy(rw_repo.get_setting("yookassa_active_proxy"))
    if active:
        _current_proxy = active
        return active
    return _current_proxy


def create_payment_sync(payment_cls, payload: dict, idempotence_key: str):
    proxy = get_active_proxy()
    if proxy:
        _install_requests_patch()
        logger.info(f"YooKassa proxy selected: {_mask_proxy(proxy)}")
    old_proxy = getattr(_thread_state, "proxy", None)
    try:
        _thread_state.proxy = proxy
        return payment_cls.create(payload, idempotence_key)
    finally:
        if old_proxy is None:
            try:
                delattr(_thread_state, "proxy")
            except AttributeError:
                pass
        else:
            _thread_state.proxy = old_proxy


async def create_payment(payment_cls, payload: dict, idempotence_key: str, timeout: float):
    proxy = get_active_proxy()
    if proxy:
        logger.info(f"YooKassa: trying via proxy {_mask_proxy(proxy)} (timeout {timeout}s)")
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(create_payment_sync, payment_cls, payload, idempotence_key),
                timeout=timeout,
            )
        except Exception as e:
            logger.warning(f"YooKassa via proxy failed ({_mask_proxy(proxy)}): {e}")
            logger.info("YooKassa: fallback to direct request without proxy")
    else:
        logger.info("YooKassa: no active proxy, using direct request")
    # Fallback: direct without proxy with increased timeout
    fallback_timeout = timeout * 2
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(lambda: payment_cls.create(payload, idempotence_key)),
            timeout=fallback_timeout,
        )
    except Exception as e:
        logger.error(f"YooKassa direct request failed: {e}")
        raise


def _status_payload(results: list[dict], active_proxy: str | None) -> str:
    working = [r for r in results if r.get("ok")]
    best_proxy = min(working, key=lambda r: r.get("latency_ms") or 10**9) if working else None
    lines = [f"Последняя проверка: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC"]
    if active_proxy:
        lines.append(f"Активный прокси: {_mask_proxy(active_proxy)}")
    lines.append(f"Рабочих: {len(working)}/{len(results)}")
    lines.append("")
    for r in results:
        proxy = _mask_proxy(r.get("proxy"))
        latency = r.get("latency_ms")
        status_code = r.get("status_code")
        error = r.get("error")
        is_best = best_proxy and r.get("proxy") == best_proxy.get("proxy")
        if r.get("ok"):
            status = "✅ Работает"
            if latency is not None:
                status += f" ({latency} мс)"
            if is_best:
                status += " ⭐"
        else:
            status = "❌ Не работает"
            if status_code:
                status += f" (код {status_code})"
            if error:
                status += f" — {error}"
        lines.append(f"{proxy}: {status}")
    return "\n".join(lines)


def _check_proxy_sync(proxy: str) -> dict:
    shop_id = rw_repo.get_setting("yookassa_shop_id") or ""
    secret_key = rw_repo.get_setting("yookassa_secret_key") or ""
    started = time.perf_counter()
    result = {"proxy": proxy, "ok": False, "latency_ms": None, "status_code": None, "error": None}
    if not shop_id or not secret_key:
        result["error"] = "YooKassa не настроена (нет shop_id или secret_key)"
        return result
    try:
        # Use YooKassa /me endpoint to verify authentication works through proxy
        response = requests.get(
            f"{YOOKASSA_API_URL}/me",
            auth=(shop_id, secret_key),
            proxies=_proxy_dict(proxy),
            timeout=CHECK_TIMEOUT_SECONDS,
        )
        result["latency_ms"] = int((time.perf_counter() - started) * 1000)
        result["status_code"] = response.status_code
        # Consider successful only if YooKassa returns 200 OK with valid JSON
        if response.status_code == 200:
            try:
                data = response.json()
                if data.get("account_id") == shop_id:
                    result["ok"] = True
                else:
                    result["error"] = "Несовпадение account_id в ответе"
            except Exception:
                result["error"] = "Невалидный JSON в ответе"
        else:
            result["error"] = f"YooKassa API ошибка: {response.status_code}"
    except Exception as e:
        result["latency_ms"] = int((time.perf_counter() - started) * 1000)
        result["error"] = str(e)[:300]
    return result


async def check_yookassa_proxies() -> dict | None:
    global _current_proxy
    proxies = _load_proxy_list()
    if not proxies:
        _current_proxy = None
        rw_repo.update_setting("yookassa_active_proxy", "")
        rw_repo.update_setting("yookassa_proxy_status", _status_payload([], None))
        return None

    results = await asyncio.gather(*(asyncio.to_thread(_check_proxy_sync, proxy) for proxy in proxies))
    working = [r for r in results if r.get("ok")]
    best = min(working, key=lambda r: r.get("latency_ms") or 10**9) if working else None
    active_proxy = best.get("proxy") if best else None
    _current_proxy = active_proxy
    rw_repo.update_setting("yookassa_active_proxy", active_proxy or "")
    rw_repo.update_setting("yookassa_proxy_status", _status_payload(results, active_proxy))
    if active_proxy:
        logger.info(f"YooKassa proxy monitor: active proxy {_mask_proxy(active_proxy)}")
    else:
        logger.warning("YooKassa proxy monitor: no working proxies found")
    return best


async def _monitor_loop() -> None:
    while True:
        try:
            await check_yookassa_proxies()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"YooKassa proxy monitor error: {e}", exc_info=True)
        await asyncio.sleep(CHECK_INTERVAL_SECONDS)


async def start_yookassa_proxy_monitor() -> None:
    global _monitor_task
    if _monitor_task and not _monitor_task.done():
        return
    _monitor_task = asyncio.create_task(_monitor_loop())


async def stop_yookassa_proxy_monitor() -> None:
    global _monitor_task
    if not _monitor_task:
        return
    _monitor_task.cancel()
    try:
        await _monitor_task
    except asyncio.CancelledError:
        pass
    _monitor_task = None
