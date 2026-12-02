"""Zero-dependency WSGI Telegram webhook app for instant (<1s) replies on Vercel."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

import httpx

from src.bot_callbacks import AdminCallbackHandler
from src.bot_queries import PlaceQueryHandler
from src.config import AppSettings, StreamsRegistry, load_streams_config
from src.notifier import TelegramNotifier
from src.state import StateManager
from src.verifier import FloodVerifier

logger = logging.getLogger(__name__)

DEFAULT_SNAPSHOTS_URL = (
    "https://raw.githubusercontent.com/TGRre/first-wave-alert/live-data/snapshots.json"
)
SNAPSHOT_CACHE_TTL_SECONDS = 60.0

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_CONFIG_PATH = _PROJECT_ROOT / "config" / "streams.yaml"

_registry_cache: Optional[StreamsRegistry] = None
_state_manager_cache: Optional[StateManager] = None
_last_snapshot_sync_monotonic: float = 0.0
_last_snapshot_count: int = 0


def _get_registry() -> StreamsRegistry:
    global _registry_cache
    if _registry_cache is None:
        _registry_cache = load_streams_config(_CONFIG_PATH)
    return _registry_cache


def _get_state_manager() -> StateManager:
    global _state_manager_cache
    if _state_manager_cache is None:
        tmp_dir = Path(tempfile.gettempdir()) / "first_wave_alert"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        _state_manager_cache = StateManager(tmp_dir / "state.db")
    return _state_manager_cache


def sync_live_snapshots(
    state_manager: StateManager,
    *,
    snapshots_url: Optional[str] = None,
    force: bool = False,
    http_client: Optional[httpx.Client] = None,
) -> int:
    """Refresh live stream snapshots from the GitHub Actions live-data branch (60s TTL)."""
    global _last_snapshot_sync_monotonic, _last_snapshot_count
    now_mono = time.monotonic()
    if (
        not force
        and _last_snapshot_sync_monotonic > 0
        and (now_mono - _last_snapshot_sync_monotonic) < SNAPSHOT_CACHE_TTL_SECONDS
    ):
        return _last_snapshot_count

    url = (snapshots_url or os.getenv("SNAPSHOTS_URL") or DEFAULT_SNAPSHOTS_URL).strip()
    if not url:
        return _last_snapshot_count

    owns = http_client is None
    client = http_client or httpx.Client(timeout=8.0, follow_redirects=True)
    try:
        response = client.get(url, headers={"Cache-Control": "no-cache"})
        if response.status_code == 200:
            payload = response.json()
            if isinstance(payload, dict):
                count = state_manager.import_live_data(payload)
                _last_snapshot_count = count
                _last_snapshot_sync_monotonic = now_mono
                return count
        else:
            logger.warning("Snapshot sync %s returned HTTP %s", url, response.status_code)
    except Exception as exc:
        logger.warning("Snapshot sync failed (%s): %s", url, exc)
    finally:
        if owns:
            client.close()
    return _last_snapshot_count


def handle_telegram_update(
    update: dict[str, Any],
    *,
    settings: Optional[AppSettings] = None,
    registry: Optional[StreamsRegistry] = None,
    state_manager: Optional[StateManager] = None,
    notifier: Optional[TelegramNotifier] = None,
    sync_snapshots: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Process a single incoming Telegram webhook update (public query or Admin HITL button)."""
    cfg = settings or AppSettings.from_env()
    reg = registry or _get_registry()
    sm = state_manager or _get_state_manager()

    if sync_snapshots:
        sync_live_snapshots(sm)

    owns_notifier = notifier is None
    tg = notifier or TelegramNotifier(
        bot_token=cfg.telegram_bot_token,
        channel_id=cfg.telegram_channel_id,
        admin_chat_id=cfg.admin_chat_id,
        timeout=10.0,
        max_retries=2,
    )
    try:
        events_path = Path(tempfile.gettempdir()) / "first_wave_alert" / "events_log.csv"
        verifier = FloodVerifier(
            state_manager=sm,
            notifier=tg,
            events_log_path=events_path,
            tz_name=cfg.timezone,
        )
        cb_handler = AdminCallbackHandler(
            registry=reg,
            notifier=tg,
            verifier=verifier,
            state_manager=sm,
            admin_chat_id=cfg.admin_chat_id,
        )
        q_handler = PlaceQueryHandler(
            registry=reg,
            notifier=tg,
            state_manager=sm,
            tz_name=cfg.timezone,
            refresh_stream_fn=None,  # Instant reply from synced 10-min snapshots
        )

        cb_res = cb_handler.process_update(update, dry_run=dry_run)
        q_res = q_handler.process_update(update, dry_run=dry_run)
        return {
            "ok": True,
            "admin_handled": bool(cb_res and cb_res.handled),
            "query_handled": bool(q_res and q_res.handled),
            "query_type": q_res.query_type if q_res else None,
        }
    finally:
        if owns_notifier:
            tg.close()


def _json_response(
    start_response: Callable[..., Any],
    status: str,
    payload: dict[str, Any],
) -> Iterable[bytes]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    start_response(
        status,
        [
            ("Content-Type", "application/json; charset=utf-8"),
            ("Content-Length", str(len(body))),
        ],
    )
    return [body]


def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
    """PEP 3333 WSGI entrypoint auto-detected by Vercel's Python runtime."""
    method = str(environ.get("REQUEST_METHOD", "GET")).upper()
    settings = AppSettings.from_env()
    registry = _get_registry()
    state_manager = _get_state_manager()

    if method == "GET":
        snap_count = sync_live_snapshots(state_manager)
        return _json_response(
            start_response,
            "200 OK",
            {
                "ok": True,
                "service": "first-wave-alert-webhook",
                "streams": len(registry.streams),
                "snapshots_loaded": snap_count,
                "bot_configured": bool(settings.telegram_bot_token),
            },
        )

    if method != "POST":
        return _json_response(start_response, "405 Method Not Allowed", {"ok": False, "error": "method_not_allowed"})

    # Optional webhook secret token verification
    expected_secret = os.getenv("WEBHOOK_SECRET_TOKEN", "").strip()
    if expected_secret:
        received_secret = str(environ.get("HTTP_X_TELEGRAM_BOT_API_SECRET_TOKEN", "")).strip()
        if received_secret != expected_secret:
            return _json_response(start_response, "403 Forbidden", {"ok": False, "error": "forbidden"})

    try:
        content_length = int(environ.get("CONTENT_LENGTH") or 0)
    except ValueError:
        content_length = 0

    raw_body = environ["wsgi.input"].read(content_length) if content_length > 0 else b""
    try:
        update = json.loads(raw_body.decode("utf-8")) if raw_body else {}
    except Exception:
        return _json_response(start_response, "400 Bad Request", {"ok": False, "error": "invalid_json"})

    if not isinstance(update, dict):
        return _json_response(start_response, "200 OK", {"ok": True, "ignored": True})

    try:
        result = handle_telegram_update(
            update,
            settings=settings,
            registry=registry,
            state_manager=state_manager,
        )
        return _json_response(start_response, "200 OK", result)
    except Exception as exc:
        logger.exception("Unhandled error in Telegram webhook: %s", exc)
        # Always return 200 to Telegram so it doesn't endlessly retry a malformed update
        return _json_response(start_response, "200 OK", {"ok": False, "error": "internal_error"})
