"""Hebrew Telegram channel broadcaster, confirmed flood updates, and Admin HITL prompts."""

from __future__ import annotations

import html
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import httpx

from src.clients.http_utils import build_http_client, request_with_retry
from src.models import AlertSeverity, ConfirmationSource, FloodEvaluation

logger = logging.getLogger(__name__)

TELEGRAM_API_BASE = "https://api.telegram.org"
TELEGRAM_CAPTION_LIMIT = 1024

SEVERITY_BADGES: dict[AlertSeverity, str] = {
    AlertSeverity.MEDIUM: "🟡 בינוני",
    AlertSeverity.HIGH: "🟠 גבוה",
    AlertSeverity.CRITICAL: "🔴 גבוה מאוד",
}

SAFETY_DISCLAIMER_HE = (
    "🛡️ <b>אזהרת בטיחות:</b> יש לצפות בשיטפון אך ורק מהגשר או ממקום גבוה ובטוח — "
    "אין לרדת או להיכנס לערוץ הנחל היבש בשום אופן!"
)

ALERT_LEGEND_HE = (
    "ℹ️ <b>הסבר קצר:</b> "
    "30/60 דק' = שיא גשם בחצי שעה ובשעה האחרונה (זהים כשהגשם ירד במטח קצר) | "
    "קרקע ו-48 שע' = רוויה מורידה סף שיטפון | "
    "חלון הגעה = הערכת זמן לגל הראשון | "
    "חומרה: 🟡 בינוני · 🟠 גבוה · 🔴 גבוה מאוד"
)


@dataclass(frozen=True)
class DeliveryResult:
    """Outcome of a notification dispatch (live Telegram or dry-run)."""

    delivered: bool
    method: str  # "sendPhoto" | "sendMessage" | "dry_run" | "failed"
    message_text: str
    message_id: Optional[int] = None
    saved_radar_path: Optional[Path] = None
    error: Optional[str] = None


def _stream_name_with_nahal(name_he: str) -> str:
    """Ensure Hebrew stream name reads naturally after 'ב' without duplicating 'נחל'."""
    cleaned = name_he.strip()
    if cleaned.startswith("נחל "):
        return cleaned
    return f"נחל {cleaned}"


def build_admin_inline_keyboard(stream_id: str) -> dict[str, Any]:
    """Build Telegram inline_keyboard payload for Admin HITL flood verification."""
    return {
        "inline_keyboard": [
            [
                {
                    "text": "✅ אשר שיטפון פעיל (פרסם עדכון לערוץ)",
                    "callback_data": f"confirm:{stream_id}",
                }
            ],
            [
                {
                    "text": "❌ התרעת שווא / יבש (סמן לתחקור)",
                    "callback_data": f"false_alarm:{stream_id}",
                }
            ],
        ]
    }


def build_alert_live_info_keyboard(
    stream_id: str,
    *,
    bot_username: Optional[str] = None,
) -> dict[str, Any]:
    """Build inline keyboard attached to channel watch alerts for live station data."""
    rows: list[list[dict[str, str]]] = []
    cleaned_user = (bot_username or "").lstrip("@").strip()
    if cleaned_user:
        rows.append(
            [
                {
                    "text": "📡 נתונים חיים מכל התחנות באגן (בבוט)",
                    "url": f"https://t.me/{cleaned_user}?start={stream_id}",
                }
            ]
        )
    rows.append(
        [
            {
                "text": '🌧️ תצפיות השמ"ט (חי)',
                "url": "https://ims.gov.il/he/observations",
            },
            {
                "text": "💧 זרימה (רשות המים)",
                "url": "https://hydro.water.gov.il/",
            },
        ]
    )
    return {"inline_keyboard": rows}


def format_hebrew_alert(evaluation: FloodEvaluation) -> str:
    """Build a concise, RTL-friendly Hebrew HTML alert message (<= 1024 chars for photo captions)."""
    stream_name = html.escape(evaluation.stream_name_he)
    obs_point = html.escape(evaluation.observation_point_name)

    if evaluation.is_escalation:
        header = f"🚨 <b>הסלמה בעוצמת הגשם — {stream_name} (גל ראשון)</b>"
    else:
        header = f"🌊 <b>התראת גל ראשון — {stream_name}</b>"

    severity = evaluation.severity or AlertSeverity.MEDIUM
    severity_badge = SEVERITY_BADGES[severity]

    lines: list[str] = [
        header,
        f"📍 <b>נקודת תצפית:</b> {obs_point}",
        f"⚠️ <b>רמת חומרה / ביטחון:</b> {severity_badge}",
    ]

    if evaluation.rss_warning.active:
        raw_title = evaluation.rss_warning.matched_title or "אזהרת שיטפונות באזור"
        trimmed_title = raw_title[:110] + ("..." if len(raw_title) > 110 else "")
        lines.append(f'🏛️ <b>אזהרת השמ"ט פעילה:</b> {html.escape(trimmed_title)}')

    lines.append("")
    lines.append("🌧️ <b>תחנות מדווחות (עוצמת גשם):</b>")
    for st in evaluation.triggering_stations:
        st_name = html.escape(st.station_name_he)
        lines.append(
            f"• {st_name}: <b>{st.mm_30m:.1f} מ\"מ</b> / 30 דק' | <b>{st.mm_60m:.1f} מ\"מ</b> / 60 דק'"
        )

    # Soil state description
    soil_details: list[str] = []
    if evaluation.soil_moisture_0_to_7cm is not None:
        moisture_pct = evaluation.soil_moisture_0_to_7cm * 100.0
        soil_details.append(f"לחות קרקע {moisture_pct:.0f}%")
    soil_details.append(f"48 שע' קודמות: {evaluation.antecedent_48h_mm:.1f} מ\"מ")
    soil_detail_str = f" ({', '.join(soil_details)})"
    lines.append(f"🌱 <b>מצב קרקע:</b> {evaluation.soil_state.value}{soil_detail_str}")

    # ETA window in local Israel clock time
    if evaluation.eta_earliest and evaluation.eta_latest:
        eta_str = (
            f"{evaluation.eta_earliest.strftime('%H:%M')} – "
            f"{evaluation.eta_latest.strftime('%H:%M')}"
        )
        lines.append(f"⏱️ <b>חלון הגעה משוער לגשר (שעון ישראל):</b> <b>{eta_str}</b>")

    lines.append("")
    lines.append(ALERT_LEGEND_HE)
    lines.append("")
    lines.append(SAFETY_DISCLAIMER_HE)

    text = "\n".join(lines)
    if len(text) > TELEGRAM_CAPTION_LIMIT:
        # Preserve header, legend (when space allows), and safety disclaimer while trimming if needed
        allowed = TELEGRAM_CAPTION_LIMIT - len(SAFETY_DISCLAIMER_HE) - 10
        body = text[:allowed].rsplit("\n", 1)[0]
        text = f"{body}\n\n{SAFETY_DISCLAIMER_HE}"
    return text


def format_admin_verification_prompt(
    evaluation: FloodEvaluation,
    *,
    channel_message_id: Optional[int] = None,
) -> str:
    """Format private Admin HITL prompt asking for field confirmation or false-alarm tagging."""
    stream_name = html.escape(evaluation.stream_name_he)
    obs_point = html.escape(evaluation.observation_point_name)
    lines = [
        f"🛠️ <b>אימות אדמין — {stream_name}</b>",
        f"התראת גל ראשון נשלחה לערוץ ({obs_point}).",
        (
            f"🌧️ שיא גשם: <b>{evaluation.peak_mm_30m:.1f} מ\"מ</b> / 30 דק' | "
            f"<b>{evaluation.peak_mm_60m:.1f} מ\"מ</b> / 60 דק'"
        ),
        f"🌱 קרקע: {evaluation.soil_state.value}",
    ]
    if evaluation.eta_earliest and evaluation.eta_latest:
        lines.append(
            f"⏱️ ETA: {evaluation.eta_earliest.strftime('%H:%M')} – {evaluation.eta_latest.strftime('%H:%M')}"
        )
    if channel_message_id is not None:
        lines.append(f"🔗 מזהה הודעה בערוץ: <code>{channel_message_id}</code>")
    lines.append("\nאנא אשר אם התקבל דיווח שטח על זרימה פעילה או סמן כהתרעת שווא:")
    return "\n".join(lines)


def format_confirmed_flood_update(
    stream_name_he: str,
    *,
    source: ConfirmationSource,
    flow_m3s: Optional[float] = None,
    level_jump_cm: Optional[float] = None,
    station_name_he: Optional[str] = None,
) -> str:
    """Format public channel Hebrew message for a confirmed active flood."""
    nahal_label = html.escape(_stream_name_with_nahal(stream_name_he))

    if source == ConfirmationSource.ADMIN_HITL:
        lines = [
            f"🚨 <b>עדכון שטח: השיטפון ב{nahal_label} אומת! זרימה פעילה בערוץ.</b>",
            "",
            SAFETY_DISCLAIMER_HE,
        ]
        return "\n".join(lines)

    # Hydrometric gauge or mock-flow auto-confirmation
    lines = [
        f"🚨 <b>שיטפון מאומת — {nahal_label}! זרימה פעילה נמדדה בערוץ.</b>",
    ]
    if station_name_he:
        lines.append(f"📡 <b>תחנה הידרומטרית (רשות המים):</b> {html.escape(station_name_he)}")
    if flow_m3s is not None:
        lines.append(f"💧 <b>ספיקה נמדדת:</b> <b>{flow_m3s:.2f} מ\"ק/שנייה</b> (m³/s)")
    if level_jump_cm is not None:
        lines.append(f"📈 <b>עליית מפלס:</b> <b>+{level_jump_cm:.1f} ס\"מ</b>")
    if source == ConfirmationSource.MOCK_FLOW:
        lines.append("🧪 <i>(מצב סימולציה — mock-flow)</i>")
    lines.append("")
    lines.append(SAFETY_DISCLAIMER_HE)
    return "\n".join(lines)


class TelegramNotifier:
    """Broadcasts Hebrew flash flood alerts, confirmed flood updates, and Admin HITL prompts."""

    def __init__(
        self,
        bot_token: Optional[str] = None,
        channel_id: Optional[str] = None,
        *,
        admin_chat_id: Optional[str] = None,
        api_base: str = TELEGRAM_API_BASE,
        timeout: float = 20.0,
        max_retries: int = 3,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.bot_token = bot_token
        self.channel_id = channel_id
        self.admin_chat_id = admin_chat_id
        self.api_base = api_base.rstrip("/")
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)
        self._cached_bot_username: Optional[str] = None

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "TelegramNotifier":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def send_alert(
        self,
        evaluation: FloodEvaluation,
        *,
        radar_png: Optional[bytes] = None,
        bot_username: Optional[str] = None,
        dry_run: bool = False,
        output_dir: Path = Path("output"),
    ) -> DeliveryResult:
        """Format and deliver a First Wave watch alert (or save locally in --dry-run mode)."""
        message_text = format_hebrew_alert(evaluation)

        if dry_run:
            saved_path: Optional[Path] = None
            if radar_png:
                output_dir.mkdir(parents=True, exist_ok=True)
                stamp = evaluation.evaluated_at.strftime("%Y%m%d_%H%M%S")
                saved_path = output_dir / f"radar_{evaluation.stream_id}_{stamp}.png"
                saved_path.write_bytes(radar_png)
            return DeliveryResult(
                delivered=True,
                method="dry_run",
                message_text=message_text,
                saved_radar_path=saved_path,
            )

        if not self.bot_token or not self.channel_id:
            err = "BOT_TOKEN and TELEGRAM_CHANNEL_ID must be set to broadcast live alerts."
            logger.error(err)
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=message_text,
                error=err,
            )

        resolved_username = (bot_username or "").lstrip("@") or self.get_bot_username()
        reply_markup = build_alert_live_info_keyboard(
            evaluation.stream_id,
            bot_username=resolved_username,
        )

        if radar_png:
            ok, msg_id, photo_err = self._send_photo(
                message_text,
                radar_png,
                reply_markup=reply_markup,
            )
            if ok:
                return DeliveryResult(
                    delivered=True,
                    method="sendPhoto",
                    message_text=message_text,
                    message_id=msg_id,
                )
            logger.warning(
                "Telegram sendPhoto failed (%s); falling back to sendMessage.", photo_err
            )

        ok, msg_id, msg_err = self._send_message(
            self.channel_id,
            message_text,
            reply_markup=reply_markup,
        )
        if ok:
            return DeliveryResult(
                delivered=True,
                method="sendMessage",
                message_text=message_text,
                message_id=msg_id,
            )

        return DeliveryResult(
            delivered=False,
            method="failed",
            message_text=message_text,
            error=msg_err,
        )

    def send_admin_verification_prompt(
        self,
        evaluation: FloodEvaluation,
        *,
        channel_message_id: Optional[int] = None,
        dry_run: bool = False,
    ) -> Optional[DeliveryResult]:
        """Send private inline-button verification prompt to ADMIN_CHAT_ID."""
        if not self.admin_chat_id and not dry_run:
            logger.debug("ADMIN_CHAT_ID not configured; skipping Admin HITL prompt.")
            return None

        message_text = format_admin_verification_prompt(
            evaluation,
            channel_message_id=channel_message_id,
        )
        reply_markup = build_admin_inline_keyboard(evaluation.stream_id)

        if dry_run:
            return DeliveryResult(
                delivered=True,
                method="dry_run",
                message_text=message_text,
            )

        if not self.bot_token or not self.admin_chat_id:
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=message_text,
                error="BOT_TOKEN and ADMIN_CHAT_ID must be set for Admin HITL prompt.",
            )

        ok, msg_id, err = self._send_message(
            self.admin_chat_id,
            message_text,
            reply_markup=reply_markup,
        )
        if ok:
            return DeliveryResult(
                delivered=True,
                method="sendMessage",
                message_text=message_text,
                message_id=msg_id,
            )
        return DeliveryResult(
            delivered=False,
            method="failed",
            message_text=message_text,
            error=err,
        )

    def send_confirmed_flood_update(
        self,
        stream_name_he: str,
        *,
        source: ConfirmationSource,
        flow_m3s: Optional[float] = None,
        level_jump_cm: Optional[float] = None,
        station_name_he: Optional[str] = None,
        reply_to_message_id: Optional[int] = None,
        dry_run: bool = False,
    ) -> DeliveryResult:
        """Broadcast a 'Confirmed Active Flood' update to the public Telegram channel."""
        message_text = format_confirmed_flood_update(
            stream_name_he,
            source=source,
            flow_m3s=flow_m3s,
            level_jump_cm=level_jump_cm,
            station_name_he=station_name_he,
        )

        if dry_run:
            return DeliveryResult(
                delivered=True,
                method="dry_run",
                message_text=message_text,
            )

        if not self.bot_token or not self.channel_id:
            err = "BOT_TOKEN and TELEGRAM_CHANNEL_ID must be set to broadcast confirmed floods."
            logger.error(err)
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=message_text,
                error=err,
            )

        ok, msg_id, err = self._send_message(
            self.channel_id,
            message_text,
            reply_to_message_id=reply_to_message_id,
        )
        if ok:
            return DeliveryResult(
                delivered=True,
                method="sendMessage",
                message_text=message_text,
                message_id=msg_id,
            )
        return DeliveryResult(
            delivered=False,
            method="failed",
            message_text=message_text,
            error=err,
        )

    def send_chat_message(
        self,
        chat_id: str | int,
        text: str,
        *,
        reply_to_message_id: Optional[int] = None,
        reply_markup: Optional[dict[str, Any]] = None,
        dry_run: bool = False,
    ) -> DeliveryResult:
        """Send an HTML message (with optional inline keyboard) to any Telegram chat."""
        if dry_run:
            return DeliveryResult(
                delivered=True,
                method="dry_run",
                message_text=text,
            )
        if not self.bot_token:
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=text,
                error="BOT_TOKEN must be set to send chat messages.",
            )
        ok, msg_id, err = self._send_message(
            chat_id,
            text,
            reply_to_message_id=reply_to_message_id,
            reply_markup=reply_markup,
        )
        if ok:
            return DeliveryResult(
                delivered=True,
                method="sendMessage",
                message_text=text,
                message_id=msg_id,
            )
        return DeliveryResult(
            delivered=False,
            method="failed",
            message_text=text,
            error=err,
        )

    def get_updates(
        self,
        *,
        offset: Optional[int] = None,
        timeout_seconds: int = 0,
        allowed_updates: tuple[str, ...] = ("callback_query", "message"),
    ) -> list[dict[str, Any]]:
        """Poll Telegram getUpdates for pending messages and callback_query events."""
        if not self.bot_token:
            return []

        url = f"{self.api_base}/bot{self.bot_token}/getUpdates"
        allowed_json = "[" + ",".join(f'"{u}"' for u in allowed_updates) + "]"
        params: dict[str, Any] = {
            "timeout": max(0, timeout_seconds),
            "allowed_updates": allowed_json,
        }
        if offset is not None:
            params["offset"] = offset

        try:
            # Ensure HTTP socket read timeout exceeds Telegram long-polling timeout
            req_timeout = max(20.0, float(timeout_seconds) + 10.0)
            response = request_with_retry(
                self._client,
                "GET",
                url,
                params=params,
                timeout=req_timeout,
                max_retries=self.max_retries,
            )
            if response.status_code == 409:
                logger.info(
                    "Telegram webhook is active (HTTP 409 on getUpdates); skipping polling."
                )
                return []
            if response.status_code != 200:
                logger.warning("Telegram getUpdates returned HTTP %s", response.status_code)
                return []
            body = response.json()
            if not body.get("ok"):
                logger.warning("Telegram getUpdates returned ok=false: %s", body.get("description"))
                return []
            result = body.get("result", [])
            return result if isinstance(result, list) else []
        except Exception as exc:
            logger.warning("Telegram getUpdates failed: %s", exc)
            return []

    def answer_callback_query(
        self,
        callback_query_id: str,
        *,
        text: str = "",
        show_alert: bool = False,
    ) -> bool:
        """Acknowledge an Admin inline keyboard button click in Telegram."""
        if not self.bot_token:
            return False

        url = f"{self.api_base}/bot{self.bot_token}/answerCallbackQuery"
        payload: dict[str, Any] = {
            "callback_query_id": callback_query_id,
            "show_alert": show_alert,
        }
        if text:
            payload["text"] = text[:200]

        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json=payload,
                max_retries=self.max_retries,
            )
            return response.status_code == 200 and bool(response.json().get("ok"))
        except Exception as exc:
            logger.warning("Telegram answerCallbackQuery failed: %s", exc)
            return False

    def get_bot_username(self) -> Optional[str]:
        """Query Telegram getMe once and cache the bot's @username (without '@')."""
        if self._cached_bot_username:
            return self._cached_bot_username
        if not self.bot_token:
            return None

        url = f"{self.api_base}/bot{self.bot_token}/getMe"
        try:
            response = request_with_retry(
                self._client,
                "GET",
                url,
                max_retries=1,
            )
            if response.status_code == 200:
                body = response.json()
                if body.get("ok") and isinstance(body.get("result"), dict):
                    username = body["result"].get("username")
                    if username:
                        self._cached_bot_username = str(username).lstrip("@")
                        return self._cached_bot_username
        except Exception as exc:
            logger.debug("Telegram getMe lookup failed: %s", exc)
        return None

    def edit_message_text(
        self,
        chat_id: str | int,
        message_id: int,
        text: str,
        *,
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> tuple[bool, Optional[str]]:
        """Edit an existing Telegram message text (treats 'message is not modified' as success)."""
        if not self.bot_token:
            return False, "BOT_TOKEN not set"

        url = f"{self.api_base}/bot{self.bot_token}/editMessageText"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json=payload,
                max_retries=self.max_retries,
            )
            body = response.json() if response.content else {}
            if response.status_code == 200 and body.get("ok"):
                return True, None
            desc = str(body.get("description", f"HTTP {response.status_code}"))
            if "message is not modified" in desc.lower():
                return True, None
            return False, desc
        except Exception as exc:
            return False, str(exc)

    def pin_chat_message(
        self,
        chat_id: str | int,
        message_id: int,
        *,
        disable_notification: bool = True,
    ) -> bool:
        """Silently pin a message in a channel/chat."""
        if not self.bot_token:
            return False

        url = f"{self.api_base}/bot{self.bot_token}/pinChatMessage"
        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json={
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "disable_notification": disable_notification,
                },
                max_retries=1,
            )
            return response.status_code == 200 and bool(response.json().get("ok"))
        except Exception as exc:
            logger.warning("Failed to pin dashboard message %s: %s", message_id, exc)
            return False

    def get_pinned_dashboard_message_id(self) -> tuple[bool, Optional[int]]:
        """Query Telegram getChat to locate an already-pinned dashboard message in the channel.

        Returns (checked_ok, message_id):
          - (True, msg_id) if the channel's pinned message is our live status dashboard.
          - (True, None) if getChat succeeded and no dashboard message is currently pinned.
          - (False, None) if getChat failed (network/API error).
        """
        if not self.bot_token or not self.channel_id:
            return False, None

        url = f"{self.api_base}/bot{self.bot_token}/getChat"
        try:
            response = request_with_retry(
                self._client,
                "GET",
                url,
                params={"chat_id": self.channel_id},
                max_retries=1,
            )
            if response.status_code != 200:
                logger.warning("Telegram getChat returned HTTP %s", response.status_code)
                return False, None
            body = response.json()
            if not body.get("ok"):
                logger.warning(
                    "Telegram getChat returned ok=false: %s",
                    body.get("description"),
                )
                return False, None
            result = body.get("result")
            if not isinstance(result, dict):
                return True, None
            pinned = result.get("pinned_message")
            if not isinstance(pinned, dict):
                return True, None
            pinned_text = str(pinned.get("text") or "")
            pinned_id = pinned.get("message_id")
            if "לוח מצב" in pinned_text and pinned_id is not None:
                try:
                    return True, int(pinned_id)
                except (TypeError, ValueError):
                    return True, None
            return True, None
        except Exception as exc:
            logger.warning("Telegram getChat failed: %s", exc)
            return False, None

    def upsert_channel_dashboard(
        self,
        text: str,
        *,
        existing_message_id: Optional[int] = None,
        bot_username: Optional[str] = None,
        dry_run: bool = False,
    ) -> DeliveryResult:
        """Silently edit the pinned live channel dashboard, or post & pin it once if absent."""
        resolved_username = (bot_username or "").lstrip("@") or (
            None if dry_run else self.get_bot_username()
        )
        keyboard_rows: list[list[dict[str, str]]] = [
            [
                {
                    "text": "💧 צפה בזרימה חיה (רשות המים)",
                    "url": "https://hydro.water.gov.il/",
                }
            ]
        ]
        if resolved_username:
            keyboard_rows.append(
                [
                    {
                        "text": "🔍 פירוט תחנות ושאילתות אצל הבוט",
                        "url": f"https://t.me/{resolved_username}?start=status",
                    }
                ]
            )
        reply_markup: Optional[dict[str, Any]] = {"inline_keyboard": keyboard_rows}

        if dry_run:
            return DeliveryResult(
                delivered=True,
                method="dry_run",
                message_text=text,
                message_id=existing_message_id,
            )

        if not self.bot_token or not self.channel_id:
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=text,
                error="BOT_TOKEN and TELEGRAM_CHANNEL_ID must be set to update channel dashboard.",
            )

        # Prefer the channel's currently pinned dashboard message so we always edit it in place
        # even after a cold cache / fresh state.db, and fall back to the saved message_id.
        pinned_ok, pinned_id = self.get_pinned_dashboard_message_id()
        candidate_ids: list[int] = []
        if pinned_id is not None:
            candidate_ids.append(pinned_id)
        if existing_message_id is not None and existing_message_id not in candidate_ids:
            candidate_ids.append(existing_message_id)

        for target_id in candidate_ids:
            ok, edit_err = self.edit_message_text(
                self.channel_id,
                target_id,
                text,
                reply_markup=reply_markup,
            )
            if ok:
                return DeliveryResult(
                    delivered=True,
                    method="editMessageText",
                    message_text=text,
                    message_id=target_id,
                )
            if _is_message_missing_error(edit_err):
                logger.warning(
                    "Channel dashboard message %s no longer exists (%s).",
                    target_id,
                    edit_err,
                )
                continue
            # Never spam the channel with a new summary message when editing fails for
            # permissions, rate-limiting, or transient network reasons.
            logger.error(
                "Could not edit pinned channel dashboard message %s (%s); "
                "skipping sendMessage to avoid posting duplicate summaries "
                "(ensure the bot has 'Edit Messages' permission in the channel).",
                target_id,
                edit_err,
            )
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=text,
                message_id=target_id,
                error=edit_err,
            )

        if not pinned_ok:
            err = "Unable to verify existing pinned dashboard via getChat; refusing to post a duplicate summary."
            logger.warning(err)
            return DeliveryResult(
                delivered=False,
                method="failed",
                message_text=text,
                error=err,
            )

        # Only post & pin a fresh dashboard when none exists in the channel at all.
        ok, msg_id, err = self._send_message(
            self.channel_id,
            text,
            reply_markup=reply_markup,
            disable_notification=True,
        )
        if ok:
            if msg_id is not None:
                pinned = self.pin_chat_message(
                    self.channel_id,
                    msg_id,
                    disable_notification=True,
                )
                if not pinned:
                    logger.warning(
                        "Dashboard message %s posted, but bot lacked permission to pin it automatically.",
                        msg_id,
                    )
            return DeliveryResult(
                delivered=True,
                method="sendMessage",
                message_text=text,
                message_id=msg_id,
            )

        return DeliveryResult(
            delivered=False,
            method="failed",
            message_text=text,
            error=err,
        )

    def delete_message(
        self,
        chat_id: str | int,
        message_id: int,
    ) -> bool:
        """Delete a message from a Telegram channel/chat (treats already-deleted as success)."""
        if not self.bot_token:
            return False

        url = f"{self.api_base}/bot{self.bot_token}/deleteMessage"
        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json={"chat_id": chat_id, "message_id": message_id},
                max_retries=1,
            )
            body = response.json() if response.content else {}
            if response.status_code == 200 and body.get("ok"):
                return True
            desc = str(body.get("description", f"HTTP {response.status_code}"))
            lowered = desc.lower()
            if "message to delete not found" in lowered or "message_id_invalid" in lowered:
                return True
            logger.warning(
                "Failed to delete message %s in %s: %s",
                message_id,
                chat_id,
                desc,
            )
            return False
        except Exception as exc:
            logger.warning("Failed to delete message %s in %s: %s", message_id, chat_id, exc)
            return False

    def clear_inline_keyboard(
        self,
        chat_id: str | int,
        message_id: int,
    ) -> bool:
        """Remove inline keyboard buttons from a handled admin verification message."""
        if not self.bot_token:
            return False

        url = f"{self.api_base}/bot{self.bot_token}/editMessageReplyMarkup"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "reply_markup": {"inline_keyboard": []},
        }
        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json=payload,
                max_retries=1,
            )
            return response.status_code == 200 and bool(response.json().get("ok"))
        except Exception:
            return False

    def _send_photo(
        self,
        caption: str,
        png_bytes: bytes,
        *,
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> tuple[bool, Optional[int], Optional[str]]:
        url = f"{self.api_base}/bot{self.bot_token}/sendPhoto"
        data: dict[str, Any] = {
            "chat_id": self.channel_id,
            "caption": caption,
            "parse_mode": "HTML",
        }
        if reply_markup is not None:
            data["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                data=data,
                files={"photo": ("radar.png", png_bytes, "image/png")},
                max_retries=self.max_retries,
            )
            if response.status_code == 200:
                body = response.json()
                if body.get("ok"):
                    return True, _extract_message_id(body), None
                return False, None, str(body.get("description", "Telegram ok=false"))
            return False, None, f"HTTP {response.status_code}: {response.text[:200]}"
        except Exception as exc:
            return False, None, str(exc)

    def _send_message(
        self,
        chat_id: str | int,
        text: str,
        *,
        reply_to_message_id: Optional[int] = None,
        reply_markup: Optional[dict[str, Any]] = None,
        disable_notification: bool = False,
    ) -> tuple[bool, Optional[int], Optional[str]]:
        url = f"{self.api_base}/bot{self.bot_token}/sendMessage"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if disable_notification:
            payload["disable_notification"] = True
        if reply_to_message_id is not None:
            payload["reply_to_message_id"] = reply_to_message_id
            payload["allow_sending_without_reply"] = True
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        try:
            response = request_with_retry(
                self._client,
                "POST",
                url,
                json=payload,
                max_retries=self.max_retries,
            )
            if response.status_code == 200:
                body = response.json()
                if body.get("ok"):
                    return True, _extract_message_id(body), None
                return False, None, str(body.get("description", "Telegram ok=false"))
            return False, None, f"HTTP {response.status_code}: {response.text[:200]}"
        except Exception as exc:
            return False, None, str(exc)


def _is_message_missing_error(error_desc: Optional[str]) -> bool:
    """Return True only when Telegram confirms the target message no longer exists."""
    if not error_desc:
        return False
    lowered = error_desc.lower()
    return (
        "message to edit not found" in lowered
        or "message_id_invalid" in lowered
    )


def _extract_message_id(body: dict[str, Any]) -> Optional[int]:
    result = body.get("result")
    if isinstance(result, dict) and result.get("message_id") is not None:
        try:
            return int(result["message_id"])
        except (TypeError, ValueError):
            return None
    return None
