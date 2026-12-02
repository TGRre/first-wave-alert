"""Telegram Admin HITL callback handler (getUpdates polling & webhook payload processor)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from src.config import StreamConfig, StreamsRegistry
from src.models import VerificationResult
from src.notifier import DeliveryResult, TelegramNotifier
from src.state import StateManager
from src.verifier import FloodVerifier

logger = logging.getLogger(__name__)

LAST_UPDATE_META_KEY = "telegram_last_update_id"
SUPPORTED_ACTIONS = frozenset({"confirm", "false_alarm"})


@dataclass(frozen=True)
class CallbackActionResult:
    """Outcome of handling one Telegram Admin inline-button callback."""

    update_id: Optional[int]
    callback_query_id: str
    action: str
    stream_id: str
    handled: bool
    message: str
    verification: Optional[VerificationResult] = None
    delivery: Optional[DeliveryResult] = None


def parse_callback_data(raw_data: str) -> Optional[tuple[str, str]]:
    """Parse 'confirm:<stream_id>' or 'false_alarm:<stream_id>' callback payloads."""
    if not raw_data or ":" not in raw_data:
        return None
    action, stream_id = raw_data.split(":", 1)
    action = action.strip()
    stream_id = stream_id.strip()
    if action not in SUPPORTED_ACTIONS or not stream_id:
        return None
    return action, stream_id


class AdminCallbackHandler:
    """Processes Telegram Admin inline-keyboard clicks via getUpdates or webhook updates."""

    def __init__(
        self,
        *,
        registry: StreamsRegistry,
        notifier: TelegramNotifier,
        verifier: FloodVerifier,
        state_manager: StateManager,
        admin_chat_id: Optional[str] = None,
    ) -> None:
        self.registry = registry
        self.notifier = notifier
        self.verifier = verifier
        self.state_manager = state_manager
        self.admin_chat_id = str(admin_chat_id).strip() if admin_chat_id else None
        self._streams_by_id: dict[str, StreamConfig] = {
            s.id: s for s in registry.streams
        }

    def fetch_pending_updates(
        self,
        *,
        timeout_seconds: int = 0,
    ) -> tuple[list[dict[str, Any]], Optional[int]]:
        """Fetch pending Telegram updates using persisted offset without committing yet."""
        last_raw = self.state_manager.get_meta(LAST_UPDATE_META_KEY)
        offset: Optional[int] = None
        if last_raw is not None:
            try:
                offset = int(last_raw) + 1
            except ValueError:
                offset = None

        updates = self.notifier.get_updates(offset=offset, timeout_seconds=timeout_seconds)
        max_update_id: Optional[int] = None
        for update in updates:
            uid = update.get("update_id")
            if isinstance(uid, int):
                max_update_id = uid if max_update_id is None else max(max_update_id, uid)
        return updates, max_update_id

    def commit_update_offset(self, max_update_id: Optional[int]) -> None:
        """Persist highest processed Telegram update_id in SQLite."""
        if max_update_id is not None:
            self.state_manager.set_meta(LAST_UPDATE_META_KEY, str(max_update_id))

    def poll_and_process(
        self,
        *,
        dry_run: bool = False,
        now: Optional[datetime] = None,
    ) -> list[CallbackActionResult]:
        """Fetch pending callback updates from Telegram getUpdates and process each once."""
        updates, max_update_id = self.fetch_pending_updates()
        if not updates:
            return []

        results: list[CallbackActionResult] = []
        for update in updates:
            outcome = self.process_update(update, dry_run=dry_run, now=now)
            if outcome is not None:
                results.append(outcome)

        self.commit_update_offset(max_update_id)
        return results

    def process_update(
        self,
        update: dict[str, Any],
        *,
        dry_run: bool = False,
        now: Optional[datetime] = None,
    ) -> Optional[CallbackActionResult]:
        """Process a single Telegram Update dict (works for both getUpdates and webhooks)."""
        callback = update.get("callback_query")
        if not isinstance(callback, dict):
            return None

        update_id = update.get("update_id") if isinstance(update.get("update_id"), int) else None
        callback_id = str(callback.get("id") or "")
        raw_data = str(callback.get("data") or "")
        parsed = parse_callback_data(raw_data)
        if parsed is None:
            return None

        action, stream_id = parsed

        # Verify admin authorization when ADMIN_CHAT_ID is configured
        if self.admin_chat_id and not self._is_authorized_admin(callback):
            logger.warning(
                "Ignored unauthorized callback '%s' from non-admin Telegram user",
                raw_data,
            )
            if not dry_run and callback_id:
                self.notifier.answer_callback_query(
                    callback_id,
                    text="אין הרשאה לבצע פעולה זו.",
                    show_alert=True,
                )
            return CallbackActionResult(
                update_id=update_id,
                callback_query_id=callback_id,
                action=action,
                stream_id=stream_id,
                handled=False,
                message="unauthorized_sender",
            )

        stream = self._streams_by_id.get(stream_id)
        if stream is None:
            logger.warning("Received callback for unknown stream_id '%s'", stream_id)
            if not dry_run and callback_id:
                self.notifier.answer_callback_query(
                    callback_id,
                    text=f"נחל לא מוכר: {stream_id}",
                    show_alert=True,
                )
            return CallbackActionResult(
                update_id=update_id,
                callback_query_id=callback_id,
                action=action,
                stream_id=stream_id,
                handled=False,
                message="unknown_stream",
            )

        if action == "confirm":
            verification, delivery = self.verifier.confirm_by_admin(
                stream,
                dry_run=dry_run,
                now=now,
            )
            ack_text = (
                "השיטפון כבר אומת בעבר."
                if verification.already_confirmed
                else f"אומת! עדכון שטח פורסם לערוץ עבור {stream.name_he}."
            )
            if not dry_run:
                if callback_id:
                    self.notifier.answer_callback_query(callback_id, text=ack_text)
                self._clear_prompt_buttons(callback)

            return CallbackActionResult(
                update_id=update_id,
                callback_query_id=callback_id,
                action=action,
                stream_id=stream_id,
                handled=True,
                message=ack_text,
                verification=verification,
                delivery=delivery,
            )

        # action == "false_alarm"
        self.verifier.mark_false_alarm(stream, now=now)
        ack_text = f"סומן כהתרעת שווא עבור {stream.name_he} ונרשם ב-events_log.csv."
        if not dry_run:
            if callback_id:
                self.notifier.answer_callback_query(callback_id, text=ack_text)
            self._clear_prompt_buttons(callback)

        return CallbackActionResult(
            update_id=update_id,
            callback_query_id=callback_id,
            action=action,
            stream_id=stream_id,
            handled=True,
            message=ack_text,
        )

    def _is_authorized_admin(self, callback: dict[str, Any]) -> bool:
        expected = self.admin_chat_id
        if not expected:
            return True

        sender = callback.get("from")
        if isinstance(sender, dict) and sender.get("id") is not None:
            if str(sender["id"]) == expected:
                return True

        msg = callback.get("message")
        if isinstance(msg, dict):
            chat = msg.get("chat")
            if isinstance(chat, dict) and chat.get("id") is not None:
                if str(chat["id"]) == expected:
                    return True

        return False

    def _clear_prompt_buttons(self, callback: dict[str, Any]) -> None:
        msg = callback.get("message")
        if not isinstance(msg, dict):
            return
        chat = msg.get("chat")
        chat_id = chat.get("id") if isinstance(chat, dict) else None
        msg_id = msg.get("message_id")
        if chat_id is not None and isinstance(msg_id, int):
            self.notifier.clear_inline_keyboard(chat_id, msg_id)
