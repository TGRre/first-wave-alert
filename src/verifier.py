"""Real-time flood verification engine (Hydrometric Auto-Confirm & Admin HITL)."""

from __future__ import annotations

import csv
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

from src.clients.water_authority_client import (
    WaterAuthorityClient,
    is_flow_above_threshold,
)
from src.config import StreamConfig
from src.models import (
    ConfirmationSource,
    HydrometricReading,
    StreamState,
    StreamStateRecord,
    VerificationResult,
)
from src.notifier import DeliveryResult, TelegramNotifier
from src.state import StateManager

logger = logging.getLogger(__name__)

EVENTS_LOG_FIELDNAMES: tuple[str, ...] = (
    "logged_at",
    "date",
    "stream_id",
    "stream_name_he",
    "outcome",
    "actual_flood",
    "source",
    "alert_sent_at",
    "peak_mm_30m",
    "peak_mm_60m",
    "confirmed_flow_m3s",
    "notes",
)


def append_event_log(
    log_path: Path,
    *,
    logged_at: datetime,
    stream_id: str,
    stream_name_he: str,
    outcome: str,
    actual_flood: int,
    source: str,
    alert_sent_at: Optional[datetime] = None,
    peak_mm_30m: float = 0.0,
    peak_mm_60m: float = 0.0,
    confirmed_flow_m3s: Optional[float] = None,
    notes: str = "",
    tz_name: str = "Asia/Jerusalem",
) -> None:
    """Append a verified flood or false-alarm outcome row to events_log.csv."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    local_ts = _ensure_utc(logged_at).astimezone(ZoneInfo(tz_name))
    file_exists = log_path.exists() and log_path.stat().st_size > 0

    with log_path.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=EVENTS_LOG_FIELDNAMES)
        if not file_exists:
            writer.writeheader()
        writer.writerow(
            {
                "logged_at": local_ts.isoformat(timespec="seconds"),
                "date": local_ts.strftime("%Y-%m-%d"),
                "stream_id": stream_id,
                "stream_name_he": stream_name_he,
                "outcome": outcome,
                "actual_flood": actual_flood,
                "source": source,
                "alert_sent_at": (
                    _ensure_utc(alert_sent_at).astimezone(ZoneInfo(tz_name)).isoformat(timespec="seconds")
                    if alert_sent_at
                    else ""
                ),
                "peak_mm_30m": f"{peak_mm_30m:.2f}",
                "peak_mm_60m": f"{peak_mm_60m:.2f}",
                "confirmed_flow_m3s": (
                    f"{confirmed_flow_m3s:.3f}" if confirmed_flow_m3s is not None else ""
                ),
                "notes": notes,
            }
        )


class FloodVerifier:
    """Coordinates stream state transitions to CONFIRMED_FLOOD or false-alarm logging."""

    def __init__(
        self,
        *,
        state_manager: StateManager,
        notifier: TelegramNotifier,
        water_authority_client: Optional[WaterAuthorityClient] = None,
        events_log_path: Path = Path("data/events_log.csv"),
        tz_name: str = "Asia/Jerusalem",
    ) -> None:
        self.state_manager = state_manager
        self.notifier = notifier
        self.water_authority_client = water_authority_client
        self.events_log_path = Path(events_log_path)
        self.tz_name = tz_name

    def check_hydrometric_confirmation(
        self,
        stream: StreamConfig,
        *,
        reading: Optional[HydrometricReading] = None,
        dry_run: bool = False,
        now: Optional[datetime] = None,
    ) -> tuple[VerificationResult, Optional[DeliveryResult]]:
        """Auto-confirm a flood if Water Authority flow/level crosses configured threshold.

        Works whether the stream is currently in WATCH_ALERT_SENT or IDLE.
        If the stream is already in CONFIRMED_FLOOD, suppresses duplicate broadcasts.
        """
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        current_state = self.state_manager.get_stream_state(stream.id)

        if reading is None and self.water_authority_client is not None:
            reading = self.water_authority_client.fetch_station_reading(
                stream.hydrometric_station,
                now=ref_now,
            )

        if reading is None:
            return (
                VerificationResult(
                    stream_id=stream.id,
                    previous_state=current_state.state,
                    new_state=current_state.state,
                    confirmed=False,
                    channel_message_id=current_state.channel_message_id,
                    reason="no_hydrometric_reading",
                ),
                None,
            )

        above_threshold, threshold_reason = is_flow_above_threshold(
            reading,
            stream.hydrometric_station,
        )
        if not above_threshold:
            return (
                VerificationResult(
                    stream_id=stream.id,
                    previous_state=current_state.state,
                    new_state=current_state.state,
                    confirmed=False,
                    reading=reading,
                    channel_message_id=current_state.channel_message_id,
                    reason=threshold_reason,
                ),
                None,
            )

        source = (
            ConfirmationSource.MOCK_FLOW
            if reading.is_mock
            else ConfirmationSource.HYDROMETRIC_GAUGE
        )

        if current_state.state == StreamState.CONFIRMED_FLOOD:
            logger.info(
                "Stream %s already in CONFIRMED_FLOOD; skipping duplicate hydrometric broadcast.",
                stream.id,
            )
            return (
                VerificationResult(
                    stream_id=stream.id,
                    previous_state=current_state.state,
                    new_state=StreamState.CONFIRMED_FLOOD,
                    confirmed=True,
                    already_confirmed=True,
                    source=source,
                    reading=reading,
                    channel_message_id=current_state.channel_message_id,
                    reason="already_confirmed",
                ),
                None,
            )

        delivery = self.notifier.send_confirmed_flood_update(
            stream.name_he,
            source=source,
            flow_m3s=reading.flow_m3s,
            level_jump_cm=reading.level_jump_cm,
            station_name_he=reading.station_name_he,
            reply_to_message_id=current_state.channel_message_id,
            dry_run=dry_run,
        )

        updated_state = self.state_manager.transition_to_confirmed(
            stream.id,
            source=source,
            confirmed_at=ref_now,
            flow_m3s=reading.flow_m3s,
            channel_message_id=delivery.message_id,
        )

        if not dry_run:
            append_event_log(
                self.events_log_path,
                logged_at=ref_now,
                stream_id=stream.id,
                stream_name_he=stream.name_he,
                outcome="confirmed_flood",
                actual_flood=1,
                source=source.value,
                alert_sent_at=current_state.alert_sent_at,
                peak_mm_30m=current_state.peak_mm_30m,
                peak_mm_60m=current_state.peak_mm_60m,
                confirmed_flow_m3s=reading.flow_m3s,
                notes=threshold_reason,
                tz_name=self.tz_name,
            )

        logger.info(
            "Auto-confirmed active flood for %s (%s -> CONFIRMED_FLOOD, flow=%s m3/s)",
            stream.id,
            current_state.state.value,
            reading.flow_m3s,
        )
        return (
            VerificationResult(
                stream_id=stream.id,
                previous_state=current_state.state,
                new_state=updated_state.state,
                confirmed=True,
                already_confirmed=False,
                source=source,
                reading=reading,
                channel_message_id=updated_state.channel_message_id,
                reason=threshold_reason,
            ),
            delivery,
        )

    def confirm_by_admin(
        self,
        stream: StreamConfig,
        *,
        dry_run: bool = False,
        now: Optional[datetime] = None,
        notes: str = "Admin Telegram HITL confirmation",
    ) -> tuple[VerificationResult, Optional[DeliveryResult]]:
        """Handle Admin HITL confirmation: transition to CONFIRMED_FLOOD and reply to channel."""
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        current_state = self.state_manager.get_stream_state(stream.id)

        if current_state.state == StreamState.CONFIRMED_FLOOD:
            return (
                VerificationResult(
                    stream_id=stream.id,
                    previous_state=current_state.state,
                    new_state=StreamState.CONFIRMED_FLOOD,
                    confirmed=True,
                    already_confirmed=True,
                    source=ConfirmationSource.ADMIN_HITL,
                    channel_message_id=current_state.channel_message_id,
                    reason="already_confirmed",
                ),
                None,
            )

        delivery = self.notifier.send_confirmed_flood_update(
            stream.name_he,
            source=ConfirmationSource.ADMIN_HITL,
            reply_to_message_id=current_state.channel_message_id,
            dry_run=dry_run,
        )

        updated_state = self.state_manager.transition_to_confirmed(
            stream.id,
            source=ConfirmationSource.ADMIN_HITL,
            confirmed_at=ref_now,
            channel_message_id=delivery.message_id,
        )

        if not dry_run:
            append_event_log(
                self.events_log_path,
                logged_at=ref_now,
                stream_id=stream.id,
                stream_name_he=stream.name_he,
                outcome="confirmed_flood",
                actual_flood=1,
                source=ConfirmationSource.ADMIN_HITL.value,
                alert_sent_at=current_state.alert_sent_at,
                peak_mm_30m=current_state.peak_mm_30m,
                peak_mm_60m=current_state.peak_mm_60m,
                notes=notes,
                tz_name=self.tz_name,
            )

        logger.info(
            "Admin confirmed active flood for %s (%s -> CONFIRMED_FLOOD)",
            stream.id,
            current_state.state.value,
        )
        return (
            VerificationResult(
                stream_id=stream.id,
                previous_state=current_state.state,
                new_state=updated_state.state,
                confirmed=True,
                already_confirmed=False,
                source=ConfirmationSource.ADMIN_HITL,
                channel_message_id=updated_state.channel_message_id,
                reason="admin_confirmed",
            ),
            delivery,
        )

    def mark_false_alarm(
        self,
        stream: StreamConfig,
        *,
        now: Optional[datetime] = None,
        notes: str = "Marked dry / false alarm by Admin HITL",
    ) -> StreamStateRecord:
        """Log a false alarm to events_log.csv and return stream state to IDLE."""
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        current_state = self.state_manager.get_stream_state(stream.id)

        append_event_log(
            self.events_log_path,
            logged_at=ref_now,
            stream_id=stream.id,
            stream_name_he=stream.name_he,
            outcome="false_alarm",
            actual_flood=0,
            source=ConfirmationSource.ADMIN_HITL.value,
            alert_sent_at=current_state.alert_sent_at,
            peak_mm_30m=current_state.peak_mm_30m,
            peak_mm_60m=current_state.peak_mm_60m,
            notes=notes,
            tz_name=self.tz_name,
        )

        updated_state = self.state_manager.transition_to_idle(
            stream.id,
            updated_at=ref_now,
        )
        logger.info("Admin marked false alarm for %s; logged to %s", stream.id, self.events_log_path)
        return updated_state


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
