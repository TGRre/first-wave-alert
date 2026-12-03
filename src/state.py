"""SQLite stream lifecycle state machine, cooldown tracking, and metadata store."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

from src.models import (
    ConfirmationSource,
    CooldownDecision,
    FloodEvaluation,
    HydrometricReading,
    SoilState,
    SoilStateSource,
    StreamSnapshot,
    StreamState,
    StreamStateRecord,
)

# Columns added in Phase 2 when migrating an existing Phase 1 SQLite database
_PHASE2_MIGRATION_COLUMNS: tuple[tuple[str, str], ...] = (
    ("state", "TEXT NOT NULL DEFAULT 'IDLE'"),
    ("alert_sent_at", "TEXT"),
    ("peak_intensity_mm", "REAL NOT NULL DEFAULT 0.0"),
    ("channel_message_id", "INTEGER"),
    ("admin_message_id", "INTEGER"),
    ("confirmed_at", "TEXT"),
    ("confirmation_source", "TEXT"),
    ("confirmed_flow_m3s", "REAL"),
    ("updated_at", "TEXT"),
    ("active_message_ids", "TEXT NOT NULL DEFAULT '[]'"),
)


class StateManager:
    """Tracks per-stream lifecycle state (IDLE -> WATCH_ALERT_SENT -> CONFIRMED_FLOOD) in SQLite."""

    def __init__(self, db_path: str | Path = Path("data/state.db")) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS stream_alerts (
                    stream_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL DEFAULT 'IDLE',
                    last_alert_at TEXT,
                    alert_sent_at TEXT,
                    peak_intensity_mm REAL NOT NULL DEFAULT 0.0,
                    peak_mm_30m REAL NOT NULL DEFAULT 0.0,
                    peak_mm_60m REAL NOT NULL DEFAULT 0.0,
                    severity TEXT NOT NULL DEFAULT 'unknown',
                    channel_message_id INTEGER,
                    admin_message_id INTEGER,
                    confirmed_at TEXT,
                    confirmation_source TEXT,
                    confirmed_flow_m3s REAL,
                    alert_count INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT,
                    active_message_ids TEXT NOT NULL DEFAULT '[]'
                )
                """
            )
            # Migrate existing Phase 1 DBs transparently
            existing_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(stream_alerts)").fetchall()
            }
            for col_name, col_ddl in _PHASE2_MIGRATION_COLUMNS:
                if col_name not in existing_cols:
                    conn.execute(
                        f"ALTER TABLE stream_alerts ADD COLUMN {col_name} {col_ddl}"
                    )
            # Backfill legacy rows where last_alert_at exists but state is default IDLE
            conn.execute(
                """
                UPDATE stream_alerts
                SET
                    alert_sent_at = COALESCE(alert_sent_at, last_alert_at),
                    peak_intensity_mm = CASE
                        WHEN peak_intensity_mm = 0.0 AND peak_mm_30m > 0.0 THEN peak_mm_30m
                        ELSE peak_intensity_mm
                    END,
                    state = CASE
                        WHEN state = 'IDLE' AND last_alert_at IS NOT NULL THEN 'WATCH_ALERT_SENT'
                        ELSE state
                    END
                WHERE last_alert_at IS NOT NULL
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alert_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    stream_id TEXT NOT NULL,
                    sent_at TEXT NOT NULL,
                    peak_mm_30m REAL NOT NULL,
                    peak_mm_60m REAL NOT NULL,
                    severity TEXT NOT NULL,
                    is_escalation INTEGER NOT NULL DEFAULT 0,
                    event_type TEXT NOT NULL DEFAULT 'WATCH_ALERT_SENT',
                    channel_message_id INTEGER
                )
                """
            )
            history_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(alert_history)").fetchall()
            }
            if "event_type" not in history_cols:
                conn.execute(
                    "ALTER TABLE alert_history ADD COLUMN event_type TEXT NOT NULL DEFAULT 'WATCH_ALERT_SENT'"
                )
            if "channel_message_id" not in history_cols:
                conn.execute(
                    "ALTER TABLE alert_history ADD COLUMN channel_message_id INTEGER"
                )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bot_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS stream_snapshots (
                    stream_id TEXT PRIMARY KEY,
                    evaluated_at TEXT NOT NULL,
                    should_alert INTEGER NOT NULL,
                    soil_state TEXT NOT NULL,
                    soil_state_source TEXT NOT NULL,
                    soil_moisture REAL,
                    antecedent_48h_mm REAL NOT NULL,
                    peak_mm_30m REAL NOT NULL,
                    peak_mm_60m REAL NOT NULL,
                    active_min_mm_30m REAL NOT NULL,
                    active_min_mm_60m REAL NOT NULL,
                    rss_active INTEGER NOT NULL DEFAULT 0,
                    rss_title TEXT,
                    eta_earliest TEXT,
                    eta_latest TEXT,
                    stations_json TEXT NOT NULL DEFAULT '[]',
                    flow_m3s REAL,
                    water_level_cm REAL,
                    flow_measured_at TEXT,
                    flow_station_name_he TEXT
                )
                """
            )
            snapshot_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(stream_snapshots)").fetchall()
            }
            for col_name, col_ddl in (
                ("flow_m3s", "REAL"),
                ("water_level_cm", "REAL"),
                ("flow_measured_at", "TEXT"),
                ("flow_station_name_he", "TEXT"),
            ):
                if col_name not in snapshot_cols:
                    conn.execute(
                        f"ALTER TABLE stream_snapshots ADD COLUMN {col_name} {col_ddl}"
                    )

    def get_last_alert(self, stream_id: str) -> Optional[dict[str, object]]:
        """Return the raw stream_alerts row as a dict, or None if absent."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM stream_alerts WHERE stream_id = ?",
                (stream_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_stream_state(self, stream_id: str) -> StreamStateRecord:
        """Return the typed StreamStateRecord for a stream (defaults to IDLE if absent)."""
        row = self.get_last_alert(stream_id)
        if row is None:
            return StreamStateRecord(stream_id=stream_id, state=StreamState.IDLE)
        return _row_to_state_record(row)

    def check_cooldown(
        self,
        stream_id: str,
        *,
        cooldown_minutes: int,
        current_peak_mm_30m: float,
        current_peak_mm_60m: float,
        flow_active: bool = False,
        now: Optional[datetime] = None,
    ) -> CooldownDecision:
        """Evaluate whether a triggered stream may send a watch alert or is suppressed.

        Lifecycle rules:
          - IDLE: allowed immediately (`first_alert` / `idle`).
          - CONFIRMED_FLOOD: NEVER re-triggers WATCH_ALERT_SENT while flow is active or
            until cooldown expires (even if rainfall spikes). Once cooldown expires AND
            flow subsides (`flow_active=False`), a new watch alert is allowed.
          - WATCH_ALERT_SENT: suppressed during cooldown unless rainfall intensity at least
            doubles (>= 2.0x on 30m or 60m peak -> Escalation Override).
        """
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        record = self.get_stream_state(stream_id)

        if record.state == StreamState.IDLE:
            return CooldownDecision(
                should_send=True,
                is_escalation=False,
                reason="first_alert",
            )

        if record.state == StreamState.CONFIRMED_FLOOD:
            if flow_active:
                return CooldownDecision(
                    should_send=False,
                    is_escalation=False,
                    reason="confirmed_flood_flow_active",
                    minutes_remaining=float(cooldown_minutes),
                )

            anchor = _latest_timestamp(record.confirmed_at, record.alert_sent_at)
            if anchor is not None:
                elapsed_minutes = (ref_now - anchor).total_seconds() / 60.0
                if elapsed_minutes < cooldown_minutes:
                    return CooldownDecision(
                        should_send=False,
                        is_escalation=False,
                        reason="confirmed_flood_cooldown_active",
                        minutes_remaining=round(max(0.0, cooldown_minutes - elapsed_minutes), 1),
                    )
            return CooldownDecision(
                should_send=True,
                is_escalation=False,
                reason="cooldown_expired",
            )

        # WATCH_ALERT_SENT state
        last_at = record.alert_sent_at
        if last_at is None:
            return CooldownDecision(
                should_send=True,
                is_escalation=False,
                reason="first_alert",
            )

        elapsed_minutes = (ref_now - last_at).total_seconds() / 60.0
        if elapsed_minutes >= cooldown_minutes:
            return CooldownDecision(
                should_send=True,
                is_escalation=False,
                reason="cooldown_expired",
            )

        remaining = max(0.0, cooldown_minutes - elapsed_minutes)
        prev_30m = record.peak_mm_30m
        prev_60m = record.peak_mm_60m

        doubled_30m = prev_30m > 0 and current_peak_mm_30m >= (2.0 * prev_30m)
        doubled_60m = prev_60m > 0 and current_peak_mm_60m >= (2.0 * prev_60m)

        if doubled_30m or doubled_60m:
            return CooldownDecision(
                should_send=True,
                is_escalation=True,
                reason="escalation_intensity_doubled",
                minutes_remaining=round(remaining, 1),
            )

        return CooldownDecision(
            should_send=False,
            is_escalation=False,
            reason="cooldown_active",
            minutes_remaining=round(remaining, 1),
        )

    def record_alert(
        self,
        evaluation: FloodEvaluation,
        *,
        sent_at: Optional[datetime] = None,
        channel_message_id: Optional[int] = None,
        admin_message_id: Optional[int] = None,
    ) -> StreamStateRecord:
        """Transition stream to WATCH_ALERT_SENT and persist alert details."""
        ts = _ensure_utc(sent_at or datetime.now(timezone.utc)).isoformat()
        severity_val = evaluation.severity.value if evaluation.severity else "unknown"
        peak_intensity = round(max(evaluation.peak_mm_30m, evaluation.peak_mm_60m), 2)
        active_ids = self.get_active_alert_message_ids(evaluation.stream_id)
        if channel_message_id is not None and channel_message_id not in active_ids:
            active_ids.append(channel_message_id)
        active_ids_json = json.dumps(active_ids)

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO stream_alerts (
                    stream_id, state, last_alert_at, alert_sent_at,
                    peak_intensity_mm, peak_mm_30m, peak_mm_60m, severity,
                    channel_message_id, admin_message_id,
                    confirmed_at, confirmation_source, confirmed_flow_m3s,
                    alert_count, updated_at, active_message_ids
                ) VALUES (?, 'WATCH_ALERT_SENT', ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, 1, ?, ?)
                ON CONFLICT(stream_id) DO UPDATE SET
                    state = 'WATCH_ALERT_SENT',
                    last_alert_at = excluded.last_alert_at,
                    alert_sent_at = excluded.alert_sent_at,
                    peak_intensity_mm = excluded.peak_intensity_mm,
                    peak_mm_30m = excluded.peak_mm_30m,
                    peak_mm_60m = excluded.peak_mm_60m,
                    severity = excluded.severity,
                    channel_message_id = COALESCE(excluded.channel_message_id, stream_alerts.channel_message_id),
                    admin_message_id = COALESCE(excluded.admin_message_id, stream_alerts.admin_message_id),
                    confirmed_at = NULL,
                    confirmation_source = NULL,
                    confirmed_flow_m3s = NULL,
                    alert_count = stream_alerts.alert_count + 1,
                    updated_at = excluded.updated_at,
                    active_message_ids = excluded.active_message_ids
                """,
                (
                    evaluation.stream_id,
                    ts,
                    ts,
                    peak_intensity,
                    evaluation.peak_mm_30m,
                    evaluation.peak_mm_60m,
                    severity_val,
                    channel_message_id,
                    admin_message_id,
                    ts,
                    active_ids_json,
                ),
            )
            conn.execute(
                """
                INSERT INTO alert_history (
                    stream_id, sent_at, peak_mm_30m, peak_mm_60m, severity,
                    is_escalation, event_type, channel_message_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evaluation.stream_id,
                    ts,
                    evaluation.peak_mm_30m,
                    evaluation.peak_mm_60m,
                    severity_val,
                    1 if evaluation.is_escalation else 0,
                    StreamState.WATCH_ALERT_SENT.value,
                    channel_message_id,
                ),
            )

        return self.get_stream_state(evaluation.stream_id)

    def update_admin_message_id(self, stream_id: str, admin_message_id: int) -> None:
        """Attach the private Telegram admin verification prompt message ID."""
        with self._connect() as conn:
            conn.execute(
                "UPDATE stream_alerts SET admin_message_id = ? WHERE stream_id = ?",
                (admin_message_id, stream_id),
            )

    def get_active_alert_message_ids(self, stream_id: str) -> list[int]:
        """Return all stored, not-yet-deleted Telegram channel alert message IDs for a stream."""
        row = self.get_last_alert(stream_id)
        if row is None:
            return []
        ids: list[int] = []
        raw_list = row.get("active_message_ids")
        if raw_list:
            try:
                parsed = json.loads(str(raw_list))
                if isinstance(parsed, list):
                    for item in parsed:
                        try:
                            val = int(item)
                            if val not in ids:
                                ids.append(val)
                        except (TypeError, ValueError):
                            pass
            except json.JSONDecodeError:
                pass
        legacy_id = row.get("channel_message_id")
        if legacy_id is not None:
            try:
                val = int(legacy_id)
                if val not in ids:
                    ids.append(val)
            except (TypeError, ValueError):
                pass
        return ids

    def remove_active_alert_message_ids(self, stream_id: str, deleted_ids: list[int]) -> None:
        """Remove deleted channel alert message IDs from stream_alerts."""
        if not deleted_ids:
            return
        deleted_set = set(deleted_ids)
        remaining = [mid for mid in self.get_active_alert_message_ids(stream_id) if mid not in deleted_set]
        new_primary = remaining[-1] if remaining else None
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE stream_alerts
                SET channel_message_id = ?, active_message_ids = ?
                WHERE stream_id = ?
                """,
                (new_primary, json.dumps(remaining), stream_id),
            )

    def transition_to_confirmed(
        self,
        stream_id: str,
        *,
        source: ConfirmationSource,
        confirmed_at: Optional[datetime] = None,
        flow_m3s: Optional[float] = None,
        channel_message_id: Optional[int] = None,
    ) -> StreamStateRecord:
        """Transition stream (from IDLE or WATCH_ALERT_SENT) to CONFIRMED_FLOOD."""
        ts = _ensure_utc(confirmed_at or datetime.now(timezone.utc)).isoformat()
        existing = self.get_stream_state(stream_id)
        active_ids = self.get_active_alert_message_ids(stream_id)
        if channel_message_id is not None and channel_message_id not in active_ids:
            active_ids.append(channel_message_id)
        active_ids_json = json.dumps(active_ids)

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO stream_alerts (
                    stream_id, state, last_alert_at, alert_sent_at,
                    peak_intensity_mm, peak_mm_30m, peak_mm_60m, severity,
                    channel_message_id, confirmed_at, confirmation_source,
                    confirmed_flow_m3s, alert_count, updated_at, active_message_ids
                ) VALUES (?, 'CONFIRMED_FLOOD', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                ON CONFLICT(stream_id) DO UPDATE SET
                    state = 'CONFIRMED_FLOOD',
                    confirmed_at = excluded.confirmed_at,
                    confirmation_source = excluded.confirmation_source,
                    confirmed_flow_m3s = COALESCE(excluded.confirmed_flow_m3s, stream_alerts.confirmed_flow_m3s),
                    channel_message_id = COALESCE(stream_alerts.channel_message_id, excluded.channel_message_id),
                    updated_at = excluded.updated_at,
                    active_message_ids = excluded.active_message_ids
                """,
                (
                    stream_id,
                    existing.alert_sent_at.isoformat() if existing.alert_sent_at else ts,
                    existing.alert_sent_at.isoformat() if existing.alert_sent_at else None,
                    existing.peak_intensity_mm,
                    existing.peak_mm_30m,
                    existing.peak_mm_60m,
                    existing.severity or "confirmed",
                    channel_message_id,
                    ts,
                    source.value,
                    flow_m3s,
                    ts,
                    active_ids_json,
                ),
            )
            conn.execute(
                """
                INSERT INTO alert_history (
                    stream_id, sent_at, peak_mm_30m, peak_mm_60m, severity,
                    is_escalation, event_type, channel_message_id
                ) VALUES (?, ?, ?, ?, ?, 0, ?, ?)
                """,
                (
                    stream_id,
                    ts,
                    existing.peak_mm_30m,
                    existing.peak_mm_60m,
                    source.value,
                    StreamState.CONFIRMED_FLOOD.value,
                    existing.channel_message_id or channel_message_id,
                ),
            )

        return self.get_stream_state(stream_id)

    def transition_to_idle(
        self,
        stream_id: str,
        *,
        updated_at: Optional[datetime] = None,
    ) -> StreamStateRecord:
        """Transition an existing stream back to IDLE."""
        ts = _ensure_utc(updated_at or datetime.now(timezone.utc)).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE stream_alerts
                SET
                    state = 'IDLE',
                    confirmed_at = NULL,
                    confirmation_source = NULL,
                    confirmed_flow_m3s = NULL,
                    updated_at = ?
                WHERE stream_id = ?
                """,
                (ts, stream_id),
            )
        return self.get_stream_state(stream_id)

    def maybe_subside_to_idle(
        self,
        stream_id: str,
        *,
        cooldown_minutes: int,
        flow_active: bool = False,
        now: Optional[datetime] = None,
    ) -> bool:
        """Automatically transition stream back to IDLE if cooldown expired and flow subsided."""
        record = self.get_stream_state(stream_id)
        if record.state == StreamState.IDLE:
            return False
        if flow_active:
            return False

        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        anchor = _latest_timestamp(record.confirmed_at, record.alert_sent_at)
        if anchor is None:
            self.transition_to_idle(stream_id, updated_at=ref_now)
            return True

        elapsed_minutes = (ref_now - anchor).total_seconds() / 60.0
        if elapsed_minutes >= cooldown_minutes:
            self.transition_to_idle(stream_id, updated_at=ref_now)
            return True
        return False

    def get_meta(self, key: str) -> Optional[str]:
        """Read a persisted key-value metadata item (e.g., Telegram last_update_id)."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value FROM bot_meta WHERE key = ?",
                (key,),
            ).fetchone()
        return str(row["value"]) if row is not None else None

    def set_meta(self, key: str, value: str) -> None:
        """Persist a key-value metadata item."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO bot_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )

    def save_snapshot(
        self,
        evaluation: FloodEvaluation,
        *,
        hydrometric_reading: Optional[HydrometricReading] = None,
    ) -> None:
        """Persist the latest hydrological evaluation snapshot for interactive bot queries."""
        stations_payload = [
            {
                "station_id": m.station_id,
                "name_he": m.station_name_he,
                "mm_30m": m.mm_30m,
                "mm_60m": m.mm_60m,
                "antecedent_48h_mm": m.antecedent_48h_mm,
                "triggered": m.triggered,
            }
            for m in evaluation.station_metrics
        ]
        flow_m3s = hydrometric_reading.flow_m3s if hydrometric_reading is not None else None
        water_level_cm = (
            hydrometric_reading.water_level_cm if hydrometric_reading is not None else None
        )
        flow_measured_at = (
            hydrometric_reading.timestamp.isoformat()
            if hydrometric_reading is not None
            else None
        )
        flow_station_name_he = (
            hydrometric_reading.station_name_he if hydrometric_reading is not None else None
        )
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO stream_snapshots (
                    stream_id, evaluated_at, should_alert, soil_state, soil_state_source,
                    soil_moisture, antecedent_48h_mm, peak_mm_30m, peak_mm_60m,
                    active_min_mm_30m, active_min_mm_60m, rss_active, rss_title,
                    eta_earliest, eta_latest, stations_json,
                    flow_m3s, water_level_cm, flow_measured_at, flow_station_name_he
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(stream_id) DO UPDATE SET
                    evaluated_at = excluded.evaluated_at,
                    should_alert = excluded.should_alert,
                    soil_state = excluded.soil_state,
                    soil_state_source = excluded.soil_state_source,
                    soil_moisture = excluded.soil_moisture,
                    antecedent_48h_mm = excluded.antecedent_48h_mm,
                    peak_mm_30m = excluded.peak_mm_30m,
                    peak_mm_60m = excluded.peak_mm_60m,
                    active_min_mm_30m = excluded.active_min_mm_30m,
                    active_min_mm_60m = excluded.active_min_mm_60m,
                    rss_active = excluded.rss_active,
                    rss_title = excluded.rss_title,
                    eta_earliest = excluded.eta_earliest,
                    eta_latest = excluded.eta_latest,
                    stations_json = excluded.stations_json,
                    flow_m3s = excluded.flow_m3s,
                    water_level_cm = excluded.water_level_cm,
                    flow_measured_at = excluded.flow_measured_at,
                    flow_station_name_he = excluded.flow_station_name_he
                """,
                (
                    evaluation.stream_id,
                    evaluation.evaluated_at.isoformat(),
                    1 if evaluation.should_alert else 0,
                    evaluation.soil_state.value,
                    evaluation.soil_state_source.value,
                    evaluation.soil_moisture_0_to_7cm,
                    evaluation.antecedent_48h_mm,
                    evaluation.peak_mm_30m,
                    evaluation.peak_mm_60m,
                    evaluation.active_min_mm_30m,
                    evaluation.active_min_mm_60m,
                    1 if evaluation.rss_warning.active else 0,
                    evaluation.rss_warning.matched_title,
                    evaluation.eta_earliest.isoformat() if evaluation.eta_earliest else None,
                    evaluation.eta_latest.isoformat() if evaluation.eta_latest else None,
                    json.dumps(stations_payload, ensure_ascii=False),
                    flow_m3s,
                    water_level_cm,
                    flow_measured_at,
                    flow_station_name_he,
                ),
            )

    def get_snapshot(self, stream_id: str) -> Optional[StreamSnapshot]:
        """Return the latest saved StreamSnapshot for a stream, or None."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM stream_snapshots WHERE stream_id = ?",
                (stream_id,),
            ).fetchone()
        return _row_to_snapshot(dict(row)) if row is not None else None

    def get_all_snapshots(self) -> dict[str, StreamSnapshot]:
        """Return all saved StreamSnapshots keyed by stream_id."""
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM stream_snapshots").fetchall()
        result: dict[str, StreamSnapshot] = {}
        for row in rows:
            snap = _row_to_snapshot(dict(row))
            if snap is not None:
                result[snap.stream_id] = snap
        return result

    def export_live_data(self) -> dict[str, object]:
        """Export all persisted snapshots, stream lifecycle states, and safe dashboard metadata."""
        exported_meta_keys = ("channel_dashboard_message_id", "bot_username")
        with self._connect() as conn:
            snap_rows = [dict(r) for r in conn.execute("SELECT * FROM stream_snapshots").fetchall()]
            state_rows = [dict(r) for r in conn.execute("SELECT * FROM stream_alerts").fetchall()]
            meta_rows = conn.execute(
                "SELECT key, value FROM bot_meta WHERE key IN (?, ?)",
                exported_meta_keys,
            ).fetchall()
            meta = {str(r["key"]): str(r["value"]) for r in meta_rows}
        return {
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "snapshots": snap_rows,
            "states": state_rows,
            "meta": meta,
        }

    def import_live_data(self, payload: dict[str, object]) -> int:
        """Hydrate snapshots, stream lifecycle states, and safe metadata from an exported JSON payload."""
        snap_rows = payload.get("snapshots")
        state_rows = payload.get("states")
        meta_map = payload.get("meta")
        loaded = 0
        with self._connect() as conn:
            if isinstance(snap_rows, list):
                for row in snap_rows:
                    if not isinstance(row, dict) or not row.get("stream_id"):
                        continue
                    conn.execute(
                        """
                        INSERT INTO stream_snapshots (
                            stream_id, evaluated_at, should_alert, soil_state, soil_state_source,
                            soil_moisture, antecedent_48h_mm, peak_mm_30m, peak_mm_60m,
                            active_min_mm_30m, active_min_mm_60m, rss_active, rss_title,
                            eta_earliest, eta_latest, stations_json,
                            flow_m3s, water_level_cm, flow_measured_at, flow_station_name_he
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(stream_id) DO UPDATE SET
                            evaluated_at = excluded.evaluated_at,
                            should_alert = excluded.should_alert,
                            soil_state = excluded.soil_state,
                            soil_state_source = excluded.soil_state_source,
                            soil_moisture = excluded.soil_moisture,
                            antecedent_48h_mm = excluded.antecedent_48h_mm,
                            peak_mm_30m = excluded.peak_mm_30m,
                            peak_mm_60m = excluded.peak_mm_60m,
                            active_min_mm_30m = excluded.active_min_mm_30m,
                            active_min_mm_60m = excluded.active_min_mm_60m,
                            rss_active = excluded.rss_active,
                            rss_title = excluded.rss_title,
                            eta_earliest = excluded.eta_earliest,
                            eta_latest = excluded.eta_latest,
                            stations_json = excluded.stations_json,
                            flow_m3s = excluded.flow_m3s,
                            water_level_cm = excluded.water_level_cm,
                            flow_measured_at = excluded.flow_measured_at,
                            flow_station_name_he = excluded.flow_station_name_he
                        """,
                        (
                            str(row["stream_id"]),
                            str(row.get("evaluated_at") or datetime.now(timezone.utc).isoformat()),
                            int(bool(row.get("should_alert"))),
                            str(row.get("soil_state") or SoilState.DRY.value),
                            str(row.get("soil_state_source") or SoilStateSource.DRY.value),
                            row.get("soil_moisture"),
                            float(row.get("antecedent_48h_mm") or 0.0),
                            float(row.get("peak_mm_30m") or 0.0),
                            float(row.get("peak_mm_60m") or 0.0),
                            float(row.get("active_min_mm_30m") or 0.0),
                            float(row.get("active_min_mm_60m") or 0.0),
                            int(bool(row.get("rss_active"))),
                            row.get("rss_title"),
                            row.get("eta_earliest"),
                            row.get("eta_latest"),
                            str(row.get("stations_json") or "[]"),
                            row.get("flow_m3s"),
                            row.get("water_level_cm"),
                            row.get("flow_measured_at"),
                            row.get("flow_station_name_he"),
                        ),
                    )
                    loaded += 1

            if isinstance(state_rows, list):
                for row in state_rows:
                    if not isinstance(row, dict) or not row.get("stream_id"):
                        continue
                    conn.execute(
                        """
                        INSERT INTO stream_alerts (
                            stream_id, state, last_alert_at, alert_sent_at,
                            peak_intensity_mm, peak_mm_30m, peak_mm_60m, severity,
                            channel_message_id, admin_message_id,
                            confirmed_at, confirmation_source, confirmed_flow_m3s,
                            alert_count, updated_at, active_message_ids
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(stream_id) DO UPDATE SET
                            state = excluded.state,
                            last_alert_at = excluded.last_alert_at,
                            alert_sent_at = excluded.alert_sent_at,
                            peak_intensity_mm = excluded.peak_intensity_mm,
                            peak_mm_30m = excluded.peak_mm_30m,
                            peak_mm_60m = excluded.peak_mm_60m,
                            severity = excluded.severity,
                            channel_message_id = excluded.channel_message_id,
                            admin_message_id = excluded.admin_message_id,
                            confirmed_at = excluded.confirmed_at,
                            confirmation_source = excluded.confirmation_source,
                            confirmed_flow_m3s = excluded.confirmed_flow_m3s,
                            alert_count = excluded.alert_count,
                            updated_at = excluded.updated_at,
                            active_message_ids = excluded.active_message_ids
                        """,
                        (
                            str(row["stream_id"]),
                            str(row.get("state") or StreamState.IDLE.value),
                            row.get("last_alert_at"),
                            row.get("alert_sent_at"),
                            float(row.get("peak_intensity_mm") or 0.0),
                            float(row.get("peak_mm_30m") or 0.0),
                            float(row.get("peak_mm_60m") or 0.0),
                            str(row.get("severity") or "unknown"),
                            row.get("channel_message_id"),
                            row.get("admin_message_id"),
                            row.get("confirmed_at"),
                            row.get("confirmation_source"),
                            row.get("confirmed_flow_m3s"),
                            int(row.get("alert_count") or 0),
                            row.get("updated_at"),
                            str(row.get("active_message_ids") or "[]"),
                        ),
                    )

            if isinstance(meta_map, dict):
                for key in ("channel_dashboard_message_id", "bot_username"):
                    val = meta_map.get(key)
                    if val is not None and str(val).strip():
                        conn.execute(
                            """
                            INSERT INTO bot_meta (key, value) VALUES (?, ?)
                            ON CONFLICT(key) DO UPDATE SET value = excluded.value
                            """,
                            (key, str(val).strip()),
                        )
        return loaded

    def reset(self, stream_id: Optional[str] = None) -> None:
        """Clear saved alert state for a specific stream or all streams."""
        with self._connect() as conn:
            if stream_id:
                conn.execute("DELETE FROM stream_alerts WHERE stream_id = ?", (stream_id,))
            else:
                conn.execute("DELETE FROM stream_alerts")


def _row_to_state_record(row: dict[str, object]) -> StreamStateRecord:
    raw_state = str(row.get("state") or StreamState.IDLE.value)
    try:
        state = StreamState(raw_state)
    except ValueError:
        state = StreamState.IDLE

    raw_alert_at = row.get("alert_sent_at") or row.get("last_alert_at")
    return StreamStateRecord(
        stream_id=str(row["stream_id"]),
        state=state,
        alert_sent_at=_parse_iso_opt(raw_alert_at),
        confirmed_at=_parse_iso_opt(row.get("confirmed_at")),
        peak_intensity_mm=float(row.get("peak_intensity_mm") or 0.0),
        peak_mm_30m=float(row.get("peak_mm_30m") or 0.0),
        peak_mm_60m=float(row.get("peak_mm_60m") or 0.0),
        severity=str(row["severity"]) if row.get("severity") is not None else None,
        channel_message_id=(
            int(row["channel_message_id"])
            if row.get("channel_message_id") is not None
            else None
        ),
        admin_message_id=(
            int(row["admin_message_id"])
            if row.get("admin_message_id") is not None
            else None
        ),
        confirmation_source=(
            str(row["confirmation_source"])
            if row.get("confirmation_source") is not None
            else None
        ),
        confirmed_flow_m3s=(
            float(row["confirmed_flow_m3s"])
            if row.get("confirmed_flow_m3s") is not None
            else None
        ),
        alert_count=int(row.get("alert_count") or 0),
        updated_at=_parse_iso_opt(row.get("updated_at")),
    )


def _row_to_snapshot(row: dict[str, object]) -> Optional[StreamSnapshot]:
    evaluated_at = _parse_iso_opt(row.get("evaluated_at"))
    if evaluated_at is None:
        return None
    try:
        soil_state = SoilState(str(row["soil_state"]))
    except ValueError:
        soil_state = SoilState.DRY
    try:
        soil_source = SoilStateSource(str(row["soil_state_source"]))
    except ValueError:
        soil_source = SoilStateSource.DRY

    stations_summary: tuple[dict[str, object], ...] = ()
    raw_stations = row.get("stations_json")
    if raw_stations:
        try:
            parsed = json.loads(str(raw_stations))
            if isinstance(parsed, list):
                stations_summary = tuple(item for item in parsed if isinstance(item, dict))
        except json.JSONDecodeError:
            stations_summary = ()

    return StreamSnapshot(
        stream_id=str(row["stream_id"]),
        evaluated_at=evaluated_at,
        should_alert=bool(row.get("should_alert")),
        soil_state=soil_state,
        soil_state_source=soil_source,
        soil_moisture_0_to_7cm=(
            float(row["soil_moisture"]) if row.get("soil_moisture") is not None else None
        ),
        antecedent_48h_mm=float(row.get("antecedent_48h_mm") or 0.0),
        peak_mm_30m=float(row.get("peak_mm_30m") or 0.0),
        peak_mm_60m=float(row.get("peak_mm_60m") or 0.0),
        active_min_mm_30m=float(row.get("active_min_mm_30m") or 0.0),
        active_min_mm_60m=float(row.get("active_min_mm_60m") or 0.0),
        rss_active=bool(row.get("rss_active")),
        rss_title=str(row["rss_title"]) if row.get("rss_title") else None,
        eta_earliest=_parse_iso_opt(row.get("eta_earliest")),
        eta_latest=_parse_iso_opt(row.get("eta_latest")),
        stations_summary=stations_summary,
        flow_m3s=(
            float(row["flow_m3s"]) if row.get("flow_m3s") is not None else None
        ),
        water_level_cm=(
            float(row["water_level_cm"]) if row.get("water_level_cm") is not None else None
        ),
        flow_measured_at=_parse_iso_opt(row.get("flow_measured_at")),
        flow_station_name_he=(
            str(row["flow_station_name_he"]) if row.get("flow_station_name_he") else None
        ),
    )


def _parse_iso_opt(value: object) -> Optional[datetime]:
    if not value:
        return None
    try:
        return _ensure_utc(datetime.fromisoformat(str(value)))
    except ValueError:
        return None


def _latest_timestamp(a: Optional[datetime], b: Optional[datetime]) -> Optional[datetime]:
    if a is None:
        return b
    if b is None:
        return a
    return max(a, b)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
