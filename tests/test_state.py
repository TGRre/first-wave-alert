"""Tests for SQLite cooldown tracking and 2x Escalation Override (src/state.py)."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.models import AlertSeverity, FloodEvaluation, SoilState, SoilStateSource
from src.state import StateManager


def _dummy_eval(
    *,
    stream_id: str = "nahal_og",
    peak_30m: float = 10.0,
    peak_60m: float = 13.0,
    is_escalation: bool = False,
) -> FloodEvaluation:
    return FloodEvaluation(
        stream_id=stream_id,
        stream_name_he="נחל אוג",
        observation_point_name="גשר נחל אוג ליד נבי מוסא",
        evaluated_at=datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc),
        should_alert=True,
        soil_state=SoilState.DRY,
        soil_state_source=SoilStateSource.DRY,
        soil_moisture_0_to_7cm=0.11,
        antecedent_48h_mm=0.0,
        active_min_mm_30m=8.0,
        active_min_mm_60m=12.0,
        peak_mm_30m=peak_30m,
        peak_mm_60m=peak_60m,
        severity=AlertSeverity.MEDIUM,
        is_escalation=is_escalation,
    )


def test_cooldown_suppression_and_expiration(tmp_path: Path) -> None:
    state = StateManager(tmp_path / "state.db")
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    # First alert is allowed
    d1 = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=10.0,
        current_peak_mm_60m=13.0,
        now=t0,
    )
    assert d1.should_send is True
    assert d1.is_escalation is False
    state.record_alert(_dummy_eval(peak_30m=10.0, peak_60m=13.0), sent_at=t0)

    # 30 minutes later with similar intensity -> suppressed
    d2 = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=14.0,
        current_peak_mm_60m=16.0,
        now=t0 + timedelta(minutes=30),
    )
    assert d2.should_send is False
    assert d2.is_escalation is False
    assert d2.minutes_remaining == 150.0

    # After 180 minutes cooldown expires -> allowed normally
    d3 = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=9.0,
        current_peak_mm_60m=12.5,
        now=t0 + timedelta(minutes=181),
    )
    assert d3.should_send is True
    assert d3.is_escalation is False
    assert d3.reason == "cooldown_expired"


def test_escalation_override_when_intensity_doubles(tmp_path: Path) -> None:
    state = StateManager(tmp_path / "state.db")
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    state.record_alert(_dummy_eval(peak_30m=10.5, peak_60m=13.0), sent_at=t0)

    # 20 minutes into cooldown, 30m intensity more than doubles (21.5 >= 2 * 10.5)
    d_esc = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=21.5,
        current_peak_mm_60m=25.0,
        now=t0 + timedelta(minutes=20),
    )
    assert d_esc.should_send is True
    assert d_esc.is_escalation is True
    assert d_esc.reason == "escalation_intensity_doubled"

    # Once escalation is recorded with 21.5 mm, another 22.0 mm 10m later is suppressed
    state.record_alert(_dummy_eval(peak_30m=21.5, peak_60m=25.0, is_escalation=True), sent_at=t0 + timedelta(minutes=20))
    d_after = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=22.0,
        current_peak_mm_60m=26.0,
        now=t0 + timedelta(minutes=30),
    )
    assert d_after.should_send is False


def test_reset_clears_stream_cooldown(tmp_path: Path) -> None:
    state = StateManager(tmp_path / "state.db")
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    state.record_alert(_dummy_eval(), sent_at=t0)
    assert state.get_last_alert("nahal_og") is not None

    state.reset("nahal_og")
    assert state.get_last_alert("nahal_og") is None
