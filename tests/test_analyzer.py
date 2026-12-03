"""Tests for the hydrological rules engine (src/analyzer.py)."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from src.analyzer import evaluate_stream
from src.clients.ims_client import generate_mock_rain_samples
from src.config import StreamConfig, load_streams_config
from src.models import (
    AlertSeverity,
    RainSample,
    RSSWarning,
    SoilMoistureData,
    SoilState,
    SoilStateSource,
)


@pytest.fixture()
def nahal_og() -> StreamConfig:
    registry = load_streams_config(Path("config/streams.yaml"))
    return registry.streams[0]


def _make_series(now: datetime, pairs: list[tuple[int, float]]) -> list[RainSample]:
    """Create RainSample list from (minutes_ago, mm) pairs."""
    return [
        RainSample(timestamp=now - timedelta(minutes=mins_ago), mm=mm)
        for mins_ago, mm in pairs
    ]


def test_dry_soil_rejects_moderate_rain_below_dry_threshold(nahal_og: StreamConfig) -> None:
    """6.6 mm / 30m must NOT trigger when soil is dry (requires 8.0 mm / 30m)."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        nahal_og.stations[0].station_id: _make_series(now, [(20, 2.1), (10, 2.5), (0, 2.0)]),
        nahal_og.stations[1].station_id: [],
    }
    dry_moisture = SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.12)

    ev = evaluate_stream(nahal_og, samples, soil_moisture=dry_moisture, now=now)
    assert ev.soil_state == SoilState.DRY
    assert ev.soil_state_source == SoilStateSource.DRY
    assert ev.should_alert is False
    assert ev.peak_mm_30m == pytest.approx(6.6)


def test_dry_soil_triggers_on_heavy_spike(nahal_og: StreamConfig) -> None:
    """10.8 mm / 30m over Ma'ale Adumim triggers dry-soil alert with 45-90m ETA."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)  # 14:00 Asia/Jerusalem (IST UTC+2)
    samples = {
        nahal_og.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0),
        nahal_og.stations[1].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=1),
    }
    dry_moisture = SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.10)

    ev = evaluate_stream(nahal_og, samples, soil_moisture=dry_moisture, now=now)
    assert ev.should_alert is True
    assert ev.soil_state == SoilState.DRY
    assert ev.severity == AlertSeverity.MEDIUM
    assert len(ev.triggering_stations) == 1
    assert ev.triggering_stations[0].station_id == nahal_og.stations[0].station_id

    # 14:00 IST + 45..90m = 14:45 - 15:30 IST
    assert ev.eta_earliest is not None and ev.eta_latest is not None
    assert ev.eta_earliest.tzinfo == ZoneInfo("Asia/Jerusalem")
    assert ev.eta_earliest.strftime("%H:%M") == "14:45"
    assert ev.eta_latest.strftime("%H:%M") == "15:30"


def test_wet_soil_via_open_meteo_lowers_threshold(nahal_og: StreamConfig) -> None:
    """Same 6.6 mm / 30m DOES trigger when Open-Meteo reports saturated soil (>= 0.15)."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        nahal_og.stations[0].station_id: _make_series(now, [(20, 2.1), (10, 2.5), (0, 2.0)]),
        nahal_og.stations[1].station_id: [],
    }
    wet_moisture = SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.20)

    ev = evaluate_stream(nahal_og, samples, soil_moisture=wet_moisture, now=now)
    assert ev.soil_state == SoilState.WET
    assert ev.soil_state_source == SoilStateSource.OPEN_METEO
    assert ev.active_min_mm_30m == 4.4
    assert ev.active_min_mm_60m == 6.8
    assert ev.should_alert is True
    assert ev.soil_moisture_0_to_7cm == pytest.approx(0.20)


def test_wet_soil_48h_fallback_when_open_meteo_unavailable(nahal_og: StreamConfig) -> None:
    """When Open-Meteo returns None, 48h antecedent rain >= 10 mm activates wet thresholds."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        nahal_og.stations[0].station_id: generate_mock_rain_samples("wet_spike", now=now, station_index=0),
        nahal_og.stations[1].station_id: generate_mock_rain_samples("wet_spike", now=now, station_index=1),
    }

    ev = evaluate_stream(nahal_og, samples, soil_moisture=None, now=now)
    assert ev.soil_state == SoilState.WET
    assert ev.soil_state_source == SoilStateSource.ANTECEDENT_48H
    assert ev.antecedent_48h_mm >= 10.0
    assert ev.should_alert is True
    assert ev.peak_mm_30m == pytest.approx(6.6)


def test_slow_drizzle_15mm_over_6h_is_rejected(nahal_og: StreamConfig) -> None:
    """15 mm of slow drizzle over 6 hours must NOT trigger even when soil becomes saturated."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        nahal_og.stations[0].station_id: generate_mock_rain_samples(
            "slow_drizzle_no_alert", now=now, station_index=0
        ),
        nahal_og.stations[1].station_id: generate_mock_rain_samples(
            "slow_drizzle_no_alert", now=now, station_index=1
        ),
    }
    wet_moisture = SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.35)

    ev = evaluate_stream(nahal_og, samples, soil_moisture=wet_moisture, now=now)
    assert ev.soil_state == SoilState.WET
    assert ev.antecedent_48h_mm >= 10.0
    assert ev.peak_mm_30m < 2.0
    assert ev.peak_mm_60m < 3.0
    assert ev.should_alert is False


def test_ims_rss_warning_boosts_severity(nahal_og: StreamConfig) -> None:
    """Active IMS flood warning boosts MEDIUM -> HIGH and HIGH -> CRITICAL."""
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    rss = RSSWarning(
        active=True,
        matched_title="אזהרה כתומה על שיטפונות במדבר יהודה וים המלח",
        matched_keyword="מדבר יהודה",
    )

    # 1. Medium base (10.8 / 8.0 = 1.35x) -> boosted to HIGH
    med_samples = {
        nahal_og.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0),
        nahal_og.stations[1].station_id: [],
    }
    ev_no_rss = evaluate_stream(nahal_og, med_samples, now=now)
    ev_with_rss = evaluate_stream(nahal_og, med_samples, rss_warning=rss, now=now)
    assert ev_no_rss.severity == AlertSeverity.MEDIUM
    assert ev_with_rss.severity == AlertSeverity.HIGH
    assert ev_with_rss.rss_warning.active is True

    # 2. High base (24.5 / 8.0 = 3.06x) -> boosted to CRITICAL
    high_samples = {
        nahal_og.stations[0].station_id: generate_mock_rain_samples("escalation", now=now, station_index=0),
        nahal_og.stations[1].station_id: [],
    }
    ev_high_no_rss = evaluate_stream(nahal_og, high_samples, now=now)
    ev_high_with_rss = evaluate_stream(nahal_og, high_samples, rss_warning=rss, now=now)
    assert ev_high_no_rss.severity == AlertSeverity.HIGH
    assert ev_high_with_rss.severity == AlertSeverity.CRITICAL


def test_east_jerusalem_eta_window(nahal_og: StreamConfig) -> None:
    """Rain core only over East Jerusalem yields 90-150m ETA to Nabi Musa bridge."""
    now = datetime(2025, 11, 20, 10, 0, tzinfo=timezone.utc)  # 12:00 IST
    samples = {
        nahal_og.stations[0].station_id: [],
        nahal_og.stations[1].station_id: _make_series(now, [(20, 3.0), (10, 3.5), (0, 3.5)]),
    }

    ev = evaluate_stream(nahal_og, samples, now=now)
    assert ev.should_alert is True
    assert ev.triggering_stations[0].station_id == nahal_og.stations[1].station_id
    # 12:00 IST + 90..150m = 13:30 - 14:30 IST
    assert ev.eta_earliest is not None and ev.eta_latest is not None
    assert ev.eta_earliest.strftime("%H:%M") == "13:30"
    assert ev.eta_latest.strftime("%H:%M") == "14:30"


def test_ims_reporting_lag_still_evaluates_full_60m_window_and_rejects_stale_stations() -> None:
    """30m is strictly the most recent 30m, 60m sums all 6x10m buckets despite IMS lag; >60m stale stations reject."""
    from src.analyzer import compute_station_window_stats

    # Live scenario 1: ongoing rain with 25m IMS lag (now=11:15, latest=10:50)
    now = datetime(2026, 12, 3, 9, 15, tzinfo=timezone.utc)
    lagged_samples = _make_series(
        now,
        [
            (75, 0.5),  # 10:00 (30-60m before latest)
            (65, 0.3),  # 10:10
            (55, 0.6),  # 10:20
            (45, 0.1),  # 10:30 (last 30m: 10:30..10:50)
            (35, 0.2),  # 10:40
            (25, 0.1),  # 10:50 (latest published)
        ],
    )
    mm_30m, mm_60m, ant_48h, peak_t = compute_station_window_stats(lagged_samples, now=now)
    # Trailing last 30m = 10:30+10:40+10:50 = 0.4 mm; Full 60m = 1.8 mm!
    assert mm_30m == pytest.approx(0.4)
    assert mm_60m == pytest.approx(1.8)
    assert ant_48h == pytest.approx(0.0)
    assert peak_t == now - timedelta(minutes=25)

    # Live scenario 2: shower stopped 30m ago (4.7 mm in 10:30-10:50, 0.0 mm in 11:00-11:20)
    stopped_samples = _make_series(
        now,
        [
            (80, 2.4),
            (70, 2.2),
            (60, 0.1),
            (50, 0.0),
            (40, 0.0),
            (30, 0.0),  # latest published 30m ago
        ],
    )
    m30, m60, _, m_peak = compute_station_window_stats(stopped_samples, now=now)
    assert m30 == pytest.approx(0.0)
    assert m60 == pytest.approx(4.7)
    assert m_peak == now - timedelta(minutes=60)

    # Stale / offline station (latest reading is 90m old) -> must NOT count as active rain
    stale_samples = _make_series(now, [(110, 4.0), (100, 5.0), (90, 4.0)])
    s30, s60, s48, s_peak = compute_station_window_stats(stale_samples, now=now)
    assert s30 == pytest.approx(0.0)
    assert s60 == pytest.approx(0.0)
    assert s48 == pytest.approx(13.0)
    assert s_peak is None
