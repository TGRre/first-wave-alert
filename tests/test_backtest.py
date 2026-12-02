"""Tests for the historical backtesting engine (backtest.py)."""

import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest

from backtest import (
    EventSimulationResult,
    HistoricalEvent,
    compute_backtest_metrics,
    export_report_csv,
    format_console_report,
    load_historical_events,
    load_or_fetch_event_data,
    run_backtest,
    simulate_event,
)
from src.clients.ims_client import IMSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.config import AppSettings, load_streams_config
from src.models import RainSample, SoilMoistureData, SoilState


def test_compute_backtest_metrics_confusion_matrix_and_lead_time() -> None:
    tz = ZoneInfo("Asia/Jerusalem")
    ev_tp1 = HistoricalEvent("2024-01-27", "nahal_og", True, "14:20")
    ev_tp2 = HistoricalEvent("2024-02-15", "nahal_og", True, "09:45")
    ev_fp = HistoricalEvent("2024-03-01", "nahal_og", False, None, "borderline storm")
    ev_fn = HistoricalEvent("2024-03-10", "nahal_og", True, "16:00", "missed small flood")
    ev_tn = HistoricalEvent("2024-03-19", "nahal_og", False, None)

    results = [
        EventSimulationResult(
            event=ev_tp1,
            predicted_flood=True,
            outcome="TP",
            first_alert_time=datetime(2024, 1, 27, 13, 20, tzinfo=tz),
            soil_state=SoilState.DRY,
            soil_moisture=0.14,
            peak_mm_30m=10.8,
            peak_mm_60m=13.2,
            antecedent_48h_mm=0.0,
            lead_time_minutes=60.0,
        ),
        EventSimulationResult(
            event=ev_tp2,
            predicted_flood=True,
            outcome="TP",
            first_alert_time=datetime(2024, 2, 15, 8, 35, tzinfo=tz),
            soil_state=SoilState.WET,
            soil_moisture=0.31,
            peak_mm_30m=6.6,
            peak_mm_60m=8.4,
            antecedent_48h_mm=14.5,
            lead_time_minutes=70.0,
        ),
        EventSimulationResult(
            event=ev_fp,
            predicted_flood=True,
            outcome="FP",
            first_alert_time=datetime(2024, 3, 1, 11, 0, tzinfo=tz),
            soil_state=SoilState.WET,
            soil_moisture=0.28,
            peak_mm_30m=5.4,
            peak_mm_60m=8.1,
            antecedent_48h_mm=11.0,
            lead_time_minutes=None,
        ),
        EventSimulationResult(
            event=ev_fn,
            predicted_flood=False,
            outcome="FN",
            first_alert_time=None,
            soil_state=SoilState.DRY,
            soil_moisture=0.18,
            peak_mm_30m=7.4,
            peak_mm_60m=10.9,
            antecedent_48h_mm=4.0,
            lead_time_minutes=None,
        ),
        EventSimulationResult(
            event=ev_tn,
            predicted_flood=False,
            outcome="TN",
            first_alert_time=None,
            soil_state=SoilState.DRY,
            soil_moisture=0.12,
            peak_mm_30m=1.2,
            peak_mm_60m=2.4,
            antecedent_48h_mm=0.0,
            lead_time_minutes=None,
        ),
    ]

    metrics = compute_backtest_metrics(results)
    assert metrics.total_events == 5
    assert metrics.tp == 2
    assert metrics.fp == 1
    assert metrics.fn == 1
    assert metrics.tn == 1
    assert metrics.precision == pytest.approx(2 / 3, abs=1e-4)
    assert metrics.recall == pytest.approx(2 / 3, abs=1e-4)
    assert metrics.f1_score == pytest.approx(2 / 3, abs=1e-4)
    assert metrics.avg_lead_time_minutes == pytest.approx(65.0)
    assert metrics.lead_time_count == 2

    report = format_console_report(results, metrics)
    assert "TP=2 | FP=1 | FN=1 | TN=1" in report
    assert "MISSED FLOOD (FN)" in report
    assert "FALSE ALARM (FP)" in report
    assert "7.4mm" in report


def test_simulate_event_reuses_analyzer_and_computes_lead_time() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og = registry.streams[0]
    tz = ZoneInfo("Asia/Jerusalem")

    event = HistoricalEvent("2024-01-27", "nahal_og", True, "14:20", "dry burst")
    # Build convective burst ending at 13:10 IST (70 min before 14:20 wave): 3.2 + 4.1 + 3.5 = 10.8mm
    burst_slots = [
        (datetime(2024, 1, 27, 12, 50, tzinfo=tz).astimezone(timezone.utc), 3.2),
        (datetime(2024, 1, 27, 13, 0, tzinfo=tz).astimezone(timezone.utc), 4.1),
        (datetime(2024, 1, 27, 13, 10, tzinfo=tz).astimezone(timezone.utc), 3.5),
    ]
    station_samples = {
        og.stations[0].station_id: [RainSample(ts, mm) for ts, mm in burst_slots],
        og.stations[1].station_id: [],
    }
    soil_series = [
        SoilMoistureData(
            timestamp=datetime(2024, 1, 27, 10, 0, tzinfo=timezone.utc),
            moisture_0_to_7cm=0.14,
        )
    ]

    res = simulate_event(og, event, station_samples, soil_series)
    assert res.predicted_flood is True
    assert res.outcome == "TP"
    assert res.first_alert_time is not None
    # Note: at 13:00 step, analyzer includes up to now+10m (13:10) OR triggers at 13:00/13:10
    assert res.lead_time_minutes is not None and res.lead_time_minutes >= 70.0
    assert res.soil_state == SoilState.DRY
    assert res.peak_mm_30m == pytest.approx(10.8)


def test_backtest_local_json_caching_avoids_repeat_api_calls(tmp_path: Path) -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og = registry.streams[0]
    event = HistoricalEvent("2024-01-27", "nahal_og", True, "14:20")
    cache_dir = tmp_path / "cache"

    ims_calls = 0
    om_calls = 0

    def _ims_handler(req: httpx.Request) -> httpx.Response:
        nonlocal ims_calls
        ims_calls += 1
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "datetime": "2024-01-27T13:00:00+02:00",
                        "channels": [{"name": "Rain", "value": 4.5, "valid": True}],
                    },
                    {
                        "datetime": "2024-01-27T13:10:00+02:00",
                        "channels": [{"name": "Rain", "value": 4.2, "valid": True}],
                    },
                ]
            },
        )

    def _om_handler(req: httpx.Request) -> httpx.Response:
        nonlocal om_calls
        om_calls += 1
        return httpx.Response(
            200,
            json={
                "hourly": {
                    "time": ["2024-01-27T10:00", "2024-01-27T11:00"],
                    "soil_moisture_0_to_7cm": [0.15, 0.16],
                    "soil_moisture_7_to_28cm": [0.14, 0.15],
                }
            },
        )

    with (
        httpx.Client(transport=httpx.MockTransport(_ims_handler)) as ims_http,
        httpx.Client(transport=httpx.MockTransport(_om_handler)) as om_http,
    ):
        ims_client = IMSClient(api_token="TEST", http_client=ims_http, max_retries=1)
        om_client = OpenMeteoClient(http_client=om_http, max_retries=1)

        # First call -> populates cache (2 stations + 1 Open-Meteo call)
        samples1, soil1 = load_or_fetch_event_data(
            event,
            og,
            cache_dir=cache_dir,
            ims_client=ims_client,
            open_meteo_client=om_client,
            use_cache=True,
        )
        assert ims_calls == len(og.stations)
        assert om_calls == 1
        assert len(samples1[og.stations[0].station_id]) == 2
        assert len(soil1) == 2

        # Second call -> 100% cache hit, ZERO additional HTTP calls!
        samples2, soil2 = load_or_fetch_event_data(
            event,
            og,
            cache_dir=cache_dir,
            ims_client=ims_client,
            open_meteo_client=om_client,
            use_cache=True,
        )
        assert ims_calls == len(og.stations)
        assert om_calls == 1
        assert samples2 == samples1
        assert soil2 == soil1


def test_sample_historical_csv_mock_backtest_and_export(tmp_path: Path) -> None:
    events = load_historical_events(Path("data/historical_events.csv"))
    assert len(events) >= 5

    results, metrics = run_backtest(
        events_path=Path("data/historical_events.csv"),
        config_path=Path("config/streams.yaml"),
        cache_dir=tmp_path / "cache",
        settings=AppSettings(),
        mock=True,
    )
    assert metrics.total_events == len(events)
    assert metrics.tp >= 3
    assert metrics.tn >= 2
    assert metrics.precision == pytest.approx(1.0)
    assert metrics.recall == pytest.approx(1.0)
    assert metrics.avg_lead_time_minutes is not None and metrics.avg_lead_time_minutes > 0

    export_path = tmp_path / "report.csv"
    export_report_csv(results, export_path)
    with export_path.open("r", encoding="utf-8") as fh:
        exported_rows = list(csv.DictReader(fh))
    assert len(exported_rows) == len(events)
