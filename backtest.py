"""Historical Backtesting Engine for First Wave Alert threshold calibration.

Replays historical rainfall (IMS Envista 10-min) and soil moisture (Open-Meteo Archive hourly)
in 10-minute increments through `src.analyzer.evaluate_stream` (zero duplicated hydrological logic),
caches raw API responses in `data/cache/`, and computes Confusion Matrix, Precision, Recall,
Average Lead Time, and Per-Event Breakdown (highlighting FNs and FPs).
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from src.analyzer import evaluate_stream
from src.clients.ims_client import IMSClient, parse_ims_rain_payload_range
from src.clients.open_meteo_client import (
    OpenMeteoClient,
    lookup_soil_moisture_at,
    parse_open_meteo_hourly_series,
)
from src.config import AppSettings, StreamConfig, load_streams_config
from src.models import RainSample, SoilMoistureData, SoilState

logger = logging.getLogger(__name__)

ISRAEL_TZ_NAME = "Asia/Jerusalem"


@dataclass(frozen=True)
class HistoricalEvent:
    """Single historical rain/flood event loaded from historical_events.csv."""

    date: str  # YYYY-MM-DD
    stream_id: str
    actual_flood: bool
    actual_first_wave_time: Optional[str] = None  # HH:MM in Asia/Jerusalem
    notes: str = ""

    @property
    def event_date(self) -> date:
        return date.fromisoformat(self.date)

    def actual_wave_datetime(self, tz_name: str = ISRAEL_TZ_NAME) -> Optional[datetime]:
        if not self.actual_first_wave_time:
            return None
        parts = self.actual_first_wave_time.strip().split(":")
        if len(parts) < 2:
            return None
        hh, mm = int(parts[0]), int(parts[1])
        return datetime.combine(self.event_date, time(hh, mm), tzinfo=ZoneInfo(tz_name))


@dataclass(frozen=True)
class EventSimulationResult:
    """Simulation output for one historical event day."""

    event: HistoricalEvent
    predicted_flood: bool
    outcome: str  # "TP" | "FP" | "FN" | "TN"
    first_alert_time: Optional[datetime]
    soil_state: SoilState
    soil_moisture: Optional[float]
    peak_mm_30m: float
    peak_mm_60m: float
    antecedent_48h_mm: float
    lead_time_minutes: Optional[float] = None
    triggering_stations: tuple[str, ...] = ()


@dataclass(frozen=True)
class BacktestMetrics:
    """Aggregate classification & lead-time performance across all backtested events."""

    total_events: int
    tp: int
    fp: int
    fn: int
    tn: int
    precision: Optional[float]
    recall: Optional[float]
    f1_score: Optional[float]
    avg_lead_time_minutes: Optional[float]
    lead_time_count: int


def _configure_stdio_utf8() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    if hasattr(sys.stderr, "reconfigure"):
        try:
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def load_historical_events(csv_path: Path) -> list[HistoricalEvent]:
    """Load and validate historical events from CSV."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Historical events CSV not found: {csv_path}")

    events: list[HistoricalEvent] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        required = {"date", "stream_id", "actual_flood"}
        if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
            raise ValueError(
                f"CSV {csv_path} missing required columns: {sorted(required)}"
            )

        for idx, row in enumerate(reader, start=2):
            raw_date = (row.get("date") or "").strip()
            stream_id = (row.get("stream_id") or "").strip()
            raw_flood = (row.get("actual_flood") or "").strip()
            if not raw_date or not stream_id:
                continue
            # Validate ISO date format
            date.fromisoformat(raw_date)
            if raw_flood not in ("0", "1", "true", "false", "True", "False"):
                raise ValueError(
                    f"Invalid actual_flood '{raw_flood}' on line {idx} of {csv_path}"
                )
            actual_flood = raw_flood in ("1", "true", "True")
            wave_time = (row.get("actual_first_wave_time") or "").strip() or None
            notes = (row.get("notes") or "").strip()
            events.append(
                HistoricalEvent(
                    date=raw_date,
                    stream_id=stream_id,
                    actual_flood=actual_flood,
                    actual_first_wave_time=wave_time,
                    notes=notes,
                )
            )
    return events


def _event_window_utc(
    event_date: date,
    *,
    tz_name: str = ISRAEL_TZ_NAME,
) -> tuple[datetime, datetime, datetime]:
    """Return (fetch_start_utc, day_start_local, day_end_local) covering 72h through end of date."""
    local_tz = ZoneInfo(tz_name)
    day_start_local = datetime.combine(event_date, time(0, 0), tzinfo=local_tz)
    day_end_local = day_start_local + timedelta(hours=24)
    # 48h antecedent before day_start + 24h of event day = 72h total
    fetch_start_utc = (day_start_local - timedelta(hours=48)).astimezone(timezone.utc)
    return fetch_start_utc, day_start_local, day_end_local


def generate_mock_historical_event_data(
    event: HistoricalEvent,
    stream: StreamConfig,
    *,
    tz_name: str = ISRAEL_TZ_NAME,
) -> tuple[dict[int, list[RainSample]], list[SoilMoistureData]]:
    """Generate deterministic 72h synthetic rain & soil moisture series for offline --mock backtests."""
    fetch_start_utc, day_start_local, day_end_local = _event_window_utc(
        event.event_date, tz_name=tz_name
    )
    end_utc = day_end_local.astimezone(timezone.utc)

    # 72 hours of 10-minute slots (432 slots)
    total_slots = 72 * 6
    slot_times = [fetch_start_utc + timedelta(minutes=10 * i) for i in range(total_slots)]

    # Decide synthetic storm profile from event attributes and notes
    notes_lower = event.notes.lower()
    is_wet_case = "wet" in notes_lower or "saturated" in notes_lower
    is_drizzle = "drizzle" in notes_lower

    # Determine target peak rain time ~65 min before actual_first_wave_time (or 12:00 local)
    wave_dt = event.actual_wave_datetime(tz_name)
    if wave_dt is not None:
        burst_end_utc = (wave_dt - timedelta(minutes=65)).astimezone(timezone.utc)
    else:
        burst_end_utc = (day_start_local + timedelta(hours=12)).astimezone(timezone.utc)

    # Find slot index closest to burst_end_utc
    burst_idx = min(
        range(total_slots),
        key=lambda idx: abs((slot_times[idx] - burst_end_utc).total_seconds()),
    )
    burst_idx = max(12, min(total_slots - 1, burst_idx))

    station_samples: dict[int, list[RainSample]] = {}
    for st_idx, station in enumerate(stream.stations):
        values = [0.0] * total_slots

        if event.actual_flood:
            if is_wet_case:
                # 14.5 mm antecedent rain ~14 hours earlier
                ant_start = max(0, burst_idx - 96)
                ant_pulse = [0.8, 1.1, 1.4, 1.8, 2.0, 1.9, 1.6, 1.3, 1.0, 0.8, 0.5, 0.3]
                for offset, mm in enumerate(ant_pulse):
                    if ant_start + offset < burst_idx - 6:
                        values[ant_start + offset] = mm if st_idx == 0 else round(mm * 0.7, 2)
                # Moderate burst that crosses wet threshold (6.6 mm / 30m)
                burst = [0.4, 0.6, 0.8, 2.1, 2.5, 2.0] if st_idx == 0 else [0.2, 0.3, 0.4, 0.6, 0.7, 0.5]
            else:
                # Dry-soil sharp convective burst (10.8 mm / 30m, 13.2 mm / 60m)
                burst = [0.4, 0.8, 1.2, 3.2, 4.1, 3.5] if st_idx == 0 else [0.3, 0.4, 0.5, 0.8, 0.9, 0.7]
            start_b = max(0, burst_idx - len(burst) + 1)
            for offset, mm in enumerate(burst):
                values[start_b + offset] = mm
        else:
            if is_drizzle:
                # Slow steady drizzle: 0.4 mm / 10m for 6 hours (14.4 mm total, 1.2 mm / 30m)
                start_d = max(0, burst_idx - 35)
                for i in range(start_d, min(total_slots, start_d + 36)):
                    values[i] = 0.40 if st_idx == 0 else 0.30
            else:
                # Brief passing light shower (~40% of dry threshold, stays below both dry & wet)
                scale = max(0.3, stream.thresholds.wet_soil.min_mm_30m / 6.0)
                shower = (
                    [round(v * scale, 2) for v in (0.1, 0.2, 0.3, 0.6, 0.7, 0.6)]
                    if st_idx == 0
                    else [round(v * scale, 2) for v in (0.1, 0.1, 0.2, 0.3, 0.4, 0.3)]
                )
                start_s = max(0, burst_idx - len(shower) + 1)
                for offset, mm in enumerate(shower):
                    values[start_s + offset] = mm

        station_samples[station.station_id] = [
            RainSample(timestamp=slot_times[i], mm=values[i])
            for i in range(total_slots)
            if slot_times[i] <= end_utc
        ]

    # Hourly Open-Meteo soil moisture across the 72h window
    base_moisture = (
        round(stream.thresholds.soil_moisture_wet_threshold + 0.06, 3)
        if is_wet_case
        else round(stream.thresholds.soil_moisture_wet_threshold * 0.4, 3)
    )
    soil_series: list[SoilMoistureData] = []
    for hour in range(73):
        ts = fetch_start_utc + timedelta(hours=hour)
        soil_series.append(
            SoilMoistureData(
                timestamp=ts,
                moisture_0_to_7cm=base_moisture,
                moisture_7_to_28cm=round(base_moisture * 0.9, 3),
            )
        )

    return station_samples, soil_series


def load_or_fetch_event_data(
    event: HistoricalEvent,
    stream: StreamConfig,
    *,
    cache_dir: Path,
    ims_client: Optional[IMSClient] = None,
    open_meteo_client: Optional[OpenMeteoClient] = None,
    use_cache: bool = True,
    mock: bool = False,
    tz_name: str = ISRAEL_TZ_NAME,
) -> tuple[dict[int, list[RainSample]], list[SoilMoistureData]]:
    """Load 72h historical IMS rainfall & Open-Meteo soil moisture using local JSON cache."""
    if mock:
        return generate_mock_historical_event_data(event, stream, tz_name=tz_name)

    cache_dir.mkdir(parents=True, exist_ok=True)
    fetch_start_utc, _, day_end_local = _event_window_utc(event.event_date, tz_name=tz_name)
    end_utc = day_end_local.astimezone(timezone.utc)

    # 1. IMS 72h 10-minute rain per station (cached per station + date)
    station_samples: dict[int, list[RainSample]] = {}
    for station in stream.stations:
        cache_file = cache_dir / f"ims_station_{station.station_id}_{event.date}.json"
        payload: Optional[dict[str, Any]] = None

        if use_cache and cache_file.exists():
            try:
                payload = json.loads(cache_file.read_text(encoding="utf-8"))
                logger.debug("Loaded IMS cache: %s", cache_file)
            except Exception as exc:
                logger.warning("Corrupt IMS cache %s (%s); refetching.", cache_file, exc)

        if payload is None:
            if ims_client is None:
                raise RuntimeError("IMSClient is required when cache is missing and --mock is off.")
            try:
                payload = ims_client.fetch_station_rain_payload_range(
                    station.station_id,
                    start_utc=fetch_start_utc,
                    end_utc=end_utc,
                )
                cache_file.write_text(
                    json.dumps(payload, ensure_ascii=False),
                    encoding="utf-8",
                )
                logger.info("Cached IMS historical data: %s", cache_file)
            except Exception as exc:
                logger.error(
                    "Failed fetching IMS historical data for station %s on %s: %s",
                    station.station_id,
                    event.date,
                    exc,
                )
                payload = {"data": []}

        station_samples[station.station_id] = parse_ims_rain_payload_range(
            payload,
            start_utc=fetch_start_utc,
            end_utc=end_utc,
        )

    # 2. Open-Meteo Archive hourly soil_moisture_0_to_7cm (cached per coords + date)
    lat = stream.watershed_center.lat
    lon = stream.watershed_center.lon
    om_cache_file = cache_dir / f"open_meteo_{lat:.4f}_{lon:.4f}_{event.date}.json"
    om_payload: Optional[dict[str, Any]] = None

    if use_cache and om_cache_file.exists():
        try:
            om_payload = json.loads(om_cache_file.read_text(encoding="utf-8"))
            logger.debug("Loaded Open-Meteo cache: %s", om_cache_file)
        except Exception as exc:
            logger.warning("Corrupt Open-Meteo cache %s (%s); refetching.", om_cache_file, exc)

    if om_payload is None and open_meteo_client is not None:
        start_date_str = (event.event_date - timedelta(days=2)).isoformat()
        end_date_str = event.event_date.isoformat()
        om_payload = open_meteo_client.fetch_historical_soil_moisture_payload(
            lat,
            lon,
            start_date=start_date_str,
            end_date=end_date_str,
        )
        if om_payload is not None:
            om_cache_file.write_text(
                json.dumps(om_payload, ensure_ascii=False),
                encoding="utf-8",
            )
            logger.info("Cached Open-Meteo historical data: %s", om_cache_file)

    soil_series = parse_open_meteo_hourly_series(om_payload) if om_payload else []
    return station_samples, soil_series


def simulate_event(
    stream: StreamConfig,
    event: HistoricalEvent,
    station_samples: dict[int, list[RainSample]],
    soil_series: list[SoilMoistureData],
    *,
    tz_name: str = ISRAEL_TZ_NAME,
) -> EventSimulationResult:
    """Replay one historical date in 10-minute increments through src.analyzer.evaluate_stream."""
    _, day_start_local, _ = _event_window_utc(event.event_date, tz_name=tz_name)

    first_alert_time: Optional[datetime] = None
    alert_soil_state: Optional[SoilState] = None
    alert_soil_moisture: Optional[float] = None
    alert_antecedent: Optional[float] = None
    triggering_stations: tuple[str, ...] = ()

    max_30m = 0.0
    max_60m = 0.0
    peak_step_soil_state = SoilState.DRY
    peak_step_soil_moisture: Optional[float] = None
    peak_step_antecedent = 0.0

    # 144 ten-minute ticks across the full 24-hour local date (00:00 .. 23:50)
    for step in range(24 * 6):
        step_local = day_start_local + timedelta(minutes=10 * step)
        step_utc = step_local.astimezone(timezone.utc)
        soil_data = lookup_soil_moisture_at(soil_series, now=step_utc)

        # Enforce strict causality (no look-ahead past step_utc)
        causal_samples = {
            sid: [s for s in samples if s.timestamp <= step_utc]
            for sid, samples in station_samples.items()
        }

        evaluation = evaluate_stream(
            stream,
            causal_samples,
            soil_moisture=soil_data,
            now=step_utc,
            tz_name=tz_name,
        )

        # Track day's maximum rain intensity & soil conditions at peak for FN/FP calibration
        if (evaluation.peak_mm_30m, evaluation.peak_mm_60m) >= (max_30m, max_60m):
            max_30m = evaluation.peak_mm_30m
            max_60m = evaluation.peak_mm_60m
            peak_step_soil_state = evaluation.soil_state
            peak_step_soil_moisture = evaluation.soil_moisture_0_to_7cm
            peak_step_antecedent = evaluation.antecedent_48h_mm

        if evaluation.should_alert and first_alert_time is None:
            first_alert_time = step_local
            alert_soil_state = evaluation.soil_state
            alert_soil_moisture = evaluation.soil_moisture_0_to_7cm
            alert_antecedent = evaluation.antecedent_48h_mm
            triggering_stations = tuple(m.station_name_he for m in evaluation.triggering_stations)

    predicted_flood = first_alert_time is not None
    if predicted_flood and event.actual_flood:
        outcome = "TP"
    elif predicted_flood and not event.actual_flood:
        outcome = "FP"
    elif not predicted_flood and event.actual_flood:
        outcome = "FN"
    else:
        outcome = "TN"

    lead_time_minutes: Optional[float] = None
    if outcome == "TP" and first_alert_time is not None:
        actual_wave_dt = event.actual_wave_datetime(tz_name)
        if actual_wave_dt is not None:
            lead_time_minutes = round(
                (actual_wave_dt - first_alert_time).total_seconds() / 60.0,
                1,
            )

    return EventSimulationResult(
        event=event,
        predicted_flood=predicted_flood,
        outcome=outcome,
        first_alert_time=first_alert_time,
        soil_state=alert_soil_state if alert_soil_state is not None else peak_step_soil_state,
        soil_moisture=(
            alert_soil_moisture if alert_soil_state is not None else peak_step_soil_moisture
        ),
        peak_mm_30m=round(max_30m, 2),
        peak_mm_60m=round(max_60m, 2),
        antecedent_48h_mm=round(
            alert_antecedent if alert_antecedent is not None else peak_step_antecedent,
            2,
        ),
        lead_time_minutes=lead_time_minutes,
        triggering_stations=triggering_stations,
    )


def compute_backtest_metrics(results: list[EventSimulationResult]) -> BacktestMetrics:
    """Compute Confusion Matrix, Precision, Recall, F1, and Average Lead Time."""
    tp = sum(1 for r in results if r.outcome == "TP")
    fp = sum(1 for r in results if r.outcome == "FP")
    fn = sum(1 for r in results if r.outcome == "FN")
    tn = sum(1 for r in results if r.outcome == "TN")

    precision = (tp / (tp + fp)) if (tp + fp) > 0 else None
    recall = (tp / (tp + fn)) if (tp + fn) > 0 else None
    f1_score: Optional[float] = None
    if precision is not None and recall is not None and (precision + recall) > 0:
        f1_score = 2.0 * (precision * recall) / (precision + recall)

    lead_times = [
        r.lead_time_minutes
        for r in results
        if r.outcome == "TP" and r.lead_time_minutes is not None
    ]
    avg_lead = round(sum(lead_times) / len(lead_times), 1) if lead_times else None

    return BacktestMetrics(
        total_events=len(results),
        tp=tp,
        fp=fp,
        fn=fn,
        tn=tn,
        precision=round(precision, 4) if precision is not None else None,
        recall=round(recall, 4) if recall is not None else None,
        f1_score=round(f1_score, 4) if f1_score is not None else None,
        avg_lead_time_minutes=avg_lead,
        lead_time_count=len(lead_times),
    )


def format_console_report(
    results: list[EventSimulationResult],
    metrics: BacktestMetrics,
) -> str:
    """Format a clean console summary report with Confusion Matrix, metrics, and FN/FP diagnostics."""
    sep = "=" * 96
    thin = "-" * 96
    lines: list[str] = [
        sep,
        "FIRST WAVE ALERT — HISTORICAL BACKTEST REPORT",
        sep,
        f"Total Events Evaluated : {metrics.total_events}",
        f"Confusion Matrix       : TP={metrics.tp} | FP={metrics.fp} | FN={metrics.fn} | TN={metrics.tn}",
        f"Precision              : {f'{metrics.precision * 100:.1f}%' if metrics.precision is not None else 'N/A'}",
        f"Recall                 : {f'{metrics.recall * 100:.1f}%' if metrics.recall is not None else 'N/A'}",
        f"F1 Score               : {f'{metrics.f1_score * 100:.1f}%' if metrics.f1_score is not None else 'N/A'}",
        (
            f"Average Lead Time      : {metrics.avg_lead_time_minutes:+.1f} min "
            f"(n={metrics.lead_time_count} TP events with known first-wave time)"
            if metrics.avg_lead_time_minutes is not None
            else "Average Lead Time      : N/A"
        ),
        thin,
        "PER-EVENT BREAKDOWN",
        thin,
        (
            f"{'Date':<12} {'Stream':<12} {'Actual':<6} {'Alert':<7} {'Out':<4} "
            f"{'Lead(m)':<8} {'Pk30m':<7} {'Pk60m':<7} {'Ant48h':<7} {'Soil':<6} {'Moist':<6}"
        ),
        thin,
    ]

    for res in results:
        alert_str = res.first_alert_time.strftime("%H:%M") if res.first_alert_time else "-"
        lead_str = f"{res.lead_time_minutes:+.0f}" if res.lead_time_minutes is not None else "-"
        moist_str = f"{res.soil_moisture:.2f}" if res.soil_moisture is not None else "N/A"
        actual_str = "YES" if res.event.actual_flood else "NO"
        soil_short = "WET" if res.soil_state == SoilState.WET else "DRY"
        lines.append(
            f"{res.event.date:<12} {res.event.stream_id:<12} {actual_str:<6} {alert_str:<7} "
            f"{res.outcome:<4} {lead_str:<8} {res.peak_mm_30m:<7.1f} {res.peak_mm_60m:<7.1f} "
            f"{res.antecedent_48h_mm:<7.1f} {soil_short:<6} {moist_str:<6}"
        )

    # Dedicated calibration breakdown for every Missed Flood (FN) or False Alarm (FP)
    errors = [r for r in results if r.outcome in ("FN", "FP")]
    lines.append(thin)
    if not errors:
        lines.append("CALIBRATION HIGHLIGHTS: No Missed Floods (FN) or False Alarms (FP)!")
    else:
        lines.append(
            f"CALIBRATION HIGHLIGHTS — {len(errors)} MISSED FLOOD(S) / FALSE ALARM(S):"
        )
        for err in errors:
            label = "MISSED FLOOD (FN)" if err.outcome == "FN" else "FALSE ALARM (FP)"
            moist_str = f"{err.soil_moisture:.3f}" if err.soil_moisture is not None else "None"
            soil_short = "WET" if err.soil_state == SoilState.WET else "DRY"
            lines.append(
                f"  * [{label}] {err.event.date} ({err.event.stream_id}) | "
                f"Peak 30m={err.peak_mm_30m:.1f}mm, Peak 60m={err.peak_mm_60m:.1f}mm, "
                f"Antecedent 48h={err.antecedent_48h_mm:.1f}mm, "
                f"Soil={soil_short} (moisture={moist_str})"
            )
            if err.event.notes:
                lines.append(f"    Notes: {err.event.notes}")

    lines.append(sep)
    return "\n".join(lines)


def export_report_csv(
    results: list[EventSimulationResult],
    output_path: Path,
) -> None:
    """Export per-event backtesting results to a CSV file for spreadsheet analysis."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "date",
        "stream_id",
        "actual_flood",
        "predicted_flood",
        "outcome",
        "first_alert_time",
        "actual_first_wave_time",
        "lead_time_minutes",
        "peak_mm_30m",
        "peak_mm_60m",
        "antecedent_48h_mm",
        "soil_state",
        "soil_moisture_0_to_7cm",
        "notes",
    ]
    with output_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for res in results:
            writer.writerow(
                {
                    "date": res.event.date,
                    "stream_id": res.event.stream_id,
                    "actual_flood": 1 if res.event.actual_flood else 0,
                    "predicted_flood": 1 if res.predicted_flood else 0,
                    "outcome": res.outcome,
                    "first_alert_time": (
                        res.first_alert_time.strftime("%H:%M") if res.first_alert_time else ""
                    ),
                    "actual_first_wave_time": res.event.actual_first_wave_time or "",
                    "lead_time_minutes": (
                        f"{res.lead_time_minutes:.1f}" if res.lead_time_minutes is not None else ""
                    ),
                    "peak_mm_30m": f"{res.peak_mm_30m:.2f}",
                    "peak_mm_60m": f"{res.peak_mm_60m:.2f}",
                    "antecedent_48h_mm": f"{res.antecedent_48h_mm:.2f}",
                    "soil_state": res.soil_state.value,
                    "soil_moisture_0_to_7cm": (
                        f"{res.soil_moisture:.3f}" if res.soil_moisture is not None else ""
                    ),
                    "notes": res.event.notes,
                }
            )


def run_backtest(
    *,
    events_path: Path,
    config_path: Path,
    cache_dir: Path,
    settings: AppSettings,
    stream_filter: Optional[str] = None,
    mock: bool = False,
    use_cache: bool = True,
    ims_client: Optional[IMSClient] = None,
    open_meteo_client: Optional[OpenMeteoClient] = None,
) -> tuple[list[EventSimulationResult], BacktestMetrics]:
    """Run full historical backtest across all events in CSV and return results + metrics."""
    registry = load_streams_config(config_path)
    streams_by_id = {s.id: s for s in registry.streams}
    events = load_historical_events(events_path)

    if stream_filter:
        events = [e for e in events if e.stream_id == stream_filter]

    owns_ims = ims_client is None and not mock
    owns_om = open_meteo_client is None and not mock

    active_ims = ims_client or (
        IMSClient(
            api_token=settings.ims_api_token,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        )
        if not mock
        else None
    )
    active_om = open_meteo_client or (
        OpenMeteoClient(
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        )
        if not mock
        else None
    )

    results: list[EventSimulationResult] = []
    try:
        for event in events:
            stream = streams_by_id.get(event.stream_id)
            if stream is None:
                logger.warning(
                    "Skipping event %s: stream '%s' not found in %s",
                    event.date,
                    event.stream_id,
                    config_path,
                )
                continue

            station_samples, soil_series = load_or_fetch_event_data(
                event,
                stream,
                cache_dir=cache_dir,
                ims_client=active_ims,
                open_meteo_client=active_om,
                use_cache=use_cache,
                mock=mock,
                tz_name=settings.timezone,
            )
            sim_result = simulate_event(
                stream,
                event,
                station_samples,
                soil_series,
                tz_name=settings.timezone,
            )
            results.append(sim_result)
    finally:
        if owns_ims and active_ims is not None:
            active_ims.close()
        if owns_om and active_om is not None:
            active_om.close()

    metrics = compute_backtest_metrics(results)
    return results, metrics


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="backtest",
        description="Historical Backtesting Engine for First Wave Alert threshold calibration",
    )
    parser.add_argument(
        "--events",
        type=Path,
        default=Path("data/historical_events.csv"),
        help="Path to historical events CSV (default: data/historical_events.csv)",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/streams.yaml"),
        help="Path to streams YAML config (default: config/streams.yaml)",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path("data/cache"),
        help="Directory for cached historical JSON payloads (default: data/cache)",
    )
    parser.add_argument(
        "--stream",
        default=None,
        help="Filter backtest to a single stream_id (e.g. nahal_og)",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Use deterministic synthetic 72h historical data instead of live IMS / Open-Meteo APIs",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Ignore existing cache files and re-fetch historical payloads from APIs",
    )
    parser.add_argument(
        "--export-report",
        type=Path,
        default=None,
        help="Optional output CSV path for per-event simulation results",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    _configure_stdio_utf8()
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = AppSettings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    results, metrics = run_backtest(
        events_path=args.events,
        config_path=args.config,
        cache_dir=args.cache_dir,
        settings=settings,
        stream_filter=args.stream,
        mock=args.mock,
        use_cache=not args.no_cache,
    )

    print(format_console_report(results, metrics))

    if args.export_report:
        export_report_csv(results, args.export_report)
        print(f"Exported backtest report CSV to: {args.export_report.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
