"""Hydrological rules engine for flash flood first-wave evaluation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from src.config import StreamConfig
from src.models import (
    AlertSeverity,
    FloodEvaluation,
    RainSample,
    RSSWarning,
    SoilMoistureData,
    SoilState,
    SoilStateSource,
    StationMetrics,
)

HIGH_SEVERITY_RATIO = 1.5
# IMS Envista stations routinely publish 10-min observations with a 15–40 min delay.
# Anchor the active 60m window to the latest published reading when it is within this lag.
MAX_STATION_LAG_MINUTES = 60


def evaluate_stream(
    stream: StreamConfig,
    station_samples: dict[int, list[RainSample]],
    *,
    soil_moisture: Optional[SoilMoistureData] = None,
    rss_warning: Optional[RSSWarning] = None,
    now: Optional[datetime] = None,
    tz_name: str = "Asia/Jerusalem",
) -> FloodEvaluation:
    """Evaluate flash flood probability, soil state, ETA, and severity for one stream."""
    ref_now = _ensure_utc(now or datetime.now(timezone.utc))
    local_tz = ZoneInfo(tz_name)
    active_rss = rss_warning or RSSWarning(active=False)

    # First pass: compute sliding-window rain intensities & 48h antecedent rain per station
    raw_stats: dict[int, tuple[float, float, float, Optional[datetime]]] = {}
    for station in stream.stations:
        samples = station_samples.get(station.station_id, [])
        raw_stats[station.station_id] = compute_station_window_stats(samples, now=ref_now)

    max_antecedent_48h = max(
        (stats[2] for stats in raw_stats.values()),
        default=0.0,
    )

    # Determine soil state (Primary: Open-Meteo; Fallback / OR: IMS 48h antecedent rain)
    open_meteo_wet = (
        soil_moisture is not None
        and soil_moisture.moisture_0_to_7cm >= stream.thresholds.soil_moisture_wet_threshold
    )
    antecedent_wet = max_antecedent_48h >= stream.thresholds.soil_saturation_48h_mm

    if open_meteo_wet and antecedent_wet:
        soil_state = SoilState.WET
        soil_source = SoilStateSource.BOTH
    elif open_meteo_wet:
        soil_state = SoilState.WET
        soil_source = SoilStateSource.OPEN_METEO
    elif antecedent_wet:
        soil_state = SoilState.WET
        soil_source = SoilStateSource.ANTECEDENT_48H
    else:
        soil_state = SoilState.DRY
        soil_source = SoilStateSource.DRY

    active_rule = (
        stream.thresholds.wet_soil
        if soil_state == SoilState.WET
        else stream.thresholds.dry_soil
    )

    station_metrics: list[StationMetrics] = []
    triggering_stations: list[StationMetrics] = []

    for station in stream.stations:
        mm_30m, mm_60m, ant_48h, peak_time = raw_stats[station.station_id]
        ratio_30 = mm_30m / active_rule.min_mm_30m if active_rule.min_mm_30m > 0 else 0.0
        ratio_60 = mm_60m / active_rule.min_mm_60m if active_rule.min_mm_60m > 0 else 0.0
        exceedance_ratio = round(max(ratio_30, ratio_60), 3)
        triggered = (
            mm_30m >= active_rule.min_mm_30m or mm_60m >= active_rule.min_mm_60m
        )

        metrics = StationMetrics(
            station_id=station.station_id,
            station_name_he=station.name_he,
            weight=station.weight,
            eta_minutes_min=station.eta_minutes_min,
            eta_minutes_max=station.eta_minutes_max,
            mm_30m=round(mm_30m, 2),
            mm_60m=round(mm_60m, 2),
            antecedent_48h_mm=round(ant_48h, 2),
            peak_time=peak_time,
            triggered=triggered,
            exceedance_ratio=exceedance_ratio,
        )
        station_metrics.append(metrics)
        if triggered:
            triggering_stations.append(metrics)

    peak_mm_30m = max((m.mm_30m for m in station_metrics), default=0.0)
    peak_mm_60m = max((m.mm_60m for m in station_metrics), default=0.0)

    if not triggering_stations:
        return FloodEvaluation(
            stream_id=stream.id,
            stream_name_he=stream.name_he,
            observation_point_name=stream.observation_point_name,
            evaluated_at=ref_now.astimezone(local_tz),
            should_alert=False,
            soil_state=soil_state,
            soil_state_source=soil_source,
            soil_moisture_0_to_7cm=(
                round(soil_moisture.moisture_0_to_7cm, 3) if soil_moisture else None
            ),
            antecedent_48h_mm=round(max_antecedent_48h, 2),
            active_min_mm_30m=active_rule.min_mm_30m,
            active_min_mm_60m=active_rule.min_mm_60m,
            station_metrics=station_metrics,
            triggering_stations=[],
            peak_mm_30m=peak_mm_30m,
            peak_mm_60m=peak_mm_60m,
            rss_warning=active_rss,
        )

    # Sort triggering stations by weighted intensity (highest first) for clear alert display
    triggering_stations.sort(
        key=lambda m: (m.exceedance_ratio * m.weight, m.mm_30m),
        reverse=True,
    )

    # Base severity from how far intensity exceeds active threshold
    max_ratio = max(m.exceedance_ratio for m in triggering_stations)
    severity = AlertSeverity.HIGH if max_ratio >= HIGH_SEVERITY_RATIO else AlertSeverity.MEDIUM
    if active_rss.active:
        severity = severity.boosted()

    # First-wave ETA: earliest arrival window among triggering stations (in Asia/Jerusalem)
    eta_candidates = [
        (
            (m.peak_time or ref_now) + timedelta(minutes=m.eta_minutes_min),
            (m.peak_time or ref_now) + timedelta(minutes=m.eta_minutes_max),
        )
        for m in triggering_stations
    ]
    earliest_window = min(eta_candidates, key=lambda pair: pair[0])
    eta_earliest = earliest_window[0].astimezone(local_tz)
    eta_latest = earliest_window[1].astimezone(local_tz)

    return FloodEvaluation(
        stream_id=stream.id,
        stream_name_he=stream.name_he,
        observation_point_name=stream.observation_point_name,
        evaluated_at=ref_now.astimezone(local_tz),
        should_alert=True,
        soil_state=soil_state,
        soil_state_source=soil_source,
        soil_moisture_0_to_7cm=(
            round(soil_moisture.moisture_0_to_7cm, 3) if soil_moisture else None
        ),
        antecedent_48h_mm=round(max_antecedent_48h, 2),
        active_min_mm_30m=active_rule.min_mm_30m,
        active_min_mm_60m=active_rule.min_mm_60m,
        station_metrics=station_metrics,
        triggering_stations=triggering_stations,
        peak_mm_30m=peak_mm_30m,
        peak_mm_60m=peak_mm_60m,
        eta_earliest=eta_earliest,
        eta_latest=eta_latest,
        severity=severity,
        rss_warning=active_rss,
    )


def compute_station_window_stats(
    samples: list[RainSample],
    *,
    now: datetime,
) -> tuple[float, float, float, Optional[datetime]]:
    """Compute (peak_30m_mm, active_60m_mm, antecedent_48h_mm, peak_time_utc).

    IMS Envista 10-minute stations commonly publish with a 15–40 minute reporting lag.
    When a station has a fresh observation within MAX_STATION_LAG_MINUTES of `now`,
    anchor the active 60m window to `latest_ts` (`effective_end`) so all 6 ten-minute
    readings (a true full 60 minutes) are evaluated instead of being truncated to ~20–30m.
    Offline/stale stations (> MAX_STATION_LAG_MINUTES old) remain anchored to `now`
    so old rainfall never triggers stale alerts.

    Windows relative to `effective_end`:
      - Active 60m window: (effective_end - 60m, effective_end]
      - Peak 30m sliding window: max over t_end in active 60m of sum in (t_end - 30m, t_end]
      - Antecedent 48h window (excluding active 1h): [effective_end - 48h, effective_end - 60m]
    """
    ref_now = _ensure_utc(now)
    raw_cutoff_48h = ref_now - timedelta(hours=48)
    max_future = ref_now + timedelta(minutes=10)

    normalized = sorted(
        (
            RainSample(timestamp=_ensure_utc(s.timestamp), mm=max(0.0, float(s.mm)))
            for s in samples
            if raw_cutoff_48h <= _ensure_utc(s.timestamp) <= max_future
        ),
        key=lambda s: s.timestamp,
    )
    if not normalized:
        return 0.0, 0.0, 0.0, None

    latest_ts = normalized[-1].timestamp
    if (ref_now - latest_ts) <= timedelta(minutes=MAX_STATION_LAG_MINUTES):
        effective_end = latest_ts
    else:
        effective_end = ref_now

    cutoff_48h = effective_end - timedelta(hours=48)
    cutoff_60m = effective_end - timedelta(minutes=60)

    antecedent_48h_mm = sum(
        s.mm for s in normalized if cutoff_48h <= s.timestamp <= cutoff_60m
    )

    active_60m = [s for s in normalized if cutoff_60m < s.timestamp <= effective_end]
    if not active_60m:
        return 0.0, 0.0, round(antecedent_48h_mm, 4), None

    mm_60m = sum(s.mm for s in active_60m)

    best_30m = 0.0
    best_30m_time: Optional[datetime] = None

    for candidate in active_60m:
        window_end = candidate.timestamp
        window_start = window_end - timedelta(minutes=30)
        window_sum = sum(
            s.mm for s in active_60m if window_start < s.timestamp <= window_end
        )
        # Prefer latest timestamp on ties so ETA reflects the most recent pulse
        if window_sum > best_30m or (window_sum == best_30m and window_sum > 0):
            best_30m = window_sum
            best_30m_time = window_end

    if best_30m_time is None and mm_60m > 0:
        best_30m_time = active_60m[-1].timestamp

    return round(best_30m, 4), round(mm_60m, 4), round(antecedent_48h_mm, 4), best_30m_time


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
