"""Tests for Pydantic config schemas and config/streams.yaml validation."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from src.config import (
    HydrometricStationConfig,
    RainThresholdRule,
    StationConfig,
    StreamsRegistry,
    load_streams_config,
)


def test_load_nahal_og_production_config() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    assert len(registry.streams) >= 1

    og = next(s for s in registry.streams if s.id == "nahal_og")
    assert og.name_he == "נחל אוג"
    assert "נבי מוסא" in og.observation_point_name
    assert og.watershed_center.lat == pytest.approx(31.78, abs=0.05)
    assert og.watershed_center.lon == pytest.approx(35.30, abs=0.05)
    assert og.watershed_center.radar_zoom in (10, 11)
    assert len(og.stations) == 2
    assert og.stations[0].eta_minutes_min == 45
    assert og.stations[0].eta_minutes_max == 90
    assert og.stations[1].eta_minutes_min == 90
    assert og.stations[1].eta_minutes_max == 150
    assert og.thresholds.dry_soil.min_mm_30m == 8.0
    assert og.thresholds.dry_soil.min_mm_60m == 12.0
    assert og.thresholds.wet_soil.min_mm_30m == 5.0
    assert og.thresholds.wet_soil.min_mm_60m == 8.0
    assert og.thresholds.soil_moisture_wet_threshold == 0.25
    assert og.thresholds.soil_saturation_48h_mm == 10.0
    assert og.cooldown_minutes == 180


def test_invalid_eta_window_rejected() -> None:
    with pytest.raises(ValidationError):
        StationConfig(
            station_id=10,
            name_he="בדיקה",
            weight=1.0,
            eta_minutes_min=90,
            eta_minutes_max=45,
        )


def test_invalid_threshold_window_rejected() -> None:
    with pytest.raises(ValidationError):
        RainThresholdRule(min_mm_30m=10.0, min_mm_60m=8.0)


def test_duplicate_stream_ids_rejected() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og_dict = registry.streams[0].model_dump()
    with pytest.raises(ValidationError):
        StreamsRegistry.model_validate({"streams": [og_dict, og_dict]})


def test_hydrometric_station_optional_and_normalized() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og = registry.streams[0]
    assert og.hydrometric_station is not None
    assert og.hydrometric_station.station_id is None
    assert og.hydrometric_station.flow_threshold_m3s == pytest.approx(0.5)
    assert og.hydrometric_station.level_jump_cm == pytest.approx(15.0)

    # Integer station_id coerced cleanly to string; empty string -> None
    cfg_int = HydrometricStationConfig(
        station_id=21150,  # type: ignore[arg-type]
        name_he="נחל דרגה",
        flow_threshold_m3s=0.8,
        level_jump_cm=20.0,
    )
    assert cfg_int.station_id == "21150"

    cfg_empty = HydrometricStationConfig(station_id="   ", name_he="ללא מדיד")
    assert cfg_empty.station_id is None

    with pytest.raises(ValidationError):
        HydrometricStationConfig(name_he="בדיקה", flow_threshold_m3s=0.0)
