"""Pydantic configuration schemas and loaders for streams and runtime settings."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator, model_validator


class GeoPoint(BaseModel):
    """Geographic coordinates in WGS84 decimal degrees."""

    lat: float = Field(..., ge=-90.0, le=90.0)
    lon: float = Field(..., ge=-180.0, le=180.0)


class WatershedCenter(GeoPoint):
    """Watershed geographic center and radar tile zoom level."""

    radar_zoom: int = Field(default=11, ge=5, le=14)


class StationConfig(BaseModel):
    """IMS 10-minute rain gauge configuration within a watershed."""

    station_id: int = Field(..., gt=0)
    name_he: str = Field(..., min_length=1)
    weight: float = Field(default=1.0, gt=0.0)
    eta_minutes_min: int = Field(..., ge=5)
    eta_minutes_max: int = Field(..., ge=5)
    rain_channel_id: Optional[int] = Field(default=None, gt=0)

    @model_validator(mode="after")
    def validate_eta_window(self) -> "StationConfig":
        if self.eta_minutes_max < self.eta_minutes_min:
            raise ValueError(
                f"eta_minutes_max ({self.eta_minutes_max}) must be >= eta_minutes_min ({self.eta_minutes_min})"
            )
        return self


class RainThresholdRule(BaseModel):
    """Short-term rainfall intensity thresholds (mm per 30m and 60m)."""

    min_mm_30m: float = Field(..., gt=0.0)
    min_mm_60m: float = Field(..., gt=0.0)

    @model_validator(mode="after")
    def validate_window_consistency(self) -> "RainThresholdRule":
        if self.min_mm_60m < self.min_mm_30m:
            raise ValueError(
                f"min_mm_60m ({self.min_mm_60m}) must be >= min_mm_30m ({self.min_mm_30m})"
            )
        return self


class HydrometricStationConfig(BaseModel):
    """Optional Water Authority (Hydrological Service) hydrometric gauge config."""

    station_id: Optional[str] = None
    name_he: str = Field(..., min_length=1)
    flow_threshold_m3s: float = Field(default=0.5, gt=0.0)
    level_jump_cm: float = Field(default=15.0, gt=0.0)

    @field_validator("station_id", mode="before")
    @classmethod
    def normalize_station_id(cls, value: object) -> Optional[str]:
        if value is None:
            return None
        text = str(value).strip()
        return text or None


class StreamThresholds(BaseModel):
    """Hydrological thresholds governing dry/wet soil classification and triggers."""

    dry_soil: RainThresholdRule
    wet_soil: RainThresholdRule
    soil_moisture_wet_threshold: float = Field(default=0.25, gt=0.0, lt=1.0)
    soil_saturation_48h_mm: float = Field(default=10.0, gt=0.0)


class StreamConfig(BaseModel):
    """Complete config-driven definition for a single monitored desert stream."""

    id: str = Field(..., min_length=1, pattern=r"^[a-z0-9_]+$")
    name_he: str = Field(..., min_length=1)
    region_he: str = Field(default="")
    basin_he: str = Field(default="")
    basin_area_km2: Optional[float] = Field(default=None, gt=0.0)
    observation_point_name: str = Field(..., min_length=1)
    access_he: str = Field(default="")
    geology_he: str = Field(default="")
    watershed_center: WatershedCenter
    observation_point_coords: Optional[GeoPoint] = None
    ims_rss_keywords: list[str] = Field(default_factory=list)
    stations: list[StationConfig] = Field(..., min_length=1)
    hydrometric_station: Optional[HydrometricStationConfig] = None
    thresholds: StreamThresholds
    cooldown_minutes: int = Field(default=180, ge=10)

    @field_validator("ims_rss_keywords")
    @classmethod
    def strip_keywords(cls, value: list[str]) -> list[str]:
        return [kw.strip() for kw in value if kw and kw.strip()]

    @property
    def marker_coords(self) -> GeoPoint:
        """Coordinates used for the primary observation/watershed marker on radar maps."""
        return self.observation_point_coords or GeoPoint(
            lat=self.watershed_center.lat,
            lon=self.watershed_center.lon,
        )


class StreamsRegistry(BaseModel):
    """Root YAML document schema containing all monitored streams."""

    streams: list[StreamConfig] = Field(..., min_length=1)

    @model_validator(mode="after")
    def validate_unique_ids(self) -> "StreamsRegistry":
        seen: set[str] = set()
        for stream in self.streams:
            if stream.id in seen:
                raise ValueError(f"Duplicate stream id in registry: '{stream.id}'")
            seen.add(stream.id)
        return self


class AppSettings(BaseModel):
    """Runtime environment configuration loaded from .env and process env vars."""

    ims_api_token: Optional[str] = None
    telegram_bot_token: Optional[str] = None
    telegram_channel_id: Optional[str] = None
    dashboard_message_id: Optional[int] = None
    admin_chat_id: Optional[str] = None
    state_db_path: Path = Path("data/state.db")
    events_log_path: Path = Path("data/events_log.csv")
    output_dir: Path = Path("output")
    water_authority_base_url: str = "https://hydro.water.gov.il"
    timezone: str = "Asia/Jerusalem"
    http_timeout_seconds: float = 15.0
    http_max_retries: int = 3
    log_level: str = "INFO"

    @classmethod
    def from_env(cls, env_file: Optional[Path] = None) -> "AppSettings":
        load_dotenv(dotenv_path=env_file, override=False)
        raw_dashboard_id = (os.getenv("CHANNEL_DASHBOARD_MESSAGE_ID") or "").strip()
        dashboard_message_id: Optional[int] = None
        if raw_dashboard_id:
            try:
                dashboard_message_id = int(raw_dashboard_id)
            except ValueError:
                dashboard_message_id = None
        return cls(
            ims_api_token=os.getenv("IMS_API_TOKEN") or None,
            telegram_bot_token=os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or None,
            telegram_channel_id=os.getenv("TELEGRAM_CHANNEL_ID") or None,
            dashboard_message_id=dashboard_message_id,
            admin_chat_id=os.getenv("ADMIN_CHAT_ID") or None,
            state_db_path=Path(os.getenv("STATE_DB_PATH", "data/state.db")),
            events_log_path=Path(os.getenv("EVENTS_LOG_PATH", "data/events_log.csv")),
            output_dir=Path(os.getenv("OUTPUT_DIR", "output")),
            water_authority_base_url=os.getenv(
                "WATER_AUTHORITY_BASE_URL", "https://hydro.water.gov.il"
            ),
            timezone=os.getenv("APP_TIMEZONE", "Asia/Jerusalem"),
            http_timeout_seconds=float(os.getenv("HTTP_TIMEOUT_SECONDS", "15.0")),
            http_max_retries=int(os.getenv("HTTP_MAX_RETRIES", "3")),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )


def load_streams_config(config_path: str | Path) -> StreamsRegistry:
    """Load and validate the YAML watershed registry using Pydantic."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Streams config file not found: {path}")

    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    if not isinstance(raw, dict):
        raise ValueError(f"Invalid YAML root in {path}: expected a mapping with 'streams' key")

    return StreamsRegistry.model_validate(raw)
