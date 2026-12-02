"""Domain models shared across data clients, hydrological analyzer, state, and notifier."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional


class SoilState(str, Enum):
    """Hydrological antecedent soil state."""

    DRY = "יבשה"
    WET = "רוויה"


class SoilStateSource(str, Enum):
    """Which data source determined the soil state."""

    OPEN_METEO = "open_meteo"
    ANTECEDENT_48H = "antecedent_48h"
    BOTH = "both"
    DRY = "dry"


class AlertSeverity(str, Enum):
    """Alert severity/confidence level displayed in Hebrew alerts."""

    MEDIUM = "בינוני"
    HIGH = "גבוה"
    CRITICAL = "גבוה מאוד"

    def boosted(self) -> "AlertSeverity":
        """Boost severity by one tier when an official IMS flood warning is active."""
        if self == AlertSeverity.MEDIUM:
            return AlertSeverity.HIGH
        return AlertSeverity.CRITICAL


@dataclass(frozen=True)
class RainSample:
    """Single 10-minute rainfall observation from an IMS station."""

    timestamp: datetime
    mm: float


@dataclass(frozen=True)
class SoilMoistureData:
    """Volumetric soil moisture reading from Open-Meteo (m^3/m^3)."""

    timestamp: datetime
    moisture_0_to_7cm: float
    moisture_7_to_28cm: Optional[float] = None


@dataclass(frozen=True)
class RSSWarning:
    """Result of checking official IMS RSS warnings for a stream."""

    active: bool
    matched_title: Optional[str] = None
    matched_keyword: Optional[str] = None
    link: Optional[str] = None


@dataclass(frozen=True)
class StationMetrics:
    """Computed sliding-window intensities and antecedent totals for a station."""

    station_id: int
    station_name_he: str
    weight: float
    eta_minutes_min: int
    eta_minutes_max: int
    mm_30m: float
    mm_60m: float
    antecedent_48h_mm: float
    peak_time: Optional[datetime]
    triggered: bool
    exceedance_ratio: float


@dataclass(frozen=True)
class FloodEvaluation:
    """Complete hydrological analysis result for one stream."""

    stream_id: str
    stream_name_he: str
    observation_point_name: str
    evaluated_at: datetime
    should_alert: bool
    soil_state: SoilState
    soil_state_source: SoilStateSource
    soil_moisture_0_to_7cm: Optional[float]
    antecedent_48h_mm: float
    active_min_mm_30m: float
    active_min_mm_60m: float
    station_metrics: list[StationMetrics] = field(default_factory=list)
    triggering_stations: list[StationMetrics] = field(default_factory=list)
    peak_mm_30m: float = 0.0
    peak_mm_60m: float = 0.0
    eta_earliest: Optional[datetime] = None
    eta_latest: Optional[datetime] = None
    severity: Optional[AlertSeverity] = None
    rss_warning: RSSWarning = field(default_factory=lambda: RSSWarning(active=False))
    is_escalation: bool = False


class StreamState(str, Enum):
    """Lifecycle state machine for a monitored desert stream."""

    IDLE = "IDLE"
    WATCH_ALERT_SENT = "WATCH_ALERT_SENT"
    CONFIRMED_FLOOD = "CONFIRMED_FLOOD"


class ConfirmationSource(str, Enum):
    """Source that confirmed an active flash flood."""

    HYDROMETRIC_GAUGE = "hydrometric_gauge"
    ADMIN_HITL = "admin_hitl"
    MOCK_FLOW = "mock_flow"


@dataclass(frozen=True)
class HydrometricReading:
    """Real-time discharge / water-level reading from a Water Authority gauge."""

    station_id: Optional[str]
    station_name_he: str
    timestamp: datetime
    flow_m3s: Optional[float] = None
    water_level_cm: Optional[float] = None
    level_jump_cm: Optional[float] = None
    is_mock: bool = False
    source_url: Optional[str] = None


@dataclass(frozen=True)
class StreamStateRecord:
    """Persisted lifecycle state for a single stream."""

    stream_id: str
    state: StreamState = StreamState.IDLE
    alert_sent_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    peak_intensity_mm: float = 0.0
    peak_mm_30m: float = 0.0
    peak_mm_60m: float = 0.0
    severity: Optional[str] = None
    channel_message_id: Optional[int] = None
    admin_message_id: Optional[int] = None
    confirmation_source: Optional[str] = None
    confirmed_flow_m3s: Optional[float] = None
    alert_count: int = 0
    updated_at: Optional[datetime] = None


@dataclass(frozen=True)
class VerificationResult:
    """Outcome of real-time hydrometric or Admin HITL flood verification."""

    stream_id: str
    previous_state: StreamState
    new_state: StreamState
    confirmed: bool
    already_confirmed: bool = False
    source: Optional[ConfirmationSource] = None
    reading: Optional[HydrometricReading] = None
    channel_message_id: Optional[int] = None
    reason: str = ""


@dataclass(frozen=True)
class StreamSnapshot:
    """Latest persisted hydrological evaluation snapshot for on-demand bot status queries."""

    stream_id: str
    evaluated_at: datetime
    should_alert: bool
    soil_state: SoilState
    soil_state_source: SoilStateSource
    soil_moisture_0_to_7cm: Optional[float]
    antecedent_48h_mm: float
    peak_mm_30m: float
    peak_mm_60m: float
    active_min_mm_30m: float
    active_min_mm_60m: float
    rss_active: bool = False
    rss_title: Optional[str] = None
    eta_earliest: Optional[datetime] = None
    eta_latest: Optional[datetime] = None
    stations_summary: tuple[dict[str, object], ...] = ()
    flow_m3s: Optional[float] = None
    water_level_cm: Optional[float] = None
    flow_measured_at: Optional[datetime] = None
    flow_station_name_he: Optional[str] = None


@dataclass(frozen=True)
class CooldownDecision:
    """Decision returned by StateManager on whether an alert should be sent."""

    should_send: bool
    is_escalation: bool
    reason: str
    minutes_remaining: float = 0.0
