"""Water Authority (Israel Hydrological Service) real-time hydrometric client."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

import httpx

from src.clients.http_utils import build_http_client, request_with_retry
from src.config import HydrometricStationConfig
from src.models import HydrometricReading

logger = logging.getLogger(__name__)

WATER_AUTHORITY_BASE_URL = "https://hydro.water.gov.il"
ISRAEL_TZ = ZoneInfo("Asia/Jerusalem")

DEFAULT_FLOW_THRESHOLD_M3S = 0.5
DEFAULT_LEVEL_JUMP_CM = 15.0

# Candidate endpoint templates for Israel Hydrological Service / Water Authority JSON endpoints.
# The client tries them in order and degrades gracefully (returns None) if unreachable.
DEFAULT_STATION_ENDPOINTS: tuple[str, ...] = (
    "{base_url}/api/stations/{station_id}/latest",
    "{base_url}/api/hydrometric/{station_id}",
)


class WaterAuthorityClient:
    """Polls real-time discharge (m^3/s) and water-level (cm) from hydro.water.gov.il."""

    def __init__(
        self,
        *,
        base_url: str = WATER_AUTHORITY_BASE_URL,
        endpoint_templates: tuple[str, ...] = DEFAULT_STATION_ENDPOINTS,
        mock_flow_m3s: Optional[float] = None,
        mock_level_jump_cm: Optional[float] = None,
        timeout: float = 15.0,
        max_retries: int = 2,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.endpoint_templates = endpoint_templates
        self.mock_flow_m3s = mock_flow_m3s
        self.mock_level_jump_cm = mock_level_jump_cm
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)
        self._host_blocked_this_cycle = False

    def reset_cycle_state(self) -> None:
        """Clear per-cycle circuit breaker before starting a new monitoring pass."""
        self._host_blocked_this_cycle = False

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "WaterAuthorityClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_station_reading(
        self,
        station_config: Optional[HydrometricStationConfig],
        *,
        now: Optional[datetime] = None,
    ) -> Optional[HydrometricReading]:
        """Fetch latest discharge/water-level reading for a stream's hydrometric gauge.

        - If `--mock-flow` (or mock level jump) is active, returns a deterministic mock reading
          even when a stream has no real gauge ID configured.
        - If no gauge or station_id is configured, returns None gracefully.
        - If the Water Authority endpoint is unreachable or returns invalid data, logs a warning
          and returns None without crashing.
        """
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))

        if self.mock_flow_m3s is not None or self.mock_level_jump_cm is not None:
            return HydrometricReading(
                station_id=station_config.station_id if station_config else "mock",
                station_name_he=(
                    station_config.name_he
                    if station_config
                    else "תחנה הידרומטרית (בדיקת סימולציה)"
                ),
                timestamp=ref_now,
                flow_m3s=self.mock_flow_m3s,
                water_level_cm=None,
                level_jump_cm=self.mock_level_jump_cm,
                is_mock=True,
                source_url="mock://water-authority",
            )

        if station_config is None or not station_config.station_id:
            logger.debug("No hydrometric station_id configured; skipping gauge poll.")
            return None

        if self._host_blocked_this_cycle:
            return None

        station_id = station_config.station_id
        for template in self.endpoint_templates:
            url = template.format(base_url=self.base_url, station_id=station_id)
            try:
                response = request_with_retry(
                    self._client,
                    "GET",
                    url,
                    max_retries=self.max_retries,
                )
                if response.status_code == 403:
                    logger.info(
                        "Water Authority host blocked automated poll for station %s (HTTP 403); "
                        "skipping remaining gauges for this cycle.",
                        station_id,
                    )
                    self._host_blocked_this_cycle = True
                    return None
                if response.status_code != 200:
                    logger.debug(
                        "Water Authority endpoint %s returned HTTP %s",
                        url,
                        response.status_code,
                    )
                    continue

                payload = response.json()
                reading = parse_hydrometric_payload(
                    payload,
                    station_id=station_id,
                    station_name_he=station_config.name_he,
                    now=ref_now,
                    source_url=url,
                )
                if reading is not None:
                    return reading
            except Exception as exc:
                logger.warning(
                    "Water Authority fetch failed for station %s (%s): %s",
                    station_id,
                    url,
                    exc,
                )

        logger.warning(
            "Hydrometric station %s (%s) unavailable; continuing without gauge verification.",
            station_id,
            station_config.name_he,
        )
        return None


def is_flow_above_threshold(
    reading: Optional[HydrometricReading],
    station_config: Optional[HydrometricStationConfig],
) -> tuple[bool, str]:
    """Determine if a hydrometric reading confirms active flood flow."""
    if reading is None:
        return False, "no_reading"

    flow_threshold = (
        station_config.flow_threshold_m3s
        if station_config is not None
        else DEFAULT_FLOW_THRESHOLD_M3S
    )
    level_jump_threshold = (
        station_config.level_jump_cm
        if station_config is not None
        else DEFAULT_LEVEL_JUMP_CM
    )

    flow_exceeded = (
        reading.flow_m3s is not None and reading.flow_m3s >= flow_threshold
    )
    level_exceeded = (
        reading.level_jump_cm is not None and reading.level_jump_cm >= level_jump_threshold
    )

    if flow_exceeded and level_exceeded:
        return True, "flow_and_level_jump_exceeded"
    if flow_exceeded:
        return True, "flow_threshold_exceeded"
    if level_exceeded:
        return True, "level_jump_exceeded"
    return False, "below_threshold"


def parse_hydrometric_payload(
    payload: Any,
    *,
    station_id: str,
    station_name_he: str,
    now: datetime,
    source_url: Optional[str] = None,
) -> Optional[HydrometricReading]:
    """Parse flexible JSON payloads returned by Water Authority / HydroSite endpoints.

    Supports:
      - Single reading dict: {"flow_m3s": 2.4, "water_level_cm": 65, "level_jump_cm": 22, "timestamp": ...}
      - Time-series wrapper: {"data": [...]} or {"readings": [...]} or {"values": [...]}
        where level_jump_cm is computed automatically as (latest_level - baseline_level)
        if not explicitly provided.
      - Raw list of reading dicts.
    """
    ref_now = _ensure_utc(now)

    records: list[dict[str, Any]] = []
    if isinstance(payload, list):
        records = [r for r in payload if isinstance(r, dict)]
    elif isinstance(payload, dict):
        for list_key in ("data", "readings", "values", "observations", "items"):
            candidate = payload.get(list_key)
            if isinstance(candidate, list) and candidate:
                records = [r for r in candidate if isinstance(r, dict)]
                break
        if not records:
            records = [payload]
    else:
        return None

    if not records:
        return None

    parsed_points: list[tuple[datetime, Optional[float], Optional[float], Optional[float]]] = []
    for rec in records:
        flow = _extract_float(rec, ("flow_m3s", "discharge", "flow", "Q", "q", "flowRate"))
        level = _extract_float(
            rec, ("water_level_cm", "level_cm", "waterLevel", "level", "H", "h")
        )
        level_jump = _extract_float(rec, ("level_jump_cm", "levelJumpCm", "delta_level_cm"))
        if flow is None and level is None and level_jump is None:
            continue

        ts = _extract_timestamp(rec) or ref_now
        parsed_points.append((ts, flow, level, level_jump))

    if not parsed_points:
        return None

    parsed_points.sort(key=lambda item: item[0])
    latest_ts, latest_flow, latest_level, explicit_jump = parsed_points[-1]

    computed_jump = explicit_jump
    if computed_jump is None and latest_level is not None and len(parsed_points) >= 2:
        earlier_levels = [pt[2] for pt in parsed_points[:-1] if pt[2] is not None]
        if earlier_levels:
            baseline = min(earlier_levels)
            computed_jump = round(max(0.0, latest_level - baseline), 2)

    return HydrometricReading(
        station_id=station_id,
        station_name_he=station_name_he,
        timestamp=latest_ts,
        flow_m3s=round(max(0.0, latest_flow), 3) if latest_flow is not None else None,
        water_level_cm=round(latest_level, 2) if latest_level is not None else None,
        level_jump_cm=round(computed_jump, 2) if computed_jump is not None else None,
        is_mock=False,
        source_url=source_url,
    )


def _extract_float(record: dict[str, Any], keys: tuple[str, ...]) -> Optional[float]:
    for key in keys:
        if key in record and record[key] is not None:
            try:
                return float(record[key])
            except (TypeError, ValueError):
                continue
    return None


def _extract_timestamp(record: dict[str, Any]) -> Optional[datetime]:
    for key in ("timestamp", "datetime", "time", "date", "measuredAt"):
        raw = record.get(key)
        if not raw:
            continue
        try:
            dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=ISRAEL_TZ)
            return dt.astimezone(timezone.utc)
        except ValueError:
            continue
    return None


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
