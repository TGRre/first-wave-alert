"""Open-Meteo hourly soil moisture client (no API key required)."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

import httpx

from src.clients.http_utils import build_http_client, request_with_retry
from src.models import SoilMoistureData

logger = logging.getLogger(__name__)

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


class OpenMeteoClient:
    """Queries Open-Meteo volumetric soil moisture for a watershed center."""

    def __init__(
        self,
        *,
        base_url: str = OPEN_METEO_FORECAST_URL,
        archive_url: str = OPEN_METEO_ARCHIVE_URL,
        timeout: float = 15.0,
        max_retries: int = 3,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.base_url = base_url
        self.archive_url = archive_url
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "OpenMeteoClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_soil_moisture(
        self,
        lat: float,
        lon: float,
        *,
        now: Optional[datetime] = None,
    ) -> Optional[SoilMoistureData]:
        """Return the latest hourly soil_moisture_0_to_7cm (m^3/m^3), or None on failure."""
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        params = {
            "latitude": f"{lat:.4f}",
            "longitude": f"{lon:.4f}",
            "hourly": "soil_moisture_0_to_7cm,soil_moisture_7_to_28cm",
            "timezone": "UTC",
            "past_days": 1,
            "forecast_days": 1,
        }

        try:
            response = request_with_retry(
                self._client,
                "GET",
                self.base_url,
                params=params,
                max_retries=self.max_retries,
            )
            response.raise_for_status()
            payload = response.json()
            return parse_open_meteo_soil_moisture(payload, now=ref_now)
        except Exception as exc:
            logger.warning(
                "Open-Meteo soil moisture lookup failed for (%.4f, %.4f): %s. "
                "Engine will fall back to 48h IMS antecedent rain rule.",
                lat,
                lon,
                exc,
            )
            return None

    def fetch_soil_moisture_batch(
        self,
        coords: list[tuple[float, float]],
        *,
        now: Optional[datetime] = None,
        chunk_size: int = 35,
    ) -> dict[tuple[float, float], Optional[SoilMoistureData]]:
        """Fetch latest hourly soil moisture for many coordinates in batched HTTP requests.

        Open-Meteo natively supports comma-separated latitude/longitude arrays, letting 90+
        watersheds resolve in 2-3 fast requests instead of 90+ sequential calls.
        """
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        unique_coords: list[tuple[float, float]] = []
        seen: set[tuple[float, float]] = set()
        for lat, lon in coords:
            key = (round(lat, 4), round(lon, 4))
            if key not in seen:
                seen.add(key)
                unique_coords.append(key)

        results: dict[tuple[float, float], Optional[SoilMoistureData]] = {
            k: None for k in unique_coords
        }
        if not unique_coords:
            return results

        step = max(1, chunk_size)
        for i in range(0, len(unique_coords), step):
            chunk = unique_coords[i : i + step]
            if len(chunk) == 1:
                lat, lon = chunk[0]
                results[(lat, lon)] = self.fetch_soil_moisture(lat, lon, now=ref_now)
                continue

            params = {
                "latitude": ",".join(f"{lat:.4f}" for lat, _ in chunk),
                "longitude": ",".join(f"{lon:.4f}" for _, lon in chunk),
                "hourly": "soil_moisture_0_to_7cm,soil_moisture_7_to_28cm",
                "timezone": "UTC",
                "past_days": 1,
                "forecast_days": 1,
            }
            try:
                response = request_with_retry(
                    self._client,
                    "GET",
                    self.base_url,
                    params=params,
                    max_retries=self.max_retries,
                )
                response.raise_for_status()
                payload = response.json()
                if isinstance(payload, list):
                    for key, item in zip(chunk, payload):
                        if isinstance(item, dict):
                            results[key] = parse_open_meteo_soil_moisture(item, now=ref_now)
                elif isinstance(payload, dict) and len(chunk) == 1:
                    results[chunk[0]] = parse_open_meteo_soil_moisture(payload, now=ref_now)
            except Exception as exc:
                logger.warning(
                    "Open-Meteo batched soil moisture lookup failed for chunk of %d coords: %s. "
                    "Engine will fall back to 48h IMS antecedent rain rule.",
                    len(chunk),
                    exc,
                )

        return results

    def fetch_historical_soil_moisture_payload(
        self,
        lat: float,
        lon: float,
        *,
        start_date: str,
        end_date: str,
    ) -> Optional[dict[str, Any]]:
        """Fetch raw Open-Meteo Archive JSON payload for hourly soil_moisture_0_to_7cm."""
        params = {
            "latitude": f"{lat:.4f}",
            "longitude": f"{lon:.4f}",
            "start_date": start_date,
            "end_date": end_date,
            "hourly": "soil_moisture_0_to_7cm,soil_moisture_7_to_28cm",
            "timezone": "UTC",
        }
        try:
            response = request_with_retry(
                self._client,
                "GET",
                self.archive_url,
                params=params,
                max_retries=self.max_retries,
            )
            response.raise_for_status()
            payload = response.json()
            return payload if isinstance(payload, dict) else None
        except Exception as exc:
            logger.warning(
                "Open-Meteo archive lookup failed for (%.4f, %.4f) %s..%s: %s",
                lat,
                lon,
                start_date,
                end_date,
                exc,
            )
            return None


def parse_open_meteo_hourly_series(payload: dict[str, Any]) -> list[SoilMoistureData]:
    """Parse all valid hourly soil moisture entries from an Open-Meteo payload."""
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        return []

    times = hourly.get("time") or []
    shallow = hourly.get("soil_moisture_0_to_7cm") or []
    deep = hourly.get("soil_moisture_7_to_28cm") or []

    series: list[SoilMoistureData] = []
    for idx, raw_time in enumerate(times):
        if idx >= len(shallow) or shallow[idx] is None:
            continue
        ts = _parse_utc_hour(str(raw_time))
        if ts is None:
            continue
        try:
            val_shallow = float(shallow[idx])
        except (TypeError, ValueError):
            continue

        val_deep: Optional[float] = None
        if idx < len(deep) and deep[idx] is not None:
            try:
                val_deep = float(deep[idx])
            except (TypeError, ValueError):
                val_deep = None

        series.append(
            SoilMoistureData(
                timestamp=ts,
                moisture_0_to_7cm=val_shallow,
                moisture_7_to_28cm=val_deep,
            )
        )

    series.sort(key=lambda r: r.timestamp)
    return series


def lookup_soil_moisture_at(
    series: list[SoilMoistureData],
    *,
    now: datetime,
) -> Optional[SoilMoistureData]:
    """Return the latest hourly SoilMoistureData at or before `now` (or earliest if none prior)."""
    if not series:
        return None
    ref_now = _ensure_utc(now)
    # Binary search on sorted timestamps for fast O(log N) backtest lookups
    lo, hi = 0, len(series)
    while lo < hi:
        mid = (lo + hi) // 2
        if series[mid].timestamp <= ref_now:
            lo = mid + 1
        else:
            hi = mid
    if lo == 0:
        return series[0]
    return series[lo - 1]


def parse_open_meteo_soil_moisture(
    payload: dict[str, Any],
    *,
    now: datetime,
) -> Optional[SoilMoistureData]:
    """Extract the most recent valid hourly soil moisture observation at or before `now`."""
    series = parse_open_meteo_hourly_series(payload)
    return lookup_soil_moisture_at(series, now=now)


def _parse_utc_hour(raw: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
