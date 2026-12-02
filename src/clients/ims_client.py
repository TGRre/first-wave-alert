"""IMS Envista 10-minute rain gauge client with built-in mock scenarios."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

import httpx

from src.clients.http_utils import build_http_client, request_with_retry
from src.models import RainSample

logger = logging.getLogger(__name__)

IMS_ENVISTA_BASE_URL = "https://api.ims.gov.il/v1/envista"
ISRAEL_TZ = ZoneInfo("Asia/Jerusalem")

MOCK_SCENARIOS = (
    "dry_spike",
    "wet_spike",
    "slow_drizzle_no_alert",
    "escalation",
)


class IMSClient:
    """Fetches 10-minute rainfall observations from IMS Envista API or mock generator."""

    def __init__(
        self,
        api_token: Optional[str] = None,
        *,
        mock_scenario: Optional[str] = None,
        base_url: str = IMS_ENVISTA_BASE_URL,
        timeout: float = 15.0,
        max_retries: int = 3,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        if mock_scenario is not None and mock_scenario not in MOCK_SCENARIOS:
            raise ValueError(
                f"Unknown mock scenario '{mock_scenario}'. Valid scenarios: {', '.join(MOCK_SCENARIOS)}"
            )
        self.api_token = api_token
        self.mock_scenario = mock_scenario
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "IMSClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _auth_headers(self) -> dict[str, str]:
        if not self.api_token:
            raise ValueError(
                "IMS_API_TOKEN is required for live IMS API calls. "
                "Set IMS_API_TOKEN in .env or run with --mock <scenario>."
            )
        return {"Authorization": f"ApiToken {self.api_token}"}

    def list_stations(self, search: Optional[str] = None) -> list[dict[str, Any]]:
        """Query IMS /stations metadata endpoint to help verify real station IDs."""
        url = f"{self.base_url}/stations"
        response = request_with_retry(
            self._client,
            "GET",
            url,
            headers=self._auth_headers(),
            max_retries=self.max_retries,
        )
        response.raise_for_status()
        stations = response.json()
        if not isinstance(stations, list):
            return []

        if search:
            needle = search.strip().lower()
            filtered = []
            for st in stations:
                name = str(st.get("name", "")).lower()
                short_name = str(st.get("shortName", "")).lower()
                if needle in name or needle in short_name:
                    filtered.append(st)
            return filtered
        return stations

    def fetch_station_rain_48h(
        self,
        station_id: int,
        *,
        now: Optional[datetime] = None,
        station_index: int = 0,
        channel_id: Optional[int] = None,
    ) -> list[RainSample]:
        """Fetch last 48 hours of 10-minute Rain readings for a given IMS station."""
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))

        if self.mock_scenario is not None:
            return generate_mock_rain_samples(
                scenario=self.mock_scenario,
                now=ref_now,
                station_index=station_index,
            )

        local_now = ref_now.astimezone(ISRAEL_TZ)
        from_date = (local_now - timedelta(days=2)).strftime("%Y/%m/%d")
        to_date = (local_now + timedelta(days=1)).strftime("%Y/%m/%d")

        url = (
            f"{self.base_url}/stations/{station_id}/data/{channel_id}"
            if channel_id is not None
            else f"{self.base_url}/stations/{station_id}/data"
        )
        params = {"from": from_date, "to": to_date}

        try:
            response = request_with_retry(
                self._client,
                "GET",
                url,
                headers=self._auth_headers(),
                params=params,
                max_retries=self.max_retries,
            )
            response.raise_for_status()
            if response.status_code == 204 or not response.content.strip():
                logger.warning("IMS returned empty/204 payload for station %s", station_id)
                return []
            payload = response.json()
        except Exception as exc:
            logger.error("Failed to fetch IMS data for station %s: %s", station_id, exc)
            return []

        return parse_ims_rain_payload(payload, now=ref_now)

    def fetch_station_rain_payload_range(
        self,
        station_id: int,
        *,
        start_utc: datetime,
        end_utc: datetime,
        channel_id: Optional[int] = 1,
    ) -> dict[str, Any]:
        """Fetch raw IMS Envista JSON payload for an explicit [start_utc, end_utc] range.

        Defaults to channel_id=1 (Rain-only channel), which is ~15x smaller and faster than
        fetching all meteorological channels. Pass channel_id=None to fetch all channels.
        """
        local_start = _ensure_utc(start_utc).astimezone(ISRAEL_TZ)
        local_end = _ensure_utc(end_utc).astimezone(ISRAEL_TZ)
        from_date = local_start.strftime("%Y/%m/%d")
        to_date = (local_end + timedelta(days=1)).strftime("%Y/%m/%d")

        if channel_id is not None:
            url = f"{self.base_url}/stations/{station_id}/data/{channel_id}"
        else:
            url = f"{self.base_url}/stations/{station_id}/data"
        params = {"from": from_date, "to": to_date}

        response = request_with_retry(
            self._client,
            "GET",
            url,
            headers=self._auth_headers(),
            params=params,
            max_retries=self.max_retries,
        )
        response.raise_for_status()
        if response.status_code == 204 or not response.content.strip():
            return {"data": []}
        payload = response.json()
        return payload if isinstance(payload, dict) else {"data": []}


def parse_ims_rain_payload(payload: dict[str, Any], *, now: datetime) -> list[RainSample]:
    """Parse IMS Envista station JSON payload into sorted 48h RainSample records."""
    ref_now = _ensure_utc(now)
    return parse_ims_rain_payload_range(
        payload,
        start_utc=ref_now - timedelta(hours=48),
        end_utc=ref_now + timedelta(minutes=15),
    )


def parse_ims_rain_payload_range(
    payload: dict[str, Any],
    *,
    start_utc: datetime,
    end_utc: datetime,
) -> list[RainSample]:
    """Parse IMS Envista station JSON payload within an explicit UTC [start_utc, end_utc] window."""
    start = _ensure_utc(start_utc)
    end = _ensure_utc(end_utc)
    samples: list[RainSample] = []

    records = payload.get("data", []) if isinstance(payload, dict) else []
    for entry in records:
        raw_dt = entry.get("datetime")
        if not raw_dt:
            continue
        ts = _parse_ims_datetime(str(raw_dt))
        if ts is None or ts < start or ts > end:
            continue

        rain_mm = _extract_rain_channel(entry.get("channels", []))
        if rain_mm is not None:
            samples.append(RainSample(timestamp=ts, mm=rain_mm))

    samples.sort(key=lambda s: s.timestamp)
    return samples


def _extract_rain_channel(channels: Any) -> Optional[float]:
    if not isinstance(channels, list):
        return None
    for ch in channels:
        if not isinstance(ch, dict):
            continue
        name = str(ch.get("name", "")).strip().lower()
        if name == "rain" or name.startswith("rain_"):
            if ch.get("valid") is False:
                return None
            val = ch.get("value")
            if val is None:
                return None
            try:
                mm = float(val)
            except (TypeError, ValueError):
                return None
            return max(0.0, mm)
    return None


def _parse_ims_datetime(raw: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ISRAEL_TZ)
    return dt.astimezone(timezone.utc)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _floor_to_10min(dt: datetime) -> datetime:
    minute = (dt.minute // 10) * 10
    return dt.replace(minute=minute, second=0, microsecond=0)


def generate_mock_rain_samples(
    scenario: str,
    *,
    now: Optional[datetime] = None,
    station_index: int = 0,
) -> list[RainSample]:
    """Generate realistic 48h 10-minute rainfall series for testing and --mock runs.

    Scenarios:
      - dry_spike: Dry prior 48h, sharp convective burst over primary station
        (10.8 mm / 30m, 13.2 mm / 60m) -> triggers dry-soil alert.
      - wet_spike: Antecedent rain ~14.5 mm 10-14h ago saturates soil, then moderate-strong
        burst (6.6 mm / 30m, 8.4 mm / 60m) -> triggers wet-soil alert, would NOT trigger dry.
      - slow_drizzle_no_alert: 15.1 mm spread evenly across 6 hours (~0.42 mm / 10m ->
        1.26 mm / 30m, 2.52 mm / 60m) -> must NOT trigger alert.
      - escalation: Intense cloudburst (>2x dry_spike: 24.5 mm / 30m, 29.0 mm / 60m)
        -> triggers Cooldown Escalation Override.
    """
    if scenario not in MOCK_SCENARIOS:
        raise ValueError(f"Unknown mock scenario: {scenario}")

    end = _floor_to_10min(_ensure_utc(now or datetime.now(timezone.utc)))
    # Build 48 hours of 10-minute slots (288 slots ending at `end`)
    total_slots = 48 * 6
    slot_values: list[float] = [0.0] * total_slots

    if scenario == "dry_spike":
        if station_index == 0:
            # Last 60m: 30-60m ago = 2.4 mm, last 30m = 10.8 mm -> 60m total = 13.2 mm
            recent = [0.4, 0.8, 1.2, 3.2, 4.1, 3.5]
        else:
            # Secondary station catches lighter storm edge (does not trigger)
            recent = [0.3, 0.4, 0.5, 0.7, 0.9, 0.8]
        slot_values[-len(recent) :] = recent

    elif scenario == "wet_spike":
        # Antecedent storm 10-14 hours ago (slots -84 to -60): 14.5 mm on primary, 11.0 mm on secondary
        antecedent_slice = (
            [0.8, 1.1, 1.4, 1.8, 2.0, 1.9, 1.6, 1.3, 1.0, 0.8, 0.5, 0.3]
            if station_index == 0
            else [0.6, 0.8, 1.1, 1.3, 1.5, 1.4, 1.2, 1.0, 0.9, 0.6, 0.4, 0.2]
        )
        slot_values[-78 : -78 + len(antecedent_slice)] = antecedent_slice

        if station_index == 0:
            # Last 60m: 6.6 mm / 30m, 8.4 mm / 60m (triggers wet 5/8, below dry 8/12)
            recent = [0.4, 0.6, 0.8, 2.1, 2.5, 2.0]
        else:
            recent = [0.2, 0.3, 0.3, 0.6, 0.7, 0.5]
        slot_values[-len(recent) :] = recent

    elif scenario == "slow_drizzle_no_alert":
        # 15.12 mm over 6 hours (36 x 10-min intervals @ 0.42 mm/10m)
        drizzle_slots = 36
        rate = 0.42 if station_index == 0 else 0.35
        slot_values[-drizzle_slots:] = [rate] * drizzle_slots

    elif scenario == "escalation":
        if station_index == 0:
            # Extreme cloudburst: 24.5 mm / 30m, 29.0 mm / 60m (>2x dry_spike)
            recent = [1.0, 1.5, 2.0, 7.8, 9.2, 7.5]
        else:
            # East Jerusalem also sees heavy rain: 9.5 mm / 30m, 13.5 mm / 60m
            recent = [1.0, 1.4, 1.6, 3.0, 3.5, 3.0]
        slot_values[-len(recent) :] = recent

    samples: list[RainSample] = []
    start = end - timedelta(minutes=10 * (total_slots - 1))
    for idx, mm in enumerate(slot_values):
        ts = start + timedelta(minutes=10 * idx)
        samples.append(RainSample(timestamp=ts, mm=round(mm, 2)))
    return samples
