"""Tests for the 4 modular data clients (IMS, Open-Meteo, IMS RSS, RainViewer)."""

import io
from datetime import datetime, timezone

import httpx
import pytest
from PIL import Image

from src.clients.ims_client import IMSClient, MOCK_SCENARIOS, parse_ims_rain_payload
from src.clients.ims_rss_client import IMSRSSClient, match_flood_warning, parse_rss_xml
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient


def _solid_png_bytes(color: tuple[int, int, int, int], size: int = 256) -> bytes:
    img = Image.new("RGBA", (size, size), color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_ims_mock_scenarios_generate_expected_profiles() -> None:
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    for scenario in MOCK_SCENARIOS:
        client = IMSClient(mock_scenario=scenario)
        samples = client.fetch_station_rain_48h(23, now=now, station_index=0)
        assert len(samples) == 48 * 6
        assert all(s.mm >= 0 for s in samples)


def test_ims_live_payload_parser() -> None:
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    payload = {
        "stationId": 23,
        "data": [
            {
                "datetime": "2025-11-20T13:50:00+02:00",
                "channels": [
                    {"id": 1, "name": "TD", "value": 14.2, "valid": True},
                    {"id": 2, "name": "Rain", "value": 3.4, "valid": True},
                ],
            },
            {
                "datetime": "2025-11-20T14:00:00+02:00",
                "channels": [
                    {"id": 2, "name": "Rain", "value": 4.1, "valid": False},  # invalid -> ignored
                ],
            },
        ],
    }
    samples = parse_ims_rain_payload(payload, now=now)
    assert len(samples) == 1
    assert samples[0].mm == pytest.approx(3.4)


def test_open_meteo_client_parses_latest_past_hour() -> None:
    now = datetime(2025, 11, 20, 10, 30, tzinfo=timezone.utc)
    body = {
        "hourly": {
            "time": [
                "2025-11-20T09:00",
                "2025-11-20T10:00",
                "2025-11-20T11:00",
            ],
            "soil_moisture_0_to_7cm": [0.22, 0.29, 0.35],
            "soil_moisture_7_to_28cm": [0.20, 0.24, 0.28],
        }
    }
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=body))
    with httpx.Client(transport=transport) as http_client:
        client = OpenMeteoClient(http_client=http_client)
        result = client.fetch_soil_moisture(31.78, 35.30, now=now)

    assert result is not None
    assert result.moisture_0_to_7cm == pytest.approx(0.29)
    assert result.moisture_7_to_28cm == pytest.approx(0.24)


def test_open_meteo_client_returns_none_on_error() -> None:
    def _fail(_: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timeout")

    transport = httpx.MockTransport(_fail)
    with httpx.Client(transport=transport) as http_client:
        client = OpenMeteoClient(http_client=http_client, max_retries=1)
        assert client.fetch_soil_moisture(31.78, 35.30) is None


def test_ims_rss_matching_hebrew_and_english() -> None:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>IMS Alerts</title>
        <item>
          <title>אזהרת חום כבד בבקעת הירדן</title>
          <description>עומס חום קיצוני במדבר יהודה</description>
        </item>
        <item>
          <title>אזהרה כתומה על שיטפונות במדבר יהודה וים המלח</title>
          <description>חשש ממשי לשיטפונות בזק בנחלי מדבר יהודה</description>
          <link>https://ims.gov.il/alerts/123</link>
        </item>
      </channel>
    </rss>
    """
    items = parse_rss_xml(rss_xml)
    assert len(items) == 2

    # Matches Nahal Og keywords
    og_warning = match_flood_warning(items, ["מדבר יהודה", "ים המלח"])
    assert og_warning.active is True
    assert og_warning.matched_keyword == "מדבר יהודה"
    assert "שיטפונות" in (og_warning.matched_title or "")

    # Does NOT match unrelated region (Golan Heights)
    golan_warning = match_flood_warning(items, ["רמת הגולן", "הגליל העליון"])
    assert golan_warning.active is False


def test_ims_rss_client_graceful_on_failure() -> None:
    transport = httpx.MockTransport(lambda req: httpx.Response(503))
    with httpx.Client(transport=transport) as http_client:
        client = IMSRSSClient(
            feed_urls=("https://example.test/rss",),
            http_client=http_client,
            max_retries=1,
        )
        warning = client.check_flood_warning(["מדבר יהודה"])
    assert warning.active is False


def test_rainviewer_client_composites_valid_png() -> None:
    base_tile = _solid_png_bytes((240, 240, 240, 255))
    radar_tile = _solid_png_bytes((0, 120, 255, 180))

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "weather-maps.json" in url:
            return httpx.Response(
                200,
                json={
                    "host": "https://tilecache.rainviewer.com",
                    "radar": {"past": [{"time": 1763640000, "path": "/v2/radar/1763640000"}]},
                },
            )
        if "tilecache.rainviewer.com" in url:
            return httpx.Response(200, content=radar_tile)
        return httpx.Response(200, content=base_tile)

    transport = httpx.MockTransport(_handler)
    with httpx.Client(transport=transport) as http_client:
        client = RainViewerClient(http_client=http_client, max_retries=1)
        png_bytes = client.fetch_radar_image(
            center_lat=31.78,
            center_lon=35.30,
            zoom=11,
            marker_lat=31.7855,
            marker_lon=35.4240,
        )

    assert png_bytes is not None
    img = Image.open(io.BytesIO(png_bytes))
    assert img.format == "PNG"
    assert img.size == (512, 512)


def test_rainviewer_client_returns_none_on_timeout() -> None:
    def _timeout(_: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("tile timeout")

    transport = httpx.MockTransport(_timeout)
    with httpx.Client(transport=transport) as http_client:
        client = RainViewerClient(http_client=http_client, max_retries=1)
        assert client.fetch_radar_image(center_lat=31.78, center_lon=35.30, zoom=11) is None
