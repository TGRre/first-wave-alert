"""Tests for Telegram broadcaster formatting, delivery fallback, and end-to-end runner."""

import io
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from PIL import Image

from src.analyzer import evaluate_stream
from src.clients.ims_client import IMSClient, generate_mock_rain_samples
from src.clients.ims_rss_client import IMSRSSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient
from src.config import AppSettings, load_streams_config
from src.models import RSSWarning, SoilMoistureData
from src.notifier import TELEGRAM_CAPTION_LIMIT, TelegramNotifier, format_hebrew_alert
from src.runner import FirstWaveRunner
from src.state import StateManager


def _tiny_png() -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (64, 64), (30, 120, 220)).save(buf, format="PNG")
    return buf.getvalue()


def test_hebrew_alert_format_contains_all_required_sections() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og = registry.streams[0]
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        og.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0),
        og.stations[1].station_id: [],
    }
    rss = RSSWarning(
        active=True,
        matched_title="אזהרת שיטפונות במדבר יהודה",
        matched_keyword="מדבר יהודה",
    )
    ev = evaluate_stream(
        og,
        samples,
        soil_moisture=SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.18),
        rss_warning=rss,
        now=now,
    )

    msg = format_hebrew_alert(ev)
    assert len(msg) <= TELEGRAM_CAPTION_LIMIT
    assert "נחל אוג" in msg
    assert "גשר נחל אוג ליד נבי מוסא" in msg
    assert "אזהרת השמ\"ט פעילה" in msg
    assert "מעלה אדומים" in msg
    assert "10.8" in msg
    assert "18%" in msg
    assert "14:45" in msg and "15:30" in msg
    assert "הסבר קצר" in msg
    assert "אין לרדת או להיכנס לערוץ הנחל" in msg


def test_notifier_send_photo_and_fallback_to_send_message() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    og = registry.streams[0]
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    samples = {
        og.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0),
        og.stations[1].station_id: [],
    }
    ev = evaluate_stream(og, samples, now=now)

    # Case 1: sendPhoto succeeds (and includes live station inline buttons)
    called: list[str] = []
    photo_payloads: list[bytes] = []

    def _ok_photo(req: httpx.Request) -> httpx.Response:
        called.append(req.url.path)
        if req.url.path.endswith("/getMe"):
            return httpx.Response(200, json={"ok": True, "result": {"username": "FirstWave11Bot"}})
        photo_payloads.append(req.content)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

    with httpx.Client(transport=httpx.MockTransport(_ok_photo)) as http_client:
        notifier = TelegramNotifier("TOKEN", "@chan", http_client=http_client, max_retries=1)
        res = notifier.send_alert(ev, radar_png=_tiny_png())
    assert res.delivered is True
    assert res.method == "sendPhoto"
    assert called[-1].endswith("/sendPhoto")
    assert b"https://t.me/FirstWave11Bot?start=nahal_og" in photo_payloads[0]
    assert b"https://ims.gov.il/he/observations" in photo_payloads[0]
    assert b"https://hydro.water.gov.il/" in photo_payloads[0]

    # Case 2: sendPhoto fails -> clean fallback to sendMessage (also with live station buttons)
    called_fb: list[str] = []
    fb_bodies: list[dict] = []

    def _photo_fails_text_ok(req: httpx.Request) -> httpx.Response:
        called_fb.append(req.url.path)
        if req.url.path.endswith("/getMe"):
            return httpx.Response(200, json={"ok": True, "result": {"username": "FirstWave11Bot"}})
        if req.url.path.endswith("/sendPhoto"):
            return httpx.Response(500, text="photo error")
        import json
        fb_bodies.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 2}})

    with httpx.Client(transport=httpx.MockTransport(_photo_fails_text_ok)) as http_client:
        notifier = TelegramNotifier("TOKEN", "@chan", http_client=http_client, max_retries=1)
        res_fb = notifier.send_alert(ev, radar_png=_tiny_png())
    assert res_fb.delivered is True
    assert res_fb.method == "sendMessage"
    send_paths = [p for p in called_fb if not p.endswith("/getMe")]
    assert send_paths[0].endswith("/sendPhoto")
    assert send_paths[1].endswith("/sendMessage")
    markup_str = str(fb_bodies[0]["reply_markup"])
    assert "https://t.me/FirstWave11Bot?start=nahal_og" in markup_str
    assert "https://ims.gov.il/he/observations" in markup_str
    assert "https://hydro.water.gov.il/" in markup_str


def test_end_to_end_runner_dry_run_cooldown_and_escalation(tmp_path: Path) -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "state.db",
        output_dir=tmp_path / "output",
    )
    state = StateManager(settings.state_db_path)

    # Mock all external HTTP calls offline
    offline_404 = httpx.MockTransport(lambda req: httpx.Response(503))
    with httpx.Client(transport=offline_404) as offline_http:
        om_client = OpenMeteoClient(http_client=offline_http, max_retries=1)
        rss_client = IMSRSSClient(
            feed_urls=("https://example.test/rss",),
            http_client=offline_http,
            max_retries=1,
        )
        rv_client = RainViewerClient(http_client=offline_http, max_retries=1)
        notifier = TelegramNotifier(http_client=offline_http, max_retries=1)

        t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

        # 1. Dry spike -> sends alert (dry-run)
        runner_dry = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="dry_spike"),
            open_meteo_client=om_client,
            ims_rss_client=rss_client,
            rainviewer_client=rv_client,
            state_manager=state,
            notifier=notifier,
        )
        out1 = runner_dry.run_once(dry_run=True, include_radar=False, now=t0)
        assert out1[0].evaluation.should_alert is True
        assert out1[0].delivery is not None and out1[0].delivery.delivered is True

        # 2. Repeat dry spike 10m later -> suppressed by cooldown
        out2 = runner_dry.run_once(dry_run=True, include_radar=False, now=t0 + timedelta(minutes=10))
        assert out2[0].evaluation.should_alert is True
        assert out2[0].cooldown is not None and out2[0].cooldown.should_send is False
        assert out2[0].delivery is None

        # 3. Escalation (>2x intensity) 20m later -> overrides cooldown!
        runner_esc = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="escalation"),
            open_meteo_client=om_client,
            ims_rss_client=rss_client,
            rainviewer_client=rv_client,
            state_manager=state,
            notifier=notifier,
        )
        out3 = runner_esc.run_once(dry_run=True, include_radar=False, now=t0 + timedelta(minutes=20))
        assert out3[0].cooldown is not None and out3[0].cooldown.is_escalation is True
        assert out3[0].delivery is not None and out3[0].delivery.delivered is True
        assert "הסלמה" in out3[0].delivery.message_text


def test_outdated_alert_messages_deleted_when_rain_turns_off(tmp_path: Path) -> None:
    """Alert stays while raining, gets deleted when rain turns off (0mm/60m), never deletes dashboard."""
    import json
    from src.models import StreamState

    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "state.db",
        output_dir=tmp_path / "output",
    )
    state = StateManager(settings.state_db_path)
    state.set_meta("channel_dashboard_message_id", "999")

    tg_calls: list[tuple[str, dict]] = []
    next_id = 200

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        nonlocal next_id
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        tg_calls.append((req.url.path, body))
        if req.url.path.endswith("/sendMessage"):
            next_id += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": next_id}})
        if req.url.path.endswith("/deleteMessage"):
            return httpx.Response(200, json={"ok": True, "result": True})
        return httpx.Response(200, json={"ok": True, "result": {}})

    class _ZeroRainIMS(IMSClient):
        def fetch_station_rain_48h(self, station_id, *, now=None, station_index=0, channel_id=None):
            return []

    offline_503 = httpx.MockTransport(lambda req: httpx.Response(503))
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    with (
        httpx.Client(transport=offline_503) as offline_http,
        httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http,
    ):
        om = OpenMeteoClient(http_client=offline_http, max_retries=1)
        rss = IMSRSSClient(feed_urls=("https://example.test/rss",), http_client=offline_http, max_retries=1)
        rv = RainViewerClient(http_client=offline_http, max_retries=1)
        notifier = TelegramNotifier("TOKEN", "@chan", http_client=tg_http, max_retries=1)

        # 1. Heavy spike triggers watch alert (msg_id=201)
        runner_rain = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="dry_spike"),
            open_meteo_client=om,
            ims_rss_client=rss,
            rainviewer_client=rv,
            state_manager=state,
            notifier=notifier,
        )
        out1 = runner_rain.run_once(stream_id="nahal_og", dry_run=False, include_radar=False, now=t0)[0]
        assert out1.delivery is not None and out1.delivery.message_id == 201
        assert state.get_active_alert_message_ids("nahal_og") == [201]

        # 2. Light rain still falling (peak_mm_60m > 0) during cooldown -> alert stays, NOT deleted
        runner_drizzle = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="slow_drizzle_no_alert"),
            open_meteo_client=om,
            ims_rss_client=rss,
            rainviewer_client=rv,
            state_manager=state,
            notifier=notifier,
        )
        out2 = runner_drizzle.run_once(
            stream_id="nahal_og", dry_run=False, include_radar=False, now=t0 + timedelta(minutes=20)
        )[0]
        assert out2.deleted_message_ids == ()
        assert state.get_active_alert_message_ids("nahal_og") == [201]
        assert not any(p.endswith("/deleteMessage") for p, _ in tg_calls)

        # 3. Rain completely turns off (0 mm over last 60m) -> alert 201 deleted & stream returns to IDLE!
        runner_dry = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=_ZeroRainIMS(),
            open_meteo_client=om,
            ims_rss_client=rss,
            rainviewer_client=rv,
            state_manager=state,
            notifier=notifier,
        )
        out3 = runner_dry.run_once(
            stream_id="nahal_og", dry_run=False, include_radar=False, now=t0 + timedelta(minutes=90)
        )[0]
        assert out3.deleted_message_ids == (201,)
        assert out3.stream_state == StreamState.IDLE
        assert state.get_active_alert_message_ids("nahal_og") == []
        delete_calls = [body for p, body in tg_calls if p.endswith("/deleteMessage")]
        assert len(delete_calls) == 1
        assert delete_calls[0]["message_id"] == 201
        assert delete_calls[0]["chat_id"] == "@chan"
