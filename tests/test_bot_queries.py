"""Tests for the 8 nationwide streams registry and interactive Telegram place query bot."""

import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from src.analyzer import evaluate_stream
from src.bot_callbacks import AdminCallbackHandler
from src.bot_queries import (
    PlaceQueryHandler,
    build_places_menu_keyboard,
    match_stream_from_query,
    parse_status_callback,
)
from src.clients.ims_client import IMSClient, generate_mock_rain_samples
from src.clients.ims_rss_client import IMSRSSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient
from src.config import AppSettings, load_streams_config
from src.models import RSSWarning, SoilMoistureData
from src.notifier import TelegramNotifier
from src.runner import FirstWaveRunner
from src.state import StateManager
from src.verifier import FloodVerifier


def test_all_nationwide_streams_configured_with_metadata() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    ids = [s.id for s in registry.streams]
    assert len(registry.streams) >= 85
    for core_id in (
        "nahal_og",
        "nahal_saar",
        "nahal_kana",
        "nahal_zin_ein_avdat",
        "nahal_arugot",
        "nahal_meshushim",
        "nahal_paran",
        "nahal_qumran",
        "nahal_kidron",
        "nahal_zohar",
        "mapalei_parod",
    ):
        assert core_id in ids

    no_gauge_flagships = {"nahal_og", "nahal_qumran", "nahal_kidron", "nahal_zohar", "mapalei_parod"}
    for stream in registry.streams:
        assert stream.region_he, f"{stream.id} missing region_he"
        assert stream.basin_he, f"{stream.id} missing basin_he"
        assert stream.access_he, f"{stream.id} missing access_he"
        assert stream.geology_he, f"{stream.id} missing geology_he"
        assert len(stream.stations) >= 2
        assert stream.observation_point_coords is not None
        assert len(stream.ims_rss_keywords) >= 2
        assert stream.hydrometric_station is not None
        if stream.id not in no_gauge_flagships:
            assert stream.hydrometric_station.station_id, f"{stream.id} missing hydrometric station_id"


def test_match_stream_from_hebrew_and_english_queries() -> None:
    registry = load_streams_config(Path("config/streams.yaml"))
    streams = registry.streams

    assert match_stream_from_query("nahal_og", streams) is not None
    assert match_stream_from_query("nahal_og", streams).id == "nahal_og"  # type: ignore[union-attr]
    assert match_stream_from_query("מה המצב בעין עבדת?", streams).id == "nahal_zin_ein_avdat"  # type: ignore[union-attr]
    assert match_stream_from_query("יש שיטפון בנחל קנה?", streams).id == "nahal_kana"  # type: ignore[union-attr]
    assert match_stream_from_query("מפל סער", streams).id == "nahal_saar"  # type: ignore[union-attr]
    assert match_stream_from_query("/status נחל אוג", streams).id == "nahal_og"  # type: ignore[union-attr]
    assert match_stream_from_query("מה המצב בנחל ערוגות?", streams).id == "nahal_arugot"  # type: ignore[union-attr]
    assert match_stream_from_query("מה המצב בנחל דן?", streams).id == "nahal_dan"  # type: ignore[union-attr]
    assert match_stream_from_query("מה המצב בנחל קומראן?", streams).id == "nahal_qumran"  # type: ignore[union-attr]
    assert match_stream_from_query("מפלי פרוד", streams).id == "mapalei_parod"  # type: ignore[union-attr]
    assert match_stream_from_query("מצוקי דרגות", streams).id == "nahal_darga"  # type: ignore[union-attr]
    assert match_stream_from_query("גשר הקנטרה", streams).id == "nahal_harod"  # type: ignore[union-attr]
    assert match_stream_from_query("55109", streams).id == "nahal_zin_ein_avdat"  # type: ignore[union-attr]
    assert parse_status_callback("status:nahal_kana") == "nahal_kana"
    assert parse_status_callback("status:region:0") == "region:0"
    assert parse_status_callback("status:all") == "all"
    assert parse_status_callback("confirm:nahal_og") is None


def test_snapshot_persistence_and_public_bot_queries(tmp_path: Path) -> None:
    """Any user (non-admin) can ask /status, tap place buttons, or query a place in Hebrew."""
    registry = load_streams_config(Path("config/streams.yaml"))
    state = StateManager(tmp_path / "state.db")
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    # Save a live snapshot for nahal_zin_ein_avdat
    zin = next(s for s in registry.streams if s.id == "nahal_zin_ein_avdat")
    samples = {
        zin.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0),
        zin.stations[1].station_id: [],
        zin.stations[2].station_id: [],
    }
    ev = evaluate_stream(
        zin,
        samples,
        soil_moisture=SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.14),
        rss_warning=RSSWarning(active=True, matched_title="אזהרת שיטפונות בנגב"),
        now=now,
    )
    state.save_snapshot(ev)
    snap = state.get_snapshot("nahal_zin_ein_avdat")
    assert snap is not None
    assert snap.peak_mm_30m == pytest.approx(10.8)
    assert snap.rss_active is True

    sent_payloads: list[tuple[str, dict]] = []

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        sent_payloads.append((req.url.path, body))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_payloads)}})

    with httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http:
        notifier = TelegramNotifier("TOKEN", "@chan", admin_chat_id="999001", http_client=tg_http, max_retries=1)
        handler = PlaceQueryHandler(
            registry=registry,
            notifier=notifier,
            state_manager=state,
        )

        # 1. Non-admin user sends /status -> gets menu with all 4 kept places
        res_menu = handler.process_update(
            {"update_id": 10, "message": {"chat": {"id": 555000}, "text": "/status"}},
            now=now,
        )
        assert res_menu is not None and res_menu.query_type == "menu"
        menu_body = sent_payloads[-1][1]
        assert menu_body["chat_id"] == "555000"
        assert menu_body["reply_markup"] == build_places_menu_keyboard(registry.streams)

        # 2. Non-admin taps inline button status:nahal_zin_ein_avdat -> gets detailed status card
        res_stream = handler.process_update(
            {
                "update_id": 11,
                "callback_query": {
                    "id": "cb_public_1",
                    "from": {"id": 555000},
                    "message": {"message_id": 1, "chat": {"id": 555000}},
                    "data": "status:nahal_zin_ein_avdat",
                },
            },
            now=now,
        )
        assert res_stream is not None and res_stream.query_type == "stream"
        assert res_stream.stream_id == "nahal_zin_ein_avdat"
        detail_msg = sent_payloads[-1][1]["text"]
        detail_markup = json.dumps(sent_payloads[-1][1]["reply_markup"])
        assert "עין עבדת" in detail_msg
        assert "10.8" in detail_msg
        assert "עין מעריף" in detail_msg
        assert "קירטון" in detail_msg
        assert "הסבר קצר" in detail_msg
        assert "https://waze.com/ul?ll=30.82250,34.76950" in detail_msg
        assert "https://www.google.com/maps/search/?api=1&amp;query=30.82250,34.76950" in detail_msg
        assert "https://waze.com/ul?ll=30.82250,34.76950" in detail_markup
        assert "https://www.google.com/maps/search/?api=1&query=30.82250,34.76950" in detail_markup

        # 3. Group chat user taps status:all -> gets compact regional nationwide overview (<4096 chars)
        res_all = handler.process_update(
            {
                "update_id": 12,
                "callback_query": {
                    "id": "cb_public_2",
                    "from": {"id": 777111},
                    "message": {"message_id": 2, "chat": {"id": -100999888}},
                    "data": "status:all",
                },
            },
            now=now,
        )
        assert res_all is not None and res_all.query_type == "all"
        summary_msg = sent_payloads[-1][1]["text"]
        assert sent_payloads[-1][1]["chat_id"] == "-100999888"
        assert len(summary_msg) < 4096
        assert "אגן" in detail_msg
        assert "מדבר יהודה" in summary_msg
        assert "גולן וחרמון" in summary_msg
        assert "נגב והר הנגב" in summary_msg
        assert "מקרא והסבר קצר" in summary_msg

        # 4. User taps a region button status:region:0 -> gets regional stream list
        res_reg = handler.process_update(
            {
                "update_id": 13,
                "callback_query": {
                    "id": "cb_public_3",
                    "from": {"id": 555000},
                    "message": {"message_id": 3, "chat": {"id": 555000}},
                    "data": "status:region:0",
                },
            },
            now=now,
        )
        assert res_reg is not None and res_reg.query_type == "region"
        reg_msg = sent_payloads[-1][1]["text"]
        assert "נחל אוג" in reg_msg


def test_runner_answers_queued_public_queries_with_fresh_snapshots(tmp_path: Path) -> None:
    """In cron mode, runner refreshes snapshots first and then answers queued /status queries."""
    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "state.db",
        events_log_path=tmp_path / "events_log.csv",
        output_dir=tmp_path / "output",
        admin_chat_id="999001",
    )
    state = StateManager(settings.state_db_path)
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    sent_messages: list[dict] = []

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/getUpdates"):
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": [
                        {
                            "update_id": 500,
                            "message": {
                                "chat": {"id": 444222},
                                "text": "מה המצב בנחל אוג?",
                            },
                        }
                    ],
                },
            )
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        sent_messages.append(body)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_messages)}})

    offline_503 = httpx.MockTransport(lambda req: httpx.Response(503))

    with (
        httpx.Client(transport=offline_503) as offline_http,
        httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http,
    ):
        notifier = TelegramNotifier("TOKEN", "@chan", admin_chat_id="999001", http_client=tg_http, max_retries=1)
        verifier = FloodVerifier(state_manager=state, notifier=notifier, events_log_path=settings.events_log_path)
        cb_handler = AdminCallbackHandler(
            registry=registry,
            notifier=notifier,
            verifier=verifier,
            state_manager=state,
            admin_chat_id="999001",
        )
        q_handler = PlaceQueryHandler(
            registry=registry,
            notifier=notifier,
            state_manager=state,
        )
        runner = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="slow_drizzle_no_alert"),
            open_meteo_client=OpenMeteoClient(http_client=offline_http, max_retries=1),
            ims_rss_client=IMSRSSClient(feed_urls=("https://example.test/rss",), http_client=offline_http, max_retries=1),
            rainviewer_client=RainViewerClient(http_client=offline_http, max_retries=1),
            state_manager=state,
            notifier=notifier,
            callback_handler=cb_handler,
            query_handler=q_handler,
        )

        runner.run_once(stream_id="nahal_og", dry_run=False, include_radar=False, now=now)
        assert len(runner.last_query_results) == 1
        assert runner.last_query_results[0].stream_id == "nahal_og"
        assert state.get_meta("telegram_last_update_id") == "500"
        assert len(sent_messages) == 1
        assert sent_messages[0]["chat_id"] == "444222"
        assert "נחל אוג" in sent_messages[0]["text"]
        assert "1.3" in sent_messages[0]["text"]  # fresh snapshot peak_30m (1.26 -> 1.3)


def test_live_pinned_channel_dashboard_posts_once_then_edits_silently(tmp_path: Path) -> None:
    """First full run posts & pins dashboard silently; second run edits the same message ID."""
    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "state.db",
        events_log_path=tmp_path / "events_log.csv",
        output_dir=tmp_path / "output",
    )
    state = StateManager(settings.state_db_path)
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    calls: list[tuple[str, dict]] = []

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        calls.append((path, body))
        if path.endswith("/getMe"):
            return httpx.Response(200, json={"ok": True, "result": {"username": "FirstWave11Bot"}})
        if path.endswith("/sendMessage"):
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 777}})
        if path.endswith("/pinChatMessage"):
            return httpx.Response(200, json={"ok": True, "result": True})
        if path.endswith("/editMessageText"):
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 777}})
        return httpx.Response(200, json={"ok": True, "result": []})

    offline_503 = httpx.MockTransport(lambda req: httpx.Response(503))

    with (
        httpx.Client(transport=offline_503) as offline_http,
        httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http,
    ):
        notifier = TelegramNotifier("TOKEN", "@flood_channel", http_client=tg_http, max_retries=1)
        runner = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="slow_drizzle_no_alert"),
            open_meteo_client=OpenMeteoClient(http_client=offline_http, max_retries=1),
            ims_rss_client=IMSRSSClient(feed_urls=("https://example.test/rss",), http_client=offline_http, max_retries=1),
            rainviewer_client=RainViewerClient(http_client=offline_http, max_retries=1),
            state_manager=state,
            notifier=notifier,
        )

        # Pass 1: posts silent dashboard (message_id=777) and pins it silently
        runner.run_once(dry_run=False, include_radar=False, now=t0)
        assert runner.last_dashboard_delivery is not None
        assert runner.last_dashboard_delivery.method == "sendMessage"
        assert runner.last_dashboard_delivery.message_id == 777
        assert state.get_meta("channel_dashboard_message_id") == "777"
        assert state.get_meta("bot_username") == "FirstWave11Bot"

        send_calls = [b for p, b in calls if p.endswith("/sendMessage")]
        pin_calls = [b for p, b in calls if p.endswith("/pinChatMessage")]
        assert len(send_calls) == 1
        assert send_calls[0]["disable_notification"] is True
        assert len(send_calls[0]["text"]) < 4096
        markup_json = json.dumps(send_calls[0]["reply_markup"])
        assert "https://hydro.water.gov.il/" in markup_json
        assert "FirstWave11Bot?start=status" in markup_json
        assert "מדבר יהודה וים המלח" in send_calls[0]["text"]
        assert "גולן וחרמון" in send_calls[0]["text"]
        assert "ערבה ואילת" in send_calls[0]["text"]
        assert "מקרא והסבר קצר" in send_calls[0]["text"]
        assert len(pin_calls) == 1
        assert pin_calls[0]["message_id"] == 777
        assert pin_calls[0]["disable_notification"] is True

        # Pass 2: edits message_id=777 silently (NO new sendMessage or pinChatMessage!)
        runner.run_once(dry_run=False, include_radar=False, now=t0)
        assert runner.last_dashboard_delivery is not None
        assert runner.last_dashboard_delivery.method == "editMessageText"
        assert runner.last_dashboard_delivery.message_id == 777
        assert len([b for p, b in calls if p.endswith("/sendMessage")]) == 1
        edit_calls = [b for p, b in calls if p.endswith("/editMessageText")]
        assert len(edit_calls) == 1
        assert edit_calls[0]["message_id"] == 777


def test_channel_dashboard_recovers_pinned_message_and_never_spams_on_edit_error(tmp_path: Path) -> None:
    """Cold DB recovers pinned dashboard via getChat; edit errors never spam new channel summaries."""
    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "cold_state.db",
        events_log_path=tmp_path / "events_log.csv",
        output_dir=tmp_path / "output",
    )
    state = StateManager(settings.state_db_path)
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    # 1. Cold state.db (no stored dashboard ID) + existing pinned dashboard #901 in Telegram -> edits #901, 0 sendMessage!
    calls_cold: list[tuple[str, dict]] = []

    def _tg_cold_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        calls_cold.append((path, body))
        if path.endswith("/getMe"):
            return httpx.Response(200, json={"ok": True, "result": {"username": "FirstWave11Bot"}})
        if path.endswith("/getChat"):
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {
                        "id": -100123456,
                        "type": "channel",
                        "pinned_message": {
                            "message_id": 901,
                            "text": "📡 לוח מצב ארצי חי — 92 נחלים ותחנות מדידה בישראל",
                        },
                    },
                },
            )
        if path.endswith("/editMessageText"):
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 901}})
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 999}})

    offline_503 = httpx.MockTransport(lambda req: httpx.Response(503))
    with (
        httpx.Client(transport=offline_503) as offline_http,
        httpx.Client(transport=httpx.MockTransport(_tg_cold_handler)) as tg_http,
    ):
        notifier = TelegramNotifier("TOKEN", "@flood_channel", http_client=tg_http, max_retries=1)
        runner = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="slow_drizzle_no_alert"),
            open_meteo_client=OpenMeteoClient(http_client=offline_http, max_retries=1),
            ims_rss_client=IMSRSSClient(feed_urls=("https://example.test/rss",), http_client=offline_http, max_retries=1),
            rainviewer_client=RainViewerClient(http_client=offline_http, max_retries=1),
            state_manager=state,
            notifier=notifier,
        )
        runner.run_once(dry_run=False, include_radar=False, now=t0)
        assert runner.last_dashboard_delivery is not None
        assert runner.last_dashboard_delivery.delivered is True
        assert runner.last_dashboard_delivery.method == "editMessageText"
        assert runner.last_dashboard_delivery.message_id == 901
        assert state.get_meta("channel_dashboard_message_id") == "901"
        assert [p for p, _ in calls_cold if p.endswith("/sendMessage")] == []
        assert [p for p, _ in calls_cold if p.endswith("/pinChatMessage")] == []

    # 2. If editMessageText fails due to missing permissions -> NEVER falls back to sendMessage!
    calls_perm: list[str] = []

    def _tg_perm_error(req: httpx.Request) -> httpx.Response:
        calls_perm.append(req.url.path)
        if req.url.path.endswith("/getChat"):
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {
                        "pinned_message": {
                            "message_id": 901,
                            "text": "📡 לוח מצב ארצי חי — 92 נחלים",
                        }
                    },
                },
            )
        if req.url.path.endswith("/editMessageText"):
            return httpx.Response(
                400,
                json={"ok": False, "description": "Bad Request: message can't be edited"},
            )
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 999}})

    with httpx.Client(transport=httpx.MockTransport(_tg_perm_error)) as tg_http:
        notifier = TelegramNotifier("TOKEN", "@flood_channel", http_client=tg_http, max_retries=1)
        res = notifier.upsert_channel_dashboard(
            "📡 <b>לוח מצב ארצי חי</b>",
            existing_message_id=901,
            bot_username="FirstWave11Bot",
        )
        assert res.delivered is False
        assert res.method == "failed"
        assert not any(p.endswith("/sendMessage") for p in calls_perm)

    # 3. Only when message is confirmed deleted AND no pinned dashboard exists -> posts & pins once
    calls_deleted: list[str] = []

    def _tg_deleted(req: httpx.Request) -> httpx.Response:
        calls_deleted.append(req.url.path)
        if req.url.path.endswith("/getChat"):
            return httpx.Response(200, json={"ok": True, "result": {"id": -100123456}})
        if req.url.path.endswith("/editMessageText"):
            return httpx.Response(
                400,
                json={"ok": False, "description": "Bad Request: message to edit not found"},
            )
        if req.url.path.endswith("/sendMessage"):
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 902}})
        if req.url.path.endswith("/pinChatMessage"):
            return httpx.Response(200, json={"ok": True, "result": True})
        return httpx.Response(200, json={"ok": True, "result": {}})

    with httpx.Client(transport=httpx.MockTransport(_tg_deleted)) as tg_http:
        notifier = TelegramNotifier("TOKEN", "@flood_channel", http_client=tg_http, max_retries=1)
        res_new = notifier.upsert_channel_dashboard(
            "📡 <b>לוח מצב ארצי חי</b>",
            existing_message_id=901,
            bot_username="FirstWave11Bot",
        )
        assert res_new.delivered is True
        assert res_new.method == "sendMessage"
        assert res_new.message_id == 902
        assert any(p.endswith("/pinChatMessage") for p in calls_deleted)

    # 4. export_live_data / import_live_data preserves channel_dashboard_message_id across cold DBs
    exported = state.export_live_data()
    hydrated = StateManager(tmp_path / "hydrated.db")
    hydrated.import_live_data(exported)
    assert hydrated.get_meta("channel_dashboard_message_id") == "901"


def test_dashboard_renders_live_hydrometric_flow_and_403_short_circuits(tmp_path: Path) -> None:
    """Live hydrometric flow/level persists in snapshots & renders in dashboard; 403 short-circuits."""
    from src.bot_queries import format_channel_dashboard
    from src.clients.water_authority_client import WaterAuthorityClient
    from src.models import HydrometricReading

    registry = load_streams_config(Path("config/streams.yaml"))
    by_id = {s.id: s for s in registry.streams}
    assert by_id["nahal_og"].hydrometric_station.station_id is None  # type: ignore[union-attr]
    assert by_id["nahal_saar"].hydrometric_station.station_id == "30124"  # type: ignore[union-attr]
    assert by_id["nahal_kana"].hydrometric_station.station_id == "17110"  # type: ignore[union-attr]
    assert by_id["nahal_zin_ein_avdat"].hydrometric_station.station_id == "55109"  # type: ignore[union-attr]

    # 1. Verify WaterAuthorityClient short-circuits on CloudFront HTTP 403 after 1 request
    request_count = 0

    def _403_handler(req: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1
        return httpx.Response(403, text="Request blocked by CloudFront")

    with httpx.Client(transport=httpx.MockTransport(_403_handler)) as http_403:
        wa = WaterAuthorityClient(http_client=http_403, max_retries=2)
        assert wa.fetch_station_reading(by_id["nahal_zin_ein_avdat"].hydrometric_station) is None
        # Second station in same cycle must be skipped immediately by circuit breaker
        assert wa.fetch_station_reading(by_id["nahal_saar"].hydrometric_station) is None
        assert request_count == 1

    # 1b. Verify OpenMeteoClient batched lookup resolves multiple coords in 1 HTTP call
    batch_calls = 0

    def _om_batch_handler(req: httpx.Request) -> httpx.Response:
        nonlocal batch_calls
        batch_calls += 1
        return httpx.Response(
            200,
            json=[
                {
                    "hourly": {
                        "time": ["2025-11-20T12:00"],
                        "soil_moisture_0_to_7cm": [0.18],
                        "soil_moisture_7_to_28cm": [0.16],
                    }
                },
                {
                    "hourly": {
                        "time": ["2025-11-20T12:00"],
                        "soil_moisture_0_to_7cm": [0.31],
                        "soil_moisture_7_to_28cm": [0.29],
                    }
                },
            ],
        )

    with httpx.Client(transport=httpx.MockTransport(_om_batch_handler)) as http_om:
        om = OpenMeteoClient(http_client=http_om, max_retries=1)
        res = om.fetch_soil_moisture_batch(
            [(31.7748, 35.3589), (33.2602, 35.7390), (31.7748, 35.3589)],
            now=datetime(2025, 11, 20, 12, 30, tzinfo=timezone.utc),
        )
        assert batch_calls == 1
        assert res[(31.7748, 35.3589)].moisture_0_to_7cm == pytest.approx(0.18)  # type: ignore[union-attr]
        assert res[(33.2602, 35.7390)].moisture_0_to_7cm == pytest.approx(0.31)  # type: ignore[union-attr]

    # 2. Verify live HydrometricReading persists in snapshot & renders in dashboard
    state = StateManager(tmp_path / "state.db")
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    zin = by_id["nahal_zin_ein_avdat"]
    ev = evaluate_stream(zin, {st.station_id: [] for st in zin.stations}, now=now)
    reading = HydrometricReading(
        station_id="55109",
        station_name_he="צין - במעלה מפל עין עבדת",
        timestamp=now,
        flow_m3s=3.45,
        water_level_cm=82.0,
    )
    state.save_snapshot(ev, hydrometric_reading=reading)
    snap = state.get_snapshot("nahal_zin_ein_avdat")
    assert snap is not None
    assert snap.flow_m3s == pytest.approx(3.45)
    assert snap.water_level_cm == pytest.approx(82.0)

    board = format_channel_dashboard(
        registry.streams,
        {s.id: state.get_stream_state(s.id) for s in registry.streams},
        state.get_all_snapshots(),
        updated_at=now,
    )
    assert '3.45 מ"ק/שנייה' in board
    assert '82 ס"מ' in board
    assert "זרימה פעילה!" in board


def test_vercel_wsgi_webhook_and_snapshot_export_import(tmp_path: Path) -> None:
    """main.py exports top-level WSGI `app` that serves healthcheck and instant Telegram replies."""
    import io

    import main as root_main
    from src.webhook_app import handle_telegram_update

    assert callable(root_main.app)

    # 1. Export & import snapshot round-trip between two SQLite DBs
    registry = load_streams_config(Path("config/streams.yaml"))
    src_state = StateManager(tmp_path / "src.db")
    dst_state = StateManager(tmp_path / "dst.db")
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    arugot = next(s for s in registry.streams if s.id == "nahal_arugot")
    ev = evaluate_stream(
        arugot,
        {arugot.stations[0].station_id: generate_mock_rain_samples("dry_spike", now=now, station_index=0)},
        soil_moisture=SoilMoistureData(timestamp=now, moisture_0_to_7cm=0.19),
        now=now,
    )
    src_state.save_snapshot(ev)

    exported = src_state.export_live_data()
    loaded = dst_state.import_live_data(exported)
    assert loaded == 1
    imported_snap = dst_state.get_snapshot("nahal_arugot")
    assert imported_snap is not None
    assert imported_snap.soil_moisture_0_to_7cm == pytest.approx(0.19)

    # 2. handle_telegram_update answers a Hebrew query instantly from imported snapshots
    sent: list[dict] = []

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        sent.append(body)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 10}})

    with httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http:
        notifier = TelegramNotifier("TOKEN", "@chan", http_client=tg_http, max_retries=1)
        res = handle_telegram_update(
            {"update_id": 99, "message": {"chat": {"id": 123456}, "text": "מה המצב בנחל ערוגות?"}},
            registry=registry,
            state_manager=dst_state,
            notifier=notifier,
            sync_snapshots=False,
        )
        assert res["ok"] is True
        assert res["query_handled"] is True
        assert res["query_type"] == "stream"
        assert len(sent) == 1
        assert "נחל ערוגות" in sent[0]["text"]
        assert "אגן" in sent[0]["text"]
        assert "19%" in sent[0]["text"]

    # 3. WSGI GET / returns 200 JSON healthcheck
    captured_status: list[str] = []

    def _start_resp(status: str, headers: list[tuple[str, str]]) -> None:
        captured_status.append(status)

    chunks = list(
        root_main.app(
            {"REQUEST_METHOD": "GET", "PATH_INFO": "/", "wsgi.input": io.BytesIO(b"")},
            _start_resp,
        )
    )
    assert captured_status[0].startswith("200")
    health = json.loads(b"".join(chunks).decode("utf-8"))
    assert health["ok"] is True
    assert health["streams"] == len(registry.streams)


