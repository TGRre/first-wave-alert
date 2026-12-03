"""Tests for Phase 2 real-time flood verification, state machine, Water Authority client & Admin HITL."""

import csv
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from src.bot_callbacks import AdminCallbackHandler, parse_callback_data
from src.clients.ims_client import IMSClient
from src.clients.ims_rss_client import IMSRSSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient
from src.clients.water_authority_client import (
    WaterAuthorityClient,
    is_flow_above_threshold,
    parse_hydrometric_payload,
)
from src.config import AppSettings, HydrometricStationConfig, load_streams_config
from src.models import (
    AlertSeverity,
    ConfirmationSource,
    FloodEvaluation,
    SoilState,
    SoilStateSource,
    StreamState,
)
from src.notifier import (
    TelegramNotifier,
    build_admin_inline_keyboard,
    format_confirmed_flood_update,
)
from src.runner import FirstWaveRunner
from src.state import StateManager
from src.verifier import FloodVerifier


def _dummy_eval(
    *,
    stream_id: str = "nahal_og",
    peak_30m: float = 10.8,
    peak_60m: float = 13.2,
) -> FloodEvaluation:
    return FloodEvaluation(
        stream_id=stream_id,
        stream_name_he="נחל אוג",
        observation_point_name="גשר נחל אוג ליד נבי מוסא",
        evaluated_at=datetime(2025, 11, 20, 14, 0, tzinfo=timezone.utc),
        should_alert=True,
        soil_state=SoilState.DRY,
        soil_state_source=SoilStateSource.DRY,
        soil_moisture_0_to_7cm=0.12,
        antecedent_48h_mm=0.0,
        active_min_mm_30m=8.0,
        active_min_mm_60m=12.0,
        peak_mm_30m=peak_30m,
        peak_mm_60m=peak_60m,
        severity=AlertSeverity.MEDIUM,
    )


def test_state_machine_lifecycle_idle_watch_confirmed_subside(tmp_path: Path) -> None:
    """Verify full IDLE -> WATCH_ALERT_SENT -> CONFIRMED_FLOOD -> IDLE lifecycle."""
    state = StateManager(tmp_path / "state.db")
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    # 1. Starts IDLE
    rec0 = state.get_stream_state("nahal_og")
    assert rec0.state == StreamState.IDLE

    # 2. Alert sent -> WATCH_ALERT_SENT with alert_sent_at, peak_intensity_mm, channel_message_id
    rec1 = state.record_alert(_dummy_eval(), sent_at=t0, channel_message_id=777)
    assert rec1.state == StreamState.WATCH_ALERT_SENT
    assert rec1.alert_sent_at == t0
    assert rec1.peak_intensity_mm == pytest.approx(13.2)
    assert rec1.channel_message_id == 777

    # 3. Confirmed -> CONFIRMED_FLOOD
    t1 = t0 + timedelta(minutes=25)
    rec2 = state.transition_to_confirmed(
        "nahal_og",
        source=ConfirmationSource.HYDROMETRIC_GAUGE,
        confirmed_at=t1,
        flow_m3s=3.2,
    )
    assert rec2.state == StreamState.CONFIRMED_FLOOD
    assert rec2.confirmed_at == t1
    assert rec2.confirmed_flow_m3s == pytest.approx(3.2)
    assert rec2.channel_message_id == 777  # preserves original watch alert message ID

    # 4. In CONFIRMED_FLOOD, watch alerts are suppressed EVEN IF rain doubles during cooldown
    d_during = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=30.0,
        current_peak_mm_60m=40.0,
        flow_active=False,
        now=t1 + timedelta(minutes=30),
    )
    assert d_during.should_send is False
    assert d_during.reason == "confirmed_flood_cooldown_active"

    # 5. Even after cooldown expires, if flow is STILL active -> stay suppressed
    d_still_flowing = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=12.0,
        current_peak_mm_60m=15.0,
        flow_active=True,
        now=t1 + timedelta(minutes=200),
    )
    assert d_still_flowing.should_send is False
    assert d_still_flowing.reason == "confirmed_flood_flow_active"
    assert state.maybe_subside_to_idle(
        "nahal_og", cooldown_minutes=180, flow_active=True, now=t1 + timedelta(minutes=200)
    ) is False

    # 6. Once cooldown expires AND flow subsides -> transitions back to IDLE
    assert state.maybe_subside_to_idle(
        "nahal_og", cooldown_minutes=180, flow_active=False, now=t1 + timedelta(minutes=200)
    ) is True
    assert state.get_stream_state("nahal_og").state == StreamState.IDLE

    d_after = state.check_cooldown(
        "nahal_og",
        cooldown_minutes=180,
        current_peak_mm_30m=10.0,
        current_peak_mm_60m=13.0,
        flow_active=False,
        now=t1 + timedelta(minutes=205),
    )
    assert d_after.should_send is True


def test_phase1_sqlite_database_migrates_cleanly(tmp_path: Path) -> None:
    """Opening an existing Phase 1 SQLite DB transparently adds Phase 2 columns."""
    db_path = tmp_path / "legacy_state.db"
    conn = sqlite3.connect(db_path)
    with conn:
        conn.execute(
            """
            CREATE TABLE stream_alerts (
                stream_id TEXT PRIMARY KEY,
                last_alert_at TEXT NOT NULL,
                peak_mm_30m REAL NOT NULL,
                peak_mm_60m REAL NOT NULL,
                severity TEXT NOT NULL,
                alert_count INTEGER NOT NULL DEFAULT 1
            )
            """
        )
        conn.execute(
            "INSERT INTO stream_alerts VALUES (?, ?, ?, ?, ?, ?)",
            ("nahal_og", "2025-11-20T12:00:00+00:00", 10.5, 13.0, "בינוני", 1),
        )
    conn.close()

    state = StateManager(db_path)
    rec = state.get_stream_state("nahal_og")
    assert rec.state == StreamState.WATCH_ALERT_SENT
    assert rec.peak_mm_30m == pytest.approx(10.5)
    assert rec.alert_sent_at is not None


def test_water_authority_client_parsing_mock_and_graceful_fallback() -> None:
    now = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)
    station_cfg = HydrometricStationConfig(
        station_id="21150",
        name_he="נחל דרגה",
        flow_threshold_m3s=0.5,
        level_jump_cm=15.0,
    )

    # 1. Time-series payload parses latest flow and auto-computes level_jump_cm
    payload = {
        "data": [
            {"datetime": "2025-11-20T11:30:00Z", "discharge": 0.0, "water_level_cm": 12.0},
            {"datetime": "2025-11-20T11:50:00Z", "discharge": 2.75, "water_level_cm": 34.5},
        ]
    }
    reading = parse_hydrometric_payload(
        payload, station_id="21150", station_name_he="נחל דרגה", now=now
    )
    assert reading is not None
    assert reading.flow_m3s == pytest.approx(2.75)
    assert reading.level_jump_cm == pytest.approx(22.5)
    triggered, reason = is_flow_above_threshold(reading, station_cfg)
    assert triggered is True
    assert reason == "flow_and_level_jump_exceeded"

    # 2. Unreachable endpoint degrades gracefully to None
    def _fail(_: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("down")

    with httpx.Client(transport=httpx.MockTransport(_fail)) as http_client:
        wa = WaterAuthorityClient(http_client=http_client, max_retries=1)
        assert wa.fetch_station_reading(station_cfg, now=now) is None
        # No station_id configured -> None without error
        assert wa.fetch_station_reading(HydrometricStationConfig(name_he="ללא מדיד"), now=now) is None

    # 3. --mock-flow works even when stream has no configured station_id
    wa_mock = WaterAuthorityClient(mock_flow_m3s=3.2)
    mock_reading = wa_mock.fetch_station_reading(None, now=now)
    assert mock_reading is not None
    assert mock_reading.is_mock is True
    assert mock_reading.flow_m3s == pytest.approx(3.2)
    assert is_flow_above_threshold(mock_reading, None)[0] is True


def test_auto_confirmation_via_mock_flow_from_watch_and_idle(tmp_path: Path) -> None:
    """Runner auto-confirms flood via --mock-flow from both WATCH_ALERT_SENT and IDLE."""
    registry = load_streams_config(Path("config/streams.yaml"))
    settings = AppSettings(
        state_db_path=tmp_path / "state.db",
        events_log_path=tmp_path / "events_log.csv",
        output_dir=tmp_path / "output",
        admin_chat_id="999001",
    )
    state = StateManager(settings.state_db_path)
    sent_requests: list[tuple[str, dict]] = []

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/getMe"):
            return httpx.Response(200, json={"ok": True, "result": {"username": "FirstWave11Bot"}})
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        sent_requests.append((req.url.path, body))
        msg_id = 100 + len(sent_requests)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": msg_id}})

    offline_503 = httpx.MockTransport(lambda req: httpx.Response(503))
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    with (
        httpx.Client(transport=offline_503) as offline_http,
        httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http,
    ):
        om = OpenMeteoClient(http_client=offline_http, max_retries=1)
        rss = IMSRSSClient(feed_urls=("https://example.test/rss",), http_client=offline_http, max_retries=1)
        rv = RainViewerClient(http_client=offline_http, max_retries=1)
        notifier = TelegramNotifier(
            "BOT_TOKEN",
            "@flood_channel",
            admin_chat_id="999001",
            http_client=tg_http,
            max_retries=1,
        )
        wa = WaterAuthorityClient(mock_flow_m3s=3.2)

        runner = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="dry_spike"),
            open_meteo_client=om,
            ims_rss_client=rss,
            rainviewer_client=rv,
            state_manager=state,
            notifier=notifier,
            water_authority_client=wa,
        )

        # Pass 1: dry_spike + mock_flow=3.2 -> Watch Alert + Confirmed Flood reply (no Admin verify message!)
        outcomes = runner.run_once(stream_id="nahal_og", dry_run=False, include_radar=False, now=t0)
        out = outcomes[0]
        assert out.delivery is not None and out.delivery.delivered is True
        assert out.delivery.message_id == 101
        assert out.admin_prompt_delivery is None
        assert out.verification is not None and out.verification.confirmed is True
        assert out.verification.previous_state == StreamState.WATCH_ALERT_SENT
        assert out.verification.new_state == StreamState.CONFIRMED_FLOOD
        assert out.confirmation_delivery is not None
        assert "3.20" in out.confirmation_delivery.message_text
        assert state.get_stream_state("nahal_og").state == StreamState.CONFIRMED_FLOOD

        # Verify NO message was sent to ADMIN_CHAT_ID and confirmation replied to watch message_id=101
        assert len(sent_requests) == 2
        assert all(req_body.get("chat_id") != "999001" for _, req_body in sent_requests)
        confirm_req = sent_requests[1][1]
        assert confirm_req["chat_id"] == "@flood_channel"
        assert confirm_req["reply_to_message_id"] == 101

        # Pass 2 (10m later): already CONFIRMED_FLOOD -> no duplicate watch or confirmation
        count_before = len(sent_requests)
        out2 = runner.run_once(
            stream_id="nahal_og",
            dry_run=False,
            include_radar=False,
            now=t0 + timedelta(minutes=10),
        )[0]
        assert out2.delivery is None
        assert out2.verification is not None and out2.verification.already_confirmed is True
        assert out2.confirmation_delivery is None
        assert len(sent_requests) == count_before

        # Case B: Auto-confirm directly from IDLE (no rain alert, only mock-flow!)
        state.reset("nahal_og")
        runner_idle = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=IMSClient(mock_scenario="slow_drizzle_no_alert"),
            open_meteo_client=om,
            ims_rss_client=rss,
            rainviewer_client=rv,
            state_manager=state,
            notifier=notifier,
            water_authority_client=wa,
        )
        out_idle = runner_idle.run_once(
            stream_id="nahal_og",
            dry_run=False,
            include_radar=False,
            now=t0,
        )[0]
        assert out_idle.evaluation.should_alert is False
        assert out_idle.verification is not None
        assert out_idle.verification.previous_state == StreamState.IDLE
        assert out_idle.verification.new_state == StreamState.CONFIRMED_FLOOD
        assert out_idle.confirmation_delivery is not None


def test_admin_callback_confirm_and_false_alarm_workflow(tmp_path: Path) -> None:
    """Test Admin HITL confirm:<stream_id>, false_alarm:<stream_id>, auth check, and offset persistence."""
    registry = load_streams_config(Path("config/streams.yaml"))
    state = StateManager(tmp_path / "state.db")
    events_log = tmp_path / "events_log.csv"
    t0 = datetime(2025, 11, 20, 12, 0, tzinfo=timezone.utc)

    # Start in WATCH_ALERT_SENT with channel_message_id = 555
    state.record_alert(_dummy_eval(), sent_at=t0, channel_message_id=555)

    assert parse_callback_data("confirm:nahal_og") == ("confirm", "nahal_og")
    assert parse_callback_data("false_alarm:nahal_og") == ("false_alarm", "nahal_og")
    assert parse_callback_data("bad_payload") is None

    api_calls: list[tuple[str, dict]] = []
    fake_updates = [
        # Unauthorized user -> rejected
        {
            "update_id": 1001,
            "callback_query": {
                "id": "cb_unauth",
                "from": {"id": 111111},
                "message": {"message_id": 50, "chat": {"id": 111111}},
                "data": "confirm:nahal_og",
            },
        },
        # Authorized admin confirms flood!
        {
            "update_id": 1002,
            "callback_query": {
                "id": "cb_confirm",
                "from": {"id": 999001},
                "message": {"message_id": 51, "chat": {"id": 999001}},
                "data": "confirm:nahal_og",
            },
        },
    ]

    def _tg_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/getUpdates"):
            api_calls.append(("/getUpdates", dict(req.url.params)))
            return httpx.Response(200, json={"ok": True, "result": fake_updates})
        body = json.loads(req.content.decode("utf-8")) if req.content else {}
        api_calls.append((req.url.path, body))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 888}})

    with httpx.Client(transport=httpx.MockTransport(_tg_handler)) as tg_http:
        notifier = TelegramNotifier(
            "TOKEN",
            "@flood_channel",
            admin_chat_id="999001",
            http_client=tg_http,
            max_retries=1,
        )
        verifier = FloodVerifier(
            state_manager=state,
            notifier=notifier,
            events_log_path=events_log,
        )
        handler = AdminCallbackHandler(
            registry=registry,
            notifier=notifier,
            verifier=verifier,
            state_manager=state,
            admin_chat_id="999001",
        )

        results = handler.poll_and_process(dry_run=False, now=t0 + timedelta(minutes=15))
        assert len(results) == 2
        assert results[0].handled is False
        assert results[0].message == "unauthorized_sender"

        assert results[1].handled is True
        assert results[1].action == "confirm"
        assert results[1].verification is not None
        assert results[1].verification.new_state == StreamState.CONFIRMED_FLOOD
        assert state.get_stream_state("nahal_og").state == StreamState.CONFIRMED_FLOOD
        assert state.get_meta("telegram_last_update_id") == "1002"

        # Check public channel reply text & reply_to_message_id=555
        send_msg_calls = [body for path, body in api_calls if path.endswith("/sendMessage")]
        assert len(send_msg_calls) == 1
        assert send_msg_calls[0]["reply_to_message_id"] == 555
        assert "עדכון שטח: השיטפון בנחל אוג אומת" in send_msg_calls[0]["text"]
        assert "בנחל נחל" not in send_msg_calls[0]["text"]

        # Now test false_alarm:<stream_id> callback -> logs to events_log.csv and transitions to IDLE
        state.record_alert(_dummy_eval(), sent_at=t0 + timedelta(hours=5), channel_message_id=600)
        fa_update = {
            "update_id": 1003,
            "callback_query": {
                "id": "cb_false",
                "from": {"id": 999001},
                "message": {"message_id": 60, "chat": {"id": 999001}},
                "data": "false_alarm:nahal_og",
            },
        }
        fa_res = handler.process_update(fa_update, dry_run=False, now=t0 + timedelta(hours=5, minutes=20))
        assert fa_res is not None
        assert fa_res.handled is True
        assert fa_res.action == "false_alarm"
        assert state.get_stream_state("nahal_og").state == StreamState.IDLE

    # Verify events_log.csv recorded both confirmed_flood (1) and false_alarm (0)
    with events_log.open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 2
    assert rows[0]["outcome"] == "confirmed_flood"
    assert rows[0]["actual_flood"] == "1"
    assert rows[1]["outcome"] == "false_alarm"
    assert rows[1]["actual_flood"] == "0"


def test_confirmed_flood_hebrew_formatting_no_duplicate_nahal() -> None:
    msg_admin = format_confirmed_flood_update("נחל אוג", source=ConfirmationSource.ADMIN_HITL)
    assert "בנחל אוג אומת" in msg_admin
    assert "בנחל נחל" not in msg_admin

    msg_gauge = format_confirmed_flood_update(
        "אוג",
        source=ConfirmationSource.HYDROMETRIC_GAUGE,
        flow_m3s=4.5,
        level_jump_cm=32.0,
        station_name_he="תחנת אוג",
    )
    assert "בנחל אוג" in msg_gauge or "נחל אוג" in msg_gauge
    assert "4.50" in msg_gauge
    assert "+32.0" in msg_gauge
