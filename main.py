"""First Wave Alert - CLI Entry Point (One-Shot Cron or APScheduler Daemon)."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Optional

from src.bot_callbacks import AdminCallbackHandler
from src.clients.ims_client import IMSClient, MOCK_SCENARIOS
from src.clients.ims_rss_client import IMSRSSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient
from src.clients.water_authority_client import WaterAuthorityClient
from src.config import AppSettings, load_streams_config
from src.notifier import TelegramNotifier
from src.runner import FirstWaveRunner, StreamRunOutcome
from src.state import StateManager
from src.verifier import FloodVerifier


def _configure_stdio_utf8() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    if hasattr(sys.stderr, "reconfigure"):
        try:
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Keep noisy HTTP client debug logs quiet unless DEBUG is explicitly requested
    if level > logging.DEBUG:
        logging.getLogger("httpx").setLevel(logging.WARNING)
        logging.getLogger("httpcore").setLevel(logging.WARNING)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="first-wave-alert",
        description="Flash Flood Early Warning System ('First Wave Alert')",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/streams.yaml"),
        help="Path to streams YAML registry (default: config/streams.yaml)",
    )
    parser.add_argument(
        "--mock",
        choices=MOCK_SCENARIOS,
        default=None,
        help="Simulate IMS station rainfall using a built-in scenario instead of live IMS API",
    )
    parser.add_argument(
        "--mock-flow",
        type=float,
        default=None,
        help="Simulate Water Authority hydrometric discharge in m^3/s (e.g. --mock-flow 3.2)",
    )
    parser.add_argument(
        "--mock-level-jump",
        type=float,
        default=None,
        help="Simulate Water Authority water-level jump in cm (e.g. --mock-level-jump 25)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print formatted Hebrew alerts and save radar PNG locally instead of posting to Telegram",
    )
    parser.add_argument(
        "--stream",
        default=None,
        help="Evaluate only a single stream ID from streams.yaml (e.g. nahal_og)",
    )
    parser.add_argument(
        "--no-radar",
        action="store_true",
        help="Skip fetching RainViewer radar imagery",
    )
    parser.add_argument(
        "--reset-state",
        action="store_true",
        help="Clear stored state machine / cooldown state (for --stream or all streams) before running",
    )
    parser.add_argument(
        "--check-callbacks-only",
        action="store_true",
        help="Poll and process pending Telegram Admin HITL inline button callbacks and exit",
    )
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="Run continuously on an interval using APScheduler (for Docker/daemon deployments)",
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=10,
        help="Polling interval in minutes when --schedule is enabled (default: 10)",
    )
    parser.add_argument(
        "--list-stations",
        action="store_true",
        help="Query live IMS Envista /stations metadata to find station IDs and exit",
    )
    parser.add_argument(
        "--search",
        default=None,
        help="Filter string used with --list-stations (e.g. 'MAALE' or 'JERUSALEM')",
    )
    return parser


def _print_dry_run_outcomes(outcomes: list[StreamRunOutcome]) -> None:
    divider = "=" * 64
    for outcome in outcomes:
        ev = outcome.evaluation
        state_str = outcome.stream_state.value if outcome.stream_state else "IDLE"
        print(f"\n{divider}")
        print(
            f"Stream: {ev.stream_id} ({ev.stream_name_he}) | "
            f"State: {state_str} | "
            f"Alert Triggered: {ev.should_alert} | "
            f"Soil: {ev.soil_state.value} ({ev.soil_state_source.value})"
        )
        print(
            f"Peak Rain: {ev.peak_mm_30m:.1f} mm / 30m | "
            f"{ev.peak_mm_60m:.1f} mm / 60m | "
            f"Antecedent 48h: {ev.antecedent_48h_mm:.1f} mm"
        )
        if outcome.cooldown and not outcome.cooldown.should_send:
            print(
                f"Suppressed ({outcome.cooldown.reason}; {outcome.cooldown.minutes_remaining:.1f} min remaining)"
            )
        elif outcome.delivery:
            print(f"Watch Alert Delivery: {outcome.delivery.method}")
            if outcome.delivery.saved_radar_path:
                print(f"Saved radar image: {outcome.delivery.saved_radar_path.resolve()}")
            print("-" * 64)
            print(outcome.delivery.message_text)

        if outcome.admin_prompt_delivery:
            print("-" * 64)
            print("[Admin HITL Prompt Preview]")
            print(outcome.admin_prompt_delivery.message_text)

        if outcome.verification and outcome.verification.confirmed:
            print("-" * 64)
            if outcome.verification.already_confirmed:
                print("Verification: ALREADY CONFIRMED (duplicate broadcast suppressed)")
            elif outcome.confirmation_delivery:
                print(
                    f"Confirmed Flood Update ({outcome.verification.source.value if outcome.verification.source else 'unknown'}):"
                )
                print(outcome.confirmation_delivery.message_text)
    print(divider)


def run_cycle(args: argparse.Namespace, settings: AppSettings) -> list[StreamRunOutcome]:
    registry = load_streams_config(args.config)
    state_manager = StateManager(settings.state_db_path)

    if args.reset_state:
        state_manager.reset(args.stream)
        logging.getLogger(__name__).info(
            "Cleared saved state for %s", args.stream or "all streams"
        )

    with (
        IMSClient(
            api_token=settings.ims_api_token,
            mock_scenario=args.mock,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as ims_client,
        OpenMeteoClient(
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as open_meteo_client,
        IMSRSSClient(
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as ims_rss_client,
        RainViewerClient(
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as rainviewer_client,
        WaterAuthorityClient(
            base_url=settings.water_authority_base_url,
            mock_flow_m3s=args.mock_flow,
            mock_level_jump_cm=args.mock_level_jump,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as water_authority_client,
        TelegramNotifier(
            bot_token=settings.telegram_bot_token,
            channel_id=settings.telegram_channel_id,
            admin_chat_id=settings.admin_chat_id,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as notifier,
    ):
        verifier = FloodVerifier(
            state_manager=state_manager,
            notifier=notifier,
            water_authority_client=water_authority_client,
            events_log_path=settings.events_log_path,
            tz_name=settings.timezone,
        )
        callback_handler = AdminCallbackHandler(
            registry=registry,
            notifier=notifier,
            verifier=verifier,
            state_manager=state_manager,
            admin_chat_id=settings.admin_chat_id,
        )

        if args.check_callbacks_only:
            results = callback_handler.poll_and_process(dry_run=args.dry_run)
            print(f"Processed {len(results)} admin callback(s).")
            for item in results:
                print(
                    f"  action={item.action} | stream={item.stream_id} | "
                    f"handled={item.handled} | {item.message}"
                )
            return []

        runner = FirstWaveRunner(
            registry=registry,
            settings=settings,
            ims_client=ims_client,
            open_meteo_client=open_meteo_client,
            ims_rss_client=ims_rss_client,
            rainviewer_client=rainviewer_client,
            state_manager=state_manager,
            notifier=notifier,
            water_authority_client=water_authority_client,
            verifier=verifier,
            callback_handler=callback_handler,
        )
        outcomes = runner.run_once(
            stream_id=args.stream,
            dry_run=args.dry_run,
            include_radar=not args.no_radar,
        )

    if args.dry_run:
        _print_dry_run_outcomes(outcomes)

    return outcomes


def main(argv: Optional[list[str]] = None) -> int:
    _configure_stdio_utf8()
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = AppSettings.from_env()
    _configure_logging(settings.log_level)
    logger = logging.getLogger(__name__)

    if args.list_stations:
        with IMSClient(
            api_token=settings.ims_api_token,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
        ) as ims_client:
            stations = ims_client.list_stations(search=args.search)
        for st in stations:
            print(
                f"ID={st.get('stationId')} | Name={st.get('name')} | "
                f"Active={st.get('active')} | Location={st.get('location')}"
            )
        print(f"Total matched stations: {len(stations)}")
        return 0

    if not args.schedule:
        run_cycle(args, settings)
        return 0

    try:
        from apscheduler.schedulers.blocking import BlockingScheduler
    except ImportError as exc:
        logger.error(
            "APScheduler is required for --schedule mode. Install via: pip install apscheduler (%s)",
            exc,
        )
        return 1

    scheduler = BlockingScheduler(timezone=settings.timezone)

    def _job() -> None:
        # Never re-reset state on subsequent scheduled ticks
        args.reset_state = False
        try:
            run_cycle(args, settings)
        except Exception:
            logger.exception("Scheduled monitoring cycle failed")

    # Execute immediately on startup, then every N minutes
    _job()
    scheduler.add_job(
        _job,
        trigger="interval",
        minutes=max(1, args.interval_minutes),
        id="first_wave_monitor",
        max_instances=1,
        coalesce=True,
    )
    logger.info(
        "Started APScheduler daemon (interval=%d min, tz=%s). Press Ctrl+C to stop.",
        args.interval_minutes,
        settings.timezone,
    )
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        logger.info("Scheduler stopped cleanly.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
