"""End-to-end stream monitoring pipeline orchestrator with real-time flood verification."""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Optional

from src.analyzer import evaluate_stream
from src.bot_callbacks import AdminCallbackHandler, CallbackActionResult
from src.bot_queries import PlaceQueryHandler, QueryActionResult
from src.clients.ims_client import IMSClient
from src.clients.ims_rss_client import IMSRSSClient
from src.clients.open_meteo_client import OpenMeteoClient
from src.clients.rainviewer_client import RainViewerClient
from src.clients.water_authority_client import (
    WaterAuthorityClient,
    is_flow_above_threshold,
)
from src.config import AppSettings, StreamConfig, StreamsRegistry
from src.models import (
    CooldownDecision,
    FloodEvaluation,
    HydrometricReading,
    RainSample,
    StreamSnapshot,
    StreamState,
    VerificationResult,
)
from src.notifier import DeliveryResult, TelegramNotifier
from src.state import StateManager
from src.verifier import FloodVerifier

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StreamRunOutcome:
    """Summary of one evaluation & verification pass for a single stream."""

    stream_id: str
    evaluation: FloodEvaluation
    cooldown: Optional[CooldownDecision] = None
    delivery: Optional[DeliveryResult] = None
    admin_prompt_delivery: Optional[DeliveryResult] = None
    verification: Optional[VerificationResult] = None
    confirmation_delivery: Optional[DeliveryResult] = None
    stream_state: Optional[StreamState] = None


class FirstWaveRunner:
    """Coordinates data ingestion, hydrological analysis, state machine, HITL, and verification."""

    def __init__(
        self,
        registry: StreamsRegistry,
        settings: AppSettings,
        *,
        ims_client: IMSClient,
        open_meteo_client: OpenMeteoClient,
        ims_rss_client: IMSRSSClient,
        rainviewer_client: RainViewerClient,
        state_manager: StateManager,
        notifier: TelegramNotifier,
        water_authority_client: Optional[WaterAuthorityClient] = None,
        verifier: Optional[FloodVerifier] = None,
        callback_handler: Optional[AdminCallbackHandler] = None,
        query_handler: Optional[PlaceQueryHandler] = None,
    ) -> None:
        self.registry = registry
        self.settings = settings
        self.ims_client = ims_client
        self.open_meteo_client = open_meteo_client
        self.ims_rss_client = ims_rss_client
        self.rainviewer_client = rainviewer_client
        self.state_manager = state_manager
        self.notifier = notifier
        self.water_authority_client = water_authority_client
        self.verifier = verifier or (
            FloodVerifier(
                state_manager=state_manager,
                notifier=notifier,
                water_authority_client=water_authority_client,
                events_log_path=settings.events_log_path,
                tz_name=settings.timezone,
            )
            if water_authority_client is not None
            else None
        )
        self.callback_handler = callback_handler
        self.query_handler = query_handler
        self.last_callback_results: list[CallbackActionResult] = []
        self.last_query_results: list[QueryActionResult] = []

    def evaluate_and_save_snapshot(
        self,
        stream_id: str,
        *,
        now: Optional[datetime] = None,
    ) -> Optional[StreamSnapshot]:
        """Fetch live data for one stream, evaluate it, and persist its snapshot (no alerts)."""
        stream = next((s for s in self.registry.streams if s.id == stream_id), None)
        if stream is None:
            return None
        ref_now = now or datetime.now(timezone.utc)
        station_samples: dict[int, list[RainSample]] = {}
        for idx, station in enumerate(stream.stations):
            station_samples[station.station_id] = self.ims_client.fetch_station_rain_48h(
                station.station_id,
                now=ref_now,
                station_index=idx,
            )
        soil_moisture = self.open_meteo_client.fetch_soil_moisture(
            stream.watershed_center.lat,
            stream.watershed_center.lon,
            now=ref_now,
        )
        rss_warning = self.ims_rss_client.check_flood_warning(stream.ims_rss_keywords)
        evaluation = evaluate_stream(
            stream,
            station_samples,
            soil_moisture=soil_moisture,
            rss_warning=rss_warning,
            now=ref_now,
            tz_name=self.settings.timezone,
        )
        self.state_manager.save_snapshot(evaluation)
        return self.state_manager.get_snapshot(stream.id)

    def run_once(
        self,
        *,
        stream_id: Optional[str] = None,
        dry_run: bool = False,
        include_radar: bool = True,
        poll_callbacks: Optional[bool] = None,
        now: Optional[datetime] = None,
    ) -> list[StreamRunOutcome]:
        """Run one complete check, verification, and Telegram query cycle."""
        ref_now = now or datetime.now(timezone.utc)
        self.ims_rss_client.clear_cache()

        # 0. Fetch pending Telegram updates ONCE (Admin HITL callbacks + public /status queries)
        should_poll = (not dry_run) if poll_callbacks is None else poll_callbacks
        pending_updates: list[dict] = []
        max_update_id: Optional[int] = None
        self.last_callback_results = []
        self.last_query_results = []

        if should_poll and self.callback_handler is not None:
            pending_updates, max_update_id = self.callback_handler.fetch_pending_updates()
            for update in pending_updates:
                cb_res = self.callback_handler.process_update(
                    update,
                    dry_run=dry_run,
                    now=ref_now,
                )
                if cb_res is not None:
                    self.last_callback_results.append(cb_res)
            if self.last_callback_results:
                logger.info(
                    "Processed %d Admin HITL callback action(s)",
                    len(self.last_callback_results),
                )

        streams = self.registry.streams
        if stream_id:
            streams = [s for s in streams if s.id == stream_id]
            if not streams:
                raise ValueError(f"Stream '{stream_id}' not found in registry.")

        outcomes: list[StreamRunOutcome] = []
        for stream in streams:
            outcome = self._process_stream(
                stream,
                ref_now=ref_now,
                dry_run=dry_run,
                include_radar=include_radar,
            )
            outcomes.append(outcome)

        # Answer queued public place queries AFTER stream snapshots have been refreshed
        if should_poll and self.query_handler is not None and pending_updates:
            for update in pending_updates:
                q_res = self.query_handler.process_update(
                    update,
                    dry_run=dry_run,
                    now=ref_now,
                )
                if q_res is not None:
                    self.last_query_results.append(q_res)
            if self.last_query_results:
                logger.info(
                    "Answered %d public Telegram place query/queries",
                    len(self.last_query_results),
                )

        if should_poll and self.callback_handler is not None:
            self.callback_handler.commit_update_offset(max_update_id)

        return outcomes

    def _process_stream(
        self,
        stream: StreamConfig,
        *,
        ref_now: datetime,
        dry_run: bool,
        include_radar: bool,
    ) -> StreamRunOutcome:
        logger.info("Evaluating watershed: %s (%s)", stream.id, stream.name_he)

        # 1. Fetch IMS 10-min rainfall (48h) per station
        station_samples: dict[int, list[RainSample]] = {}
        for idx, station in enumerate(stream.stations):
            samples = self.ims_client.fetch_station_rain_48h(
                station.station_id,
                now=ref_now,
                station_index=idx,
            )
            station_samples[station.station_id] = samples
            logger.debug(
                "Station %s (%s): fetched %d samples",
                station.station_id,
                station.name_he,
                len(samples),
            )

        # 2. Fetch Open-Meteo soil moisture (graceful None on error)
        soil_moisture = self.open_meteo_client.fetch_soil_moisture(
            stream.watershed_center.lat,
            stream.watershed_center.lon,
            now=ref_now,
        )

        # 3. Check official IMS RSS warnings
        rss_warning = self.ims_rss_client.check_flood_warning(stream.ims_rss_keywords)

        # 4. Poll Water Authority hydrometric station (if configured or --mock-flow active)
        hydrometric_reading: Optional[HydrometricReading] = None
        flow_active = False
        if self.water_authority_client is not None:
            hydrometric_reading = self.water_authority_client.fetch_station_reading(
                stream.hydrometric_station,
                now=ref_now,
            )
            flow_active, _ = is_flow_above_threshold(
                hydrometric_reading,
                stream.hydrometric_station,
            )

        # 5. Automatically return expired streams to IDLE once cooldown expires & flow subsides
        if self.state_manager.maybe_subside_to_idle(
            stream.id,
            cooldown_minutes=stream.cooldown_minutes,
            flow_active=flow_active,
            now=ref_now,
        ):
            logger.info("Stream %s subsided to IDLE (cooldown expired & no active flow)", stream.id)

        # 6. Run hydrological rules engine & persist latest snapshot for bot status queries
        evaluation = evaluate_stream(
            stream,
            station_samples,
            soil_moisture=soil_moisture,
            rss_warning=rss_warning,
            now=ref_now,
            tz_name=self.settings.timezone,
        )
        self.state_manager.save_snapshot(evaluation)

        logger.info(
            "Stream %s -> alert=%s | soil=%s (%s) | peak_30m=%.1fmm | peak_60m=%.1fmm | rss=%s | flow_active=%s",
            stream.id,
            evaluation.should_alert,
            evaluation.soil_state.value,
            evaluation.soil_state_source.value,
            evaluation.peak_mm_30m,
            evaluation.peak_mm_60m,
            evaluation.rss_warning.active,
            flow_active,
        )

        cooldown: Optional[CooldownDecision] = None
        delivery: Optional[DeliveryResult] = None
        admin_prompt_delivery: Optional[DeliveryResult] = None

        if evaluation.should_alert:
            # 7. Cooldown, Confirmed-Flood Lock, & Escalation Override check
            cooldown = self.state_manager.check_cooldown(
                stream.id,
                cooldown_minutes=stream.cooldown_minutes,
                current_peak_mm_30m=evaluation.peak_mm_30m,
                current_peak_mm_60m=evaluation.peak_mm_60m,
                flow_active=flow_active,
                now=ref_now,
            )

            if not cooldown.should_send:
                logger.info(
                    "Suppressing watch alert for %s (%s; %.1f min remaining)",
                    stream.id,
                    cooldown.reason,
                    cooldown.minutes_remaining,
                )
            else:
                if cooldown.is_escalation:
                    evaluation = replace(evaluation, is_escalation=True)
                    logger.warning(
                        "Escalation override triggered for %s (intensity doubled during cooldown)",
                        stream.id,
                    )

                # 8. Fetch RainViewer radar composite only when actually sending a watch alert
                radar_png: Optional[bytes] = None
                if include_radar:
                    marker = stream.marker_coords
                    radar_png = self.rainviewer_client.fetch_radar_image(
                        center_lat=stream.watershed_center.lat,
                        center_lon=stream.watershed_center.lon,
                        zoom=stream.watershed_center.radar_zoom,
                        marker_lat=marker.lat,
                        marker_lon=marker.lon,
                    )

                # 9. Broadcast Watch Alert to Telegram channel (or dry-run)
                delivery = self.notifier.send_alert(
                    evaluation,
                    radar_png=radar_png,
                    dry_run=dry_run,
                    output_dir=self.settings.output_dir,
                )

                if delivery.delivered:
                    self.state_manager.record_alert(
                        evaluation,
                        sent_at=ref_now,
                        channel_message_id=delivery.message_id,
                    )
                    logger.info(
                        "Watch alert delivered for %s via %s (message_id=%s)",
                        stream.id,
                        delivery.method,
                        delivery.message_id,
                    )

                    # 10. Send private Admin HITL inline-button verification prompt
                    admin_prompt_delivery = self.notifier.send_admin_verification_prompt(
                        evaluation,
                        channel_message_id=delivery.message_id,
                        dry_run=dry_run,
                    )
                    if (
                        admin_prompt_delivery is not None
                        and admin_prompt_delivery.delivered
                        and admin_prompt_delivery.message_id is not None
                    ):
                        self.state_manager.update_admin_message_id(
                            stream.id,
                            admin_prompt_delivery.message_id,
                        )
                else:
                    logger.error(
                        "Alert delivery FAILED for %s: %s",
                        stream.id,
                        delivery.error,
                    )

        # 11. Real-time hydrometric auto-confirmation (works in WATCH_ALERT_SENT or IDLE)
        verification: Optional[VerificationResult] = None
        confirmation_delivery: Optional[DeliveryResult] = None
        if self.verifier is not None and hydrometric_reading is not None:
            verification, confirmation_delivery = (
                self.verifier.check_hydrometric_confirmation(
                    stream,
                    reading=hydrometric_reading,
                    dry_run=dry_run,
                    now=ref_now,
                )
            )

        final_state = self.state_manager.get_stream_state(stream.id).state
        return StreamRunOutcome(
            stream_id=stream.id,
            evaluation=evaluation,
            cooldown=cooldown,
            delivery=delivery,
            admin_prompt_delivery=admin_prompt_delivery,
            verification=verification,
            confirmation_delivery=confirmation_delivery,
            stream_state=final_state,
        )
