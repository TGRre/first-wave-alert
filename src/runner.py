"""End-to-end stream monitoring pipeline orchestrator with real-time flood verification."""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Optional

from src.analyzer import evaluate_stream
from src.bot_callbacks import AdminCallbackHandler, CallbackActionResult
from src.bot_queries import (
    PlaceQueryHandler,
    QueryActionResult,
    format_channel_dashboard,
)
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
    deleted_message_ids: tuple[int, ...] = ()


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
        self.last_dashboard_delivery: Optional[DeliveryResult] = None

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
                channel_id=station.rain_channel_id,
            )
        soil_moisture = self.open_meteo_client.fetch_soil_moisture(
            stream.watershed_center.lat,
            stream.watershed_center.lon,
            now=ref_now,
        )
        rss_warning = self.ims_rss_client.check_flood_warning(stream.ims_rss_keywords)
        hydrometric_reading: Optional[HydrometricReading] = None
        if self.water_authority_client is not None:
            hydrometric_reading = self.water_authority_client.fetch_station_reading(
                stream.hydrometric_station,
                now=ref_now,
            )
        evaluation = evaluate_stream(
            stream,
            station_samples,
            soil_moisture=soil_moisture,
            rss_warning=rss_warning,
            now=ref_now,
            tz_name=self.settings.timezone,
        )
        self.state_manager.save_snapshot(
            evaluation,
            hydrometric_reading=hydrometric_reading,
        )
        return self.state_manager.get_snapshot(stream.id)

    def run_once(
        self,
        *,
        stream_id: Optional[str] = None,
        dry_run: bool = False,
        include_radar: bool = True,
        poll_callbacks: Optional[bool] = None,
        update_dashboard: bool = True,
        now: Optional[datetime] = None,
    ) -> list[StreamRunOutcome]:
        """Run one complete check, verification, dashboard update, and Telegram query cycle."""
        ref_now = now or datetime.now(timezone.utc)
        self.ims_rss_client.clear_cache()

        # 0. Fetch pending Telegram updates ONCE (Admin HITL callbacks + public /status queries)
        should_poll = (not dry_run) if poll_callbacks is None else poll_callbacks
        pending_updates: list[dict] = []
        max_update_id: Optional[int] = None
        self.last_callback_results = []
        self.last_query_results = []
        self.last_dashboard_delivery = None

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

        if self.water_authority_client is not None:
            self.water_authority_client.reset_cycle_state()

        # Pre-fetch unique IMS stations (parallel) & Open-Meteo soil moisture (batched)
        # when evaluating multiple streams so 90+ watersheds finish in seconds with minimal API calls.
        ims_cache: dict[int, list[RainSample]] = {}
        soil_cache: dict[tuple[float, float], Optional[object]] = {}
        if len(streams) > 1:
            if self.ims_client.mock_scenario is None:
                unique_ims: dict[int, Optional[int]] = {}
                for s in streams:
                    for st in s.stations:
                        if st.station_id not in unique_ims:
                            unique_ims[st.station_id] = st.rain_channel_id
                logger.info(
                    "Pre-fetching %d unique IMS stations for %d streams...",
                    len(unique_ims),
                    len(streams),
                )
                with ThreadPoolExecutor(max_workers=6) as pool:
                    fut_map = {
                        pool.submit(
                            self.ims_client.fetch_station_rain_48h,
                            sid,
                            now=ref_now,
                            channel_id=ch_id,
                        ): sid
                        for sid, ch_id in unique_ims.items()
                    }
                    for fut in as_completed(fut_map):
                        sid = fut_map[fut]
                        try:
                            ims_cache[sid] = fut.result()
                        except Exception as exc:
                            logger.warning("Pre-fetch failed for IMS station %s: %s", sid, exc)
                            ims_cache[sid] = []

            coords = [
                (s.watershed_center.lat, s.watershed_center.lon)
                for s in streams
            ]
            soil_cache = self.open_meteo_client.fetch_soil_moisture_batch(
                coords,
                now=ref_now,
            )

        outcomes: list[StreamRunOutcome] = []
        for stream in streams:
            outcome = self._process_stream(
                stream,
                ref_now=ref_now,
                dry_run=dry_run,
                include_radar=include_radar,
                ims_cache=ims_cache,
                soil_cache=soil_cache,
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

        # Update the silent live pinned channel dashboard when evaluating all streams
        if (
            update_dashboard
            and stream_id is None
            and not dry_run
            and self.notifier.bot_token
            and self.notifier.channel_id
        ):
            self._update_channel_dashboard(ref_now=ref_now, dry_run=dry_run)

        return outcomes

    def _update_channel_dashboard(
        self,
        *,
        ref_now: datetime,
        dry_run: bool = False,
    ) -> None:
        """Silently edit (or post & pin once) the live nationwide dashboard in the channel."""
        states = {
            s.id: self.state_manager.get_stream_state(s.id)
            for s in self.registry.streams
        }
        snapshots = self.state_manager.get_all_snapshots()
        dashboard_text = format_channel_dashboard(
            self.registry.streams,
            states,
            snapshots,
            updated_at=ref_now,
            tz_name=self.settings.timezone,
        )

        existing_raw = self.state_manager.get_meta("channel_dashboard_message_id")
        existing_id: Optional[int] = None
        if existing_raw:
            try:
                existing_id = int(existing_raw)
            except ValueError:
                existing_id = None
        if existing_id is None and self.settings.dashboard_message_id is not None:
            existing_id = self.settings.dashboard_message_id

        cached_username = self.state_manager.get_meta("bot_username")
        delivery = self.notifier.upsert_channel_dashboard(
            dashboard_text,
            existing_message_id=existing_id,
            bot_username=cached_username,
            dry_run=dry_run,
        )
        self.last_dashboard_delivery = delivery

        if delivery.delivered and delivery.message_id is not None:
            if existing_id != delivery.message_id:
                self.state_manager.set_meta(
                    "channel_dashboard_message_id",
                    str(delivery.message_id),
                )
            if not cached_username and self.notifier._cached_bot_username:
                self.state_manager.set_meta(
                    "bot_username",
                    self.notifier._cached_bot_username,
                )
            logger.info(
                "Updated live channel dashboard via %s (message_id=%s)",
                delivery.method,
                delivery.message_id,
            )
        elif not delivery.delivered:
            logger.warning("Channel dashboard update failed: %s", delivery.error)

    def _cleanup_old_alert_messages(
        self,
        stream_id: str,
        message_ids: list[int],
        *,
        dry_run: bool = False,
    ) -> list[int]:
        """Delete outdated alert messages for a stream from the Telegram channel (never the dashboard)."""
        dashboard_raw = self.state_manager.get_meta("channel_dashboard_message_id")
        dashboard_id: Optional[int] = None
        if dashboard_raw:
            try:
                dashboard_id = int(dashboard_raw)
            except ValueError:
                dashboard_id = None

        deleted: list[int] = []
        for msg_id in message_ids:
            if dashboard_id is not None and msg_id == dashboard_id:
                continue
            if dry_run:
                deleted.append(msg_id)
                continue
            if not self.notifier.bot_token or not self.notifier.channel_id:
                continue
            if self.notifier.delete_message(self.notifier.channel_id, msg_id):
                deleted.append(msg_id)

        if deleted:
            self.state_manager.remove_active_alert_message_ids(stream_id, deleted)
            logger.info(
                "Deleted %d outdated alert message(s) for %s: %s",
                len(deleted),
                stream_id,
                deleted,
            )
        return deleted

    def _process_stream(
        self,
        stream: StreamConfig,
        *,
        ref_now: datetime,
        dry_run: bool,
        include_radar: bool,
        ims_cache: Optional[dict[int, list[RainSample]]] = None,
        soil_cache: Optional[dict[tuple[float, float], Optional[object]]] = None,
    ) -> StreamRunOutcome:
        logger.debug("Evaluating watershed: %s (%s)", stream.id, stream.name_he)

        # 1. Fetch IMS 10-min rainfall (48h) per station (using per-cycle deduplicated cache)
        station_samples: dict[int, list[RainSample]] = {}
        for idx, station in enumerate(stream.stations):
            if ims_cache is not None and station.station_id in ims_cache:
                samples = ims_cache[station.station_id]
            else:
                samples = self.ims_client.fetch_station_rain_48h(
                    station.station_id,
                    now=ref_now,
                    station_index=idx,
                    channel_id=station.rain_channel_id,
                )
            station_samples[station.station_id] = samples
            logger.debug(
                "Station %s (%s): fetched %d samples",
                station.station_id,
                station.name_he,
                len(samples),
            )

        # 2. Fetch Open-Meteo soil moisture (from batched cycle cache or direct lookup)
        coord_key = (
            round(stream.watershed_center.lat, 4),
            round(stream.watershed_center.lon, 4),
        )
        if soil_cache is not None and coord_key in soil_cache:
            soil_moisture = soil_cache[coord_key]
        else:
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
        self.state_manager.save_snapshot(
            evaluation,
            hydrometric_reading=hydrometric_reading,
        )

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
        deleted_message_ids: list[int] = []

        # Delete outdated alert messages once rain turns off in the watershed (0 mm over last 60m)
        # or after the stream has subsided to IDLE with no active flood flow.
        active_msg_ids = self.state_manager.get_active_alert_message_ids(stream.id)
        current_state = self.state_manager.get_stream_state(stream.id).state
        rain_turned_off = (
            not evaluation.should_alert
            and evaluation.peak_mm_60m <= 0.0
            and not flow_active
        )
        if rain_turned_off and current_state != StreamState.IDLE:
            self.state_manager.transition_to_idle(stream.id, updated_at=ref_now)
            current_state = StreamState.IDLE
            logger.info(
                "Stream %s returned to IDLE (rain turned off in watershed & no active flow)",
                stream.id,
            )

        if (
            active_msg_ids
            and not evaluation.should_alert
            and not flow_active
            and current_state == StreamState.IDLE
        ):
            deleted_message_ids = self._cleanup_old_alert_messages(
                stream.id,
                active_msg_ids,
                dry_run=dry_run,
            )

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
                cached_username = self.state_manager.get_meta("bot_username")
                delivery = self.notifier.send_alert(
                    evaluation,
                    radar_png=radar_png,
                    bot_username=cached_username,
                    dry_run=dry_run,
                    output_dir=self.settings.output_dir,
                )
                if not cached_username and self.notifier._cached_bot_username:
                    self.state_manager.set_meta(
                        "bot_username",
                        self.notifier._cached_bot_username,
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
            deleted_message_ids=tuple(deleted_message_ids),
        )
