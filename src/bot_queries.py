"""Interactive Telegram bot query handler so anyone can ask about every monitored place."""

from __future__ import annotations

import html
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo

from src.config import StreamConfig, StreamsRegistry
from src.models import StreamSnapshot, StreamState, StreamStateRecord
from src.notifier import DeliveryResult, SAFETY_DISCLAIMER_HE, TelegramNotifier
from src.state import StateManager

logger = logging.getLogger(__name__)

STATUS_MENU_COMMANDS = frozenset({"/start", "/status", "/places", "/help"})
STATUS_MENU_KEYWORDS_HE = (
    "מצב",
    "מקומות",
    "שיטפונות",
    "שטפונות",
    "איפה",
    "תפריט",
)

# Optional live refresh callback: (stream_id) -> Optional[StreamSnapshot]
RefreshStreamFn = Callable[[str], Optional[StreamSnapshot]]


@dataclass(frozen=True)
class QueryActionResult:
    """Outcome of handling a single public user place-status query."""

    update_id: Optional[int]
    chat_id: str
    query_type: str  # "menu" | "all" | "stream"
    stream_id: Optional[str]
    handled: bool
    delivery: Optional[DeliveryResult] = None


TELEGRAM_TEXT_LIMIT = 4000

SUMMARY_LEGEND_HE = (
    "📖 <b>מקרא והסבר קצר:</b>\n"
    "• <b>צבע אזור:</b> 🟢 שקט | 🟠 אזהרת שמ\"ט (מתחת לסף) | 🔴 מוקד מתחמם/פעיל "
    "(🟡 מעל 50% מהסף · 🌊 התראת גל ראשון · 🚨 שיטפון מאומת)\n"
    "• <b>גשם (30ד' / 60ד' מול סף):</b> שיא המשקעים ב-30 דק' ובשעה האחרונה מול הסף לשיטפון "
    "(ערכים זהים = כל הגשם ירד במטח של עד 30 דק')\n"
    "• <b>🌱 לחות קרקע / רוויים:</b> ממוצע לחות הקרקע העליונה ומספר נחלים רוויים "
    "(קרקע רוויה מורידה את סף הגשם לשיטפון)\n"
    "• <b>🏛️ שמ\"ט · ⏱️ ETA · 💧 זרימה:</b> אזהרה רשמית פעילה · זמן הגעה משוער לגל הראשון · "
    "ספיקה מתחנת רשות המים"
)

STREAM_CARD_LEGEND_HE = (
    "ℹ️ <b>הסבר קצר:</b> "
    "30/60 דק' = גשם בשיא חצי שעה ובשעה האחרונה מול סף השיטפון (זהים כשהגשם ירד במטח קצר) | "
    "48 שע' ולחות קרקע = קרקע רוויה מורידה את הסף | "
    "🏛️ שמ\"ט = אזהרה רשמית | ⏱️ חלון הגעה = זמן משוער לגל הראשון"
)


def group_streams_by_region(
    streams: list[StreamConfig],
) -> list[tuple[str, list[StreamConfig]]]:
    """Group streams by region_he while preserving their config order."""
    grouped: dict[str, list[StreamConfig]] = {}
    for stream in streams:
        key = (stream.region_he or "כללי").strip()
        grouped.setdefault(key, []).append(stream)
    return list(grouped.items())


def build_places_menu_keyboard(streams: list[StreamConfig]) -> dict[str, Any]:
    """Build inline keyboard: direct stream buttons (<=12) or regional picker (>12)."""
    rows: list[list[dict[str, str]]] = [
        [{"text": f"📊 סיכום ארצי ({len(streams)} נחלים)", "callback_data": "status:all"}]
    ]
    if len(streams) <= 12:
        current_row: list[dict[str, str]] = []
        for stream in streams:
            label = (
                f"🌊 {stream.name_he} ({stream.region_he})"
                if stream.region_he
                else f"🌊 {stream.name_he}"
            )
            current_row.append({"text": label, "callback_data": f"status:{stream.id}"})
            if len(current_row) == 2:
                rows.append(current_row)
                current_row = []
        if current_row:
            rows.append(current_row)
        return {"inline_keyboard": rows}

    # Nationwide regional picker (2 regions per row; compact ASCII callback_data)
    regions = group_streams_by_region(streams)
    current_row = []
    for idx, (region_name, region_streams) in enumerate(regions):
        current_row.append(
            {
                "text": f"🗺️ {region_name} ({len(region_streams)})",
                "callback_data": f"status:region:{idx}",
            }
        )
        if len(current_row) == 2:
            rows.append(current_row)
            current_row = []
    if current_row:
        rows.append(current_row)
    return {"inline_keyboard": rows}


def build_region_streams_keyboard(streams: list[StreamConfig]) -> dict[str, Any]:
    """Build inline keyboard listing all streams inside a single region (2 per row)."""
    rows: list[list[dict[str, str]]] = []
    current_row: list[dict[str, str]] = []
    for stream in streams:
        current_row.append({"text": f"🌊 {stream.name_he}", "callback_data": f"status:{stream.id}"})
        if len(current_row) == 2:
            rows.append(current_row)
            current_row = []
    if current_row:
        rows.append(current_row)
    rows.append([{"text": "🔙 חזרה לכל האזורים", "callback_data": "status:menu"}])
    return {"inline_keyboard": rows}


def build_waze_url(lat: float, lon: float) -> str:
    """Build a direct Waze navigation deep link for WGS84 coordinates."""
    return f"https://waze.com/ul?ll={lat:.5f},{lon:.5f}&navigate=yes"


def build_google_maps_url(lat: float, lon: float) -> str:
    """Build a direct Google Maps pin/navigation link for WGS84 coordinates."""
    return f"https://www.google.com/maps/search/?api=1&query={lat:.5f},{lon:.5f}"


def build_stream_detail_keyboard(
    stream_id: str,
    stream: Optional[StreamConfig] = None,
) -> dict[str, Any]:
    """Build inline keyboard shown under a single-stream status card."""
    rows: list[list[dict[str, str]]] = []
    if stream is not None:
        coords = stream.marker_coords
        rows.append(
            [
                {"text": "🚗 ניווט Waze", "url": build_waze_url(coords.lat, coords.lon)},
                {"text": "🗺️ Google Maps", "url": build_google_maps_url(coords.lat, coords.lon)},
            ]
        )
    rows.append(
        [
            {"text": "🔄 רענן מקום זה", "callback_data": f"status:{stream_id}"},
            {"text": "📋 כל המקומות", "callback_data": "status:menu"},
        ]
    )
    return {"inline_keyboard": rows}


def _status_badge(
    state_record: StreamStateRecord,
    snapshot: Optional[StreamSnapshot],
) -> str:
    if state_record.state == StreamState.CONFIRMED_FLOOD:
        return "🚨 שיטפון מאומת!"
    if state_record.state == StreamState.WATCH_ALERT_SENT or (
        snapshot is not None and snapshot.should_alert
    ):
        return "🌊 התראת גל ראשון פעילה!"
    if snapshot is None:
        return "⏳ ממתין למדידה ראשונה"

    ratio_30 = (
        snapshot.peak_mm_30m / snapshot.active_min_mm_30m
        if snapshot.active_min_mm_30m > 0
        else 0.0
    )
    ratio_60 = (
        snapshot.peak_mm_60m / snapshot.active_min_mm_60m
        if snapshot.active_min_mm_60m > 0
        else 0.0
    )
    if max(ratio_30, ratio_60) >= 0.5:
        return "🟡 מתחמם (מעל 50% מהסף)"
    if snapshot.rss_active:
        return "🟠 אזהרת השמ\"ט באזור (גשם עדיין מתחת לסף)"
    return "🟢 שקט / במעקב"


def _format_flow_line(
    stream: StreamConfig,
    state_record: StreamStateRecord,
    snapshot: Optional[StreamSnapshot],
    *,
    compact: bool = False,
) -> str:
    """Format the current stream flow / hydrometric gauge line in Hebrew."""
    gauge = stream.hydrometric_station
    station_tag = ""
    if gauge is not None and gauge.station_id:
        station_tag = f" ({html.escape(gauge.name_he)}, #{html.escape(gauge.station_id)})"

    # 1. Live measured reading available (from Water Authority feed or --mock-flow)
    if snapshot is not None and (
        snapshot.flow_m3s is not None or snapshot.water_level_cm is not None
    ):
        parts: list[str] = []
        if snapshot.flow_m3s is not None:
            parts.append(f'<b>{snapshot.flow_m3s:.2f} מ"ק/שנייה</b>')
        if snapshot.water_level_cm is not None:
            parts.append(f'מפלס <b>{snapshot.water_level_cm:.0f} ס"מ</b>')
        threshold = gauge.flow_threshold_m3s if gauge is not None else 0.5
        active_tag = (
            " — 🌊 זרימה פעילה!"
            if snapshot.flow_m3s is not None and snapshot.flow_m3s >= threshold
            else ""
        )
        prefix = "  💧 " if compact else "💧 "
        return f"{prefix}<b>זרימה בנחל{station_tag}:</b> {' | '.join(parts)}{active_tag}"

    # 2. Confirmed active flood (from Admin HITL confirmation or recorded flow)
    if state_record.state == StreamState.CONFIRMED_FLOOD:
        prefix = "  💧 " if compact else "💧 "
        if state_record.confirmed_flow_m3s is not None:
            return (
                f"{prefix}<b>זרימה מאומתת{station_tag}:</b> "
                f'<b>{state_record.confirmed_flow_m3s:.2f} מ"ק/שנייה</b>'
            )
        return f"{prefix}<b>זרימה בנחל{station_tag}:</b> <b>זרימה פעילה אומתה בדיווח שטח!</b>"

    # 3. Official active Water Authority station ID configured (no live public API feed yet)
    prefix = "  💧 " if compact else "💧 "
    if gauge is not None and gauge.station_id:
        return (
            f"{prefix}<b>זרימה (תחנה {html.escape(gauge.station_id)} — {html.escape(gauge.name_he)}):</b> "
            "<i>לצפייה חיה לחץ על כפתור רשות המים למטה</i>"
        )

    # 4. No active Water Authority measuring station on this stream (e.g., Nahal Og)
    return f"{prefix}<b>זרימה:</b> <i>אין תחנת מדידה פעילה בנחל זה</i>"


def format_places_menu_text(streams: list[StreamConfig]) -> str:
    """Format the welcome / place-picker prompt in Hebrew."""
    if len(streams) > 12:
        return (
            f"🌊 <b>התראת גל ראשון — מערכת ארצית ({len(streams)} נחלים ותחנות מדידה)</b>\n"
            "בחר אזור מהכפתורים למטה כדי לבחור נחל ולראות אגן ניקוז, אופי אדמה ומסלע, "
            "רמת לחות בקרקע, גשם חי ותחנת מדידה הידרומטרית:\n"
            "<i>ניתן גם לכתוב ישירות שם כל נחל (למשל: נחל ערוגות, נחל משושים, נחל פארן) או /status &lt;שם&gt;.</i>"
        )
    return (
        f"🌊 <b>התראת גל ראשון — מוקדי צפייה בשיטפונות ({len(streams)} מקומות)</b>\n"
        "בחר מקום מהכפתורים למטה כדי לראות מצב גשם חי, לחות קרקע, אגן ניקוז, "
        "סף שיטפון, מסלע וגישה בטוחה:\n"
        "<i>ניתן גם לכתוב שם נחל או /status &lt;שם&gt;.</i>"
    )


def format_region_menu_text(
    region_name: str,
    region_streams: list[StreamConfig],
    states: dict[str, StreamStateRecord],
    snapshots: dict[str, StreamSnapshot],
) -> str:
    """Format a compact status overview for all streams inside one region."""
    lines: list[str] = [
        f"🗺️ <b>{html.escape(region_name)} — {len(region_streams)} נחלים במעקב</b>",
        "",
    ]
    for s in region_streams:
        rec = states.get(s.id, StreamStateRecord(stream_id=s.id))
        snap = snapshots.get(s.id)
        badge = _status_badge(rec, snap)
        st_id = (
            f" (#{html.escape(s.hydrometric_station.station_id)})"
            if s.hydrometric_station and s.hydrometric_station.station_id
            else ""
        )
        if snap is not None:
            moist_str = (
                f" | לחות {snap.soil_moisture_0_to_7cm * 100:.0f}%"
                if snap.soil_moisture_0_to_7cm is not None
                else ""
            )
            lines.append(
                f"• <b>{html.escape(s.name_he)}</b>{st_id}: {badge} "
                f"({snap.peak_mm_30m:.1f} מ\"מ/30ד'{moist_str})"
            )
        else:
            lines.append(f"• <b>{html.escape(s.name_he)}</b>{st_id}: {badge}")
    lines.append("\nבחר נחל מהכפתורים למטה לפירוט מלא (אגן ניקוז, מסלע, לחות קרקע ותחנות):")
    return "\n".join(lines)


def format_stream_status_card(
    stream: StreamConfig,
    state_record: StreamStateRecord,
    snapshot: Optional[StreamSnapshot],
    *,
    tz_name: str = "Asia/Jerusalem",
) -> str:
    """Format a detailed Hebrew status card for a single monitored place."""
    local_tz = ZoneInfo(tz_name)
    badge = _status_badge(state_record, snapshot)
    title_region = f" ({html.escape(stream.region_he)})" if stream.region_he else ""

    lines: list[str] = [
        f"📍 <b>{html.escape(stream.name_he)}{title_region}</b>",
        f"📌 <b>סטטוס:</b> {badge}",
    ]

    if stream.basin_he:
        area_part = (
            f" ({stream.basin_area_km2:.0f} קמ\"ר)"
            if stream.basin_area_km2 is not None
            else ""
        )
        lines.append(f"🗺️ <b>אגן ניקוז:</b> {html.escape(stream.basin_he)}{area_part}")

    lines.append(f"🔭 <b>נקודת תצפית:</b> {html.escape(stream.observation_point_name)}")

    if stream.access_he:
        lines.append(f"🚗 <b>גישה:</b> {html.escape(stream.access_he)}")
    if stream.observation_point_coords is not None:
        coords = stream.observation_point_coords
        waze_url = html.escape(build_waze_url(coords.lat, coords.lon), quote=True)
        gmaps_url = html.escape(build_google_maps_url(coords.lat, coords.lon), quote=True)
        lines.append(
            f'🧭 <b>ניווט לנקודת התצפית:</b> '
            f'<a href="{waze_url}">Waze</a> | <a href="{gmaps_url}">Google Maps</a>'
        )
    if stream.geology_he:
        lines.append(f"🪨 <b>אופי האדמה והמסלע:</b> {html.escape(stream.geology_he)}")

    lines.append(_format_flow_line(stream, state_record, snapshot, compact=False))

    if snapshot is None:
        lines.append("")
        lines.append("⏳ עדיין לא נשמרה מדידה עדכנית עבור מקום זה. נסה שוב בעוד מספר דקות.")
    else:
        pct_30 = (
            (snapshot.peak_mm_30m / snapshot.active_min_mm_30m) * 100.0
            if snapshot.active_min_mm_30m > 0
            else 0.0
        )
        pct_60 = (
            (snapshot.peak_mm_60m / snapshot.active_min_mm_60m) * 100.0
            if snapshot.active_min_mm_60m > 0
            else 0.0
        )
        lines.append("")
        lines.append(
            f"🌧️ <b>גשם שיא נוכחי מול סף ({snapshot.soil_state.value}):</b>\n"
            f"• 30 דק': <b>{snapshot.peak_mm_30m:.1f} מ\"מ</b> / סף {snapshot.active_min_mm_30m:.1f} מ\"מ ({pct_30:.0f}%)\n"
            f"• 60 דק': <b>{snapshot.peak_mm_60m:.1f} מ\"מ</b> / סף {snapshot.active_min_mm_60m:.1f} מ\"מ ({pct_60:.0f}%)"
        )

        if snapshot.stations_summary:
            lines.append("📡 <b>תחנות השמ\"ט באגן:</b>")
            for st in snapshot.stations_summary:
                st_name = html.escape(str(st.get("name_he") or st.get("station_id")))
                m30 = float(st.get("mm_30m") or 0.0)
                m60 = float(st.get("mm_60m") or 0.0)
                a48 = float(st.get("antecedent_48h_mm") or 0.0)
                lines.append(
                    f"  • {st_name}: {m30:.1f} מ\"מ/30ד' | {m60:.1f} מ\"מ/60ד' (48ש': {a48:.1f})"
                )

        soil_parts: list[str] = []
        if snapshot.soil_moisture_0_to_7cm is not None:
            soil_parts.append(f"לחות {snapshot.soil_moisture_0_to_7cm * 100:.0f}%")
        soil_parts.append(f"48 שע': {snapshot.antecedent_48h_mm:.1f} מ\"מ")
        lines.append(f"🌱 <b>רמת לחות ומצב קרקע:</b> {snapshot.soil_state.value} ({', '.join(soil_parts)})")

        if snapshot.rss_active:
            rss_title = html.escape((snapshot.rss_title or "אזהרה פעילה")[:100])
            lines.append(f"🏛️ <b>אזהרת השמ\"ט:</b> פעילה — {rss_title}")
        else:
            lines.append("🏛️ <b>אזהרת השמ\"ט:</b> אין אזהרה פעילה לאזור")

        if snapshot.eta_earliest and snapshot.eta_latest:
            eta_s = snapshot.eta_earliest.astimezone(local_tz).strftime("%H:%M")
            eta_e = snapshot.eta_latest.astimezone(local_tz).strftime("%H:%M")
            lines.append(f"⏱️ <b>חלון הגעה משוער:</b> <b>{eta_s} – {eta_e}</b>")

        updated_local = snapshot.evaluated_at.astimezone(local_tz).strftime("%d/%m %H:%M")
        lines.append(f"🕒 <i>עודכן לאחרונה (שעון ישראל): {updated_local}</i>")

    lines.append("")
    lines.append(STREAM_CARD_LEGEND_HE)
    lines.append("")
    lines.append(SAFETY_DISCLAIMER_HE)
    return "\n".join(lines)


def _stream_priority(
    stream: StreamConfig,
    rec: StreamStateRecord,
    snap: Optional[StreamSnapshot],
) -> tuple[int, float]:
    """Return (tier, intensity_ratio) so active/alerted/warming streams sort first."""
    if rec.state == StreamState.CONFIRMED_FLOOD:
        return (4, 99.0)
    if snap is not None and snap.flow_m3s is not None:
        thresh = (
            stream.hydrometric_station.flow_threshold_m3s
            if stream.hydrometric_station is not None
            else 0.5
        )
        if snap.flow_m3s >= thresh:
            return (4, snap.flow_m3s)
    if rec.state == StreamState.WATCH_ALERT_SENT or (snap is not None and snap.should_alert):
        return (3, snap.peak_mm_30m if snap else 1.0)
    if snap is not None:
        r30 = snap.peak_mm_30m / snap.active_min_mm_30m if snap.active_min_mm_30m > 0 else 0.0
        r60 = snap.peak_mm_60m / snap.active_min_mm_60m if snap.active_min_mm_60m > 0 else 0.0
        ratio = max(r30, r60)
        if ratio >= 0.5:
            return (2, ratio)
        return (1 if snap.rss_active else 0, ratio)
    return (0, 0.0)


def _format_regional_rollup_lines(
    streams: list[StreamConfig],
    states: dict[str, StreamStateRecord],
    snapshots: dict[str, StreamSnapshot],
    *,
    local_tz: ZoneInfo,
    max_active_details: int = 6,
) -> list[str]:
    """Build compact active-streams spotlight + per-region summary (always < 4,096 chars)."""
    lines: list[str] = []

    # 1. Spotlight any stream that is CONFIRMED_FLOOD, WATCH_ALERT, active flow, or warming (>=50%)
    ranked: list[tuple[tuple[int, float], StreamConfig, StreamStateRecord, Optional[StreamSnapshot]]] = []
    for s in streams:
        rec = states.get(s.id, StreamStateRecord(stream_id=s.id))
        snap = snapshots.get(s.id)
        prio = _stream_priority(s, rec, snap)
        if prio[0] >= 2:
            ranked.append((prio, s, rec, snap))
    ranked.sort(key=lambda item: item[0], reverse=True)

    if ranked:
        lines.append(f"🔥 <b>מוקדים פעילים / מתחממים ({len(ranked)}):</b>")
        for _, s, rec, snap in ranked[:max_active_details]:
            badge = _status_badge(rec, snap)
            region = f" ({html.escape(s.region_he)})" if s.region_he else ""
            lines.append(f"<b>{html.escape(s.name_he)}</b>{region} — {badge}")
            if snap is not None:
                moist = (
                    f" ({snap.soil_moisture_0_to_7cm * 100:.0f}%)"
                    if snap.soil_moisture_0_to_7cm is not None
                    else ""
                )
                rss_str = " | 🏛️ שמ\"ט" if snap.rss_active else ""
                lines.append(
                    f"  🌧️ 30ד': <b>{snap.peak_mm_30m:.1f}</b>/{snap.active_min_mm_30m:.1f} | "
                    f"60ד': <b>{snap.peak_mm_60m:.1f}</b>/{snap.active_min_mm_60m:.1f} מ\"מ | "
                    f"🌱 {snap.soil_state.value}{moist}{rss_str}"
                )
                if snap.eta_earliest and snap.eta_latest:
                    e1 = snap.eta_earliest.astimezone(local_tz).strftime("%H:%M")
                    e2 = snap.eta_latest.astimezone(local_tz).strftime("%H:%M")
                    lines.append(f"  ⏱️ ETA: <b>{e1} – {e2}</b>")
            lines.append(_format_flow_line(s, rec, snap, compact=True))
        if len(ranked) > max_active_details:
            lines.append(
                f"<i>ועוד {len(ranked) - max_active_details} מוקדים פעילים — לבדיקה מלאה לחצו על הבוט למטה.</i>"
            )
    else:
        lines.append(f"✅ <b>כל {len(streams)} הנחלים במעקב שקטים כרגע מתחת לסף שיטפון.</b>")

    # 2. Compact 1-line rollup per region across all regions of Israel
    lines.append("")
    lines.append("🗺️ <b>סיכום ארצי לפי אזורים (גשם שיא | לחות קרקע | אזהרות):</b>")
    for region_name, region_streams in group_streams_by_region(streams):
        max_30 = 0.0
        max_60 = 0.0
        wet_cnt = 0
        rss_cnt = 0
        active_cnt = 0
        moist_vals: list[float] = []
        top_stream_name = ""

        for s in region_streams:
            rec = states.get(s.id, StreamStateRecord(stream_id=s.id))
            snap = snapshots.get(s.id)
            if _stream_priority(s, rec, snap)[0] >= 2:
                active_cnt += 1
            if snap is not None:
                if snap.peak_mm_30m >= max_30:
                    if snap.peak_mm_30m > max_30:
                        top_stream_name = s.name_he
                    max_30 = snap.peak_mm_30m
                if snap.peak_mm_60m > max_60:
                    max_60 = snap.peak_mm_60m
                if snap.soil_state.value == "רוויה":
                    wet_cnt += 1
                if snap.rss_active:
                    rss_cnt += 1
                if snap.soil_moisture_0_to_7cm is not None:
                    moist_vals.append(snap.soil_moisture_0_to_7cm * 100.0)

        icon = "🔴" if active_cnt > 0 else ("🟠" if rss_cnt > 0 else "🟢")
        moist_avg = (
            f"לחות {sum(moist_vals) / len(moist_vals):.0f}%"
            if moist_vals
            else f"רוויה {wet_cnt}/{len(region_streams)}"
        )
        rss_tag = " | 🏛️ אזהרת שמ\"ט" if rss_cnt > 0 else ""
        peak_note = f" ({html.escape(top_stream_name)})" if max_30 > 0 and top_stream_name else ""
        lines.append(
            f"{icon} <b>{html.escape(region_name)}</b> ({len(region_streams)}): "
            f"שיא {max_30:.1f} מ\"מ/30ד'{peak_note} | 🌱 {moist_avg} ({wet_cnt}/{len(region_streams)} רוויים){rss_tag}"
        )

    return lines


def format_all_places_summary(
    streams: list[StreamConfig],
    states: dict[str, StreamStateRecord],
    snapshots: dict[str, StreamSnapshot],
    *,
    tz_name: str = "Asia/Jerusalem",
) -> str:
    """Format a compact nationwide overview card for all monitored streams."""
    local_tz = ZoneInfo(tz_name)
    lines: list[str] = [
        f"📊 <b>תמונת מצב ארצית — {len(streams)} נחלים ותחנות מדידה</b>",
        "",
    ]
    latest_ts: Optional[datetime] = None
    for snap in snapshots.values():
        if latest_ts is None or snap.evaluated_at > latest_ts:
            latest_ts = snap.evaluated_at

    if len(streams) > 12:
        lines.extend(
            _format_regional_rollup_lines(
                streams,
                states,
                snapshots,
                local_tz=local_tz,
                max_active_details=6,
            )
        )
    else:
        for stream in streams:
            rec = states.get(stream.id, StreamStateRecord(stream_id=stream.id))
            snap = snapshots.get(stream.id)
            badge = _status_badge(rec, snap)
            region_tag = f" [{html.escape(stream.region_he)}]" if stream.region_he else ""
            if snap is not None:
                rss_flag = " 🏛️" if snap.rss_active else ""
                lines.append(
                    f"• <b>{html.escape(stream.name_he)}</b>{region_tag}: {badge}{rss_flag}\n"
                    f"   שיא: {snap.peak_mm_30m:.1f}/{snap.active_min_mm_30m:.0f} מ\"מ (30ד') | "
                    f"{snap.peak_mm_60m:.1f}/{snap.active_min_mm_60m:.0f} מ\"מ (60ד') | קרקע: {snap.soil_state.value}"
                )
            else:
                lines.append(f"• <b>{html.escape(stream.name_he)}</b>{region_tag}: {badge}")

    if latest_ts is not None:
        lines.append("")
        lines.append(
            f"🕒 <i>עודכן לאחרונה (שעון ישראל): {latest_ts.astimezone(local_tz).strftime('%d/%m %H:%M')}</i>"
        )
    lines.append("")
    lines.append(SUMMARY_LEGEND_HE)
    lines.append("\nבחר אזור מהתפריט או כתוב שם נחל לפירוט אגן ניקוז, מסלע, לחות קרקע ותחנות.")
    return _truncate_telegram_text("\n".join(lines))


def format_channel_dashboard(
    streams: list[StreamConfig],
    states: dict[str, StreamStateRecord],
    snapshots: dict[str, StreamSnapshot],
    *,
    updated_at: datetime,
    tz_name: str = "Asia/Jerusalem",
) -> str:
    """Format the live auto-updating pinned channel status board (edited silently every 10m)."""
    local_tz = ZoneInfo(tz_name)
    stamp = _ensure_utc(updated_at).astimezone(local_tz).strftime("%d/%m/%Y %H:%M")

    if len(streams) > 8:
        lines: list[str] = [
            f"📡 <b>לוח מצב ארצי חי — {len(streams)} נחלים ותחנות מדידה בישראל</b>",
            f"🕒 <b>עודכן (שעון ישראל):</b> {stamp}",
            "<i>מתעדכן אוטומטית כל 10 דקות (גשם השמ\"ט, לחות קרקע, אגני ניקוז ואזהרות).</i>",
            "",
        ]
        lines.extend(
            _format_regional_rollup_lines(
                streams,
                states,
                snapshots,
                local_tz=local_tz,
                max_active_details=6,
            )
        )
        lines.append("")
        lines.append(SUMMARY_LEGEND_HE)
        lines.append("")
        lines.append(
            "💬 <i>לפירוט אגן ניקוז, אופי האדמה, לחות קרקע ותחנת מדידה של כל נחל — לחצו על הבוט למטה.</i>"
        )
        lines.append(SAFETY_DISCLAIMER_HE)
        return _truncate_telegram_text("\n".join(lines))

    lines = [
        f"📡 <b>לוח מצב חי — מוקדי שיטפונות ({len(streams)} נחלים)</b>",
        f"🕒 <b>עודכן (שעון ישראל):</b> {stamp}",
        "<i>הודעה זו מתעדכנת אוטומטית כל 10 דקות ללא התראות ספאם.</i>",
        "",
    ]
    for stream in streams:
        rec = states.get(stream.id, StreamStateRecord(stream_id=stream.id))
        snap = snapshots.get(stream.id)
        badge = _status_badge(rec, snap)
        region = f" ({html.escape(stream.region_he)})" if stream.region_he else ""
        lines.append(f"<b>{html.escape(stream.name_he)}</b>{region} — {badge}")
        if snap is not None:
            rss_str = " | 🏛️ אזהרת השמ\"ט" if snap.rss_active else ""
            moist = (
                f", לחות {snap.soil_moisture_0_to_7cm * 100:.0f}%"
                if snap.soil_moisture_0_to_7cm is not None
                else ""
            )
            lines.append(
                f"  🌧️ 30ד': <b>{snap.peak_mm_30m:.1f}</b>/{snap.active_min_mm_30m:.1f} מ\"מ | "
                f"60ד': <b>{snap.peak_mm_60m:.1f}</b>/{snap.active_min_mm_60m:.1f} מ\"מ | "
                f"🌱 {snap.soil_state.value}{moist} (48ש': {snap.antecedent_48h_mm:.0f} מ\"מ){rss_str}"
            )
            if snap.eta_earliest and snap.eta_latest:
                e1 = snap.eta_earliest.astimezone(local_tz).strftime("%H:%M")
                e2 = snap.eta_latest.astimezone(local_tz).strftime("%H:%M")
                lines.append(f"  ⏱️ חלון הגעה משוער: <b>{e1} – {e2}</b>")
        else:
            lines.append("  ⏳ ממתין למדידה ראשונה...")
        lines.append(_format_flow_line(stream, rec, snap, compact=True))

    lines.append("")
    lines.append(SUMMARY_LEGEND_HE)
    lines.append("")
    lines.append(SAFETY_DISCLAIMER_HE)
    return _truncate_telegram_text("\n".join(lines))


def _truncate_telegram_text(text: str, limit: int = TELEGRAM_TEXT_LIMIT) -> str:
    if len(text) <= limit:
        return text
    allowed = limit - len(SAFETY_DISCLAIMER_HE) - 20
    body = text[:allowed].rsplit("\n", 1)[0]
    return f"{body}\n...\n\n{SAFETY_DISCLAIMER_HE}"


def match_stream_from_query(
    query_text: str,
    streams: list[StreamConfig],
) -> Optional[StreamConfig]:
    """Match a user's command argument or free Hebrew/English text to a configured stream."""
    cleaned = query_text.strip().lower()
    if not cleaned:
        return None

    # Strip common command prefix (e.g. "/status@mybot nahal_og" -> "nahal_og")
    if cleaned.startswith("/"):
        parts = cleaned.split(maxsplit=1)
        cleaned = parts[1].strip() if len(parts) > 1 else ""
        if not cleaned:
            return None

    # 1. Exact stream ID, station ID, or full Hebrew name match
    for stream in streams:
        st_id = (
            stream.hydrometric_station.station_id.lower()
            if stream.hydrometric_station and stream.hydrometric_station.station_id
            else ""
        )
        if cleaned == stream.id.lower() or cleaned == stream.name_he.lower() or (st_id and cleaned == st_id):
            return stream

    # 2a. Full stream name contained inside a longer sentence (e.g. "מה המצב בנחל דן?")
    for stream in streams:
        if stream.name_he.lower() in cleaned:
            return stream

    # 2b. Substring match on stream ID, name_he, or observation_point_name
    for stream in streams:
        haystacks = (
            stream.id.lower(),
            stream.name_he.lower(),
            stream.observation_point_name.lower(),
        )
        if any(cleaned in h for h in haystacks if h):
            return stream

    # 3. Check if any distinctive token of a stream's name appears inside the user's sentence
    # e.g., "מה המצב בעין עבדת?" or "יש שיטפון בנחל ערוגות?"
    generic_words = {
        "נחל",
        "נהר",
        "גשר",
        "כביש",
        "תצפית",
        "חניון",
        "מפל",
        "סכר",
        "אזור",
        "מדבר",
        "עליון",
        "תחתון",
    }
    for stream in streams:
        tokens = [
            tok.strip("()[].,?!\"'״׳-")
            for tok in stream.name_he.split()
        ]
        distinctive = [t.lower() for t in tokens if len(t) >= 3 and t not in generic_words]
        if any(tok in cleaned for tok in distinctive):
            return stream

    return None


def parse_status_callback(raw_data: str) -> Optional[str]:
    """Parse 'status:<target>' callback payload -> target ('menu', 'all', or stream_id)."""
    if not raw_data or ":" not in raw_data:
        return None
    prefix, target = raw_data.split(":", 1)
    if prefix.strip() != "status":
        return None
    target = target.strip()
    return target or None


class PlaceQueryHandler:
    """Answers public Telegram queries (/status, /places, Hebrew text, inline buttons)."""

    def __init__(
        self,
        *,
        registry: StreamsRegistry,
        notifier: TelegramNotifier,
        state_manager: StateManager,
        tz_name: str = "Asia/Jerusalem",
        refresh_stream_fn: Optional[RefreshStreamFn] = None,
        stale_after_minutes: int = 12,
    ) -> None:
        self.registry = registry
        self.notifier = notifier
        self.state_manager = state_manager
        self.tz_name = tz_name
        self.refresh_stream_fn = refresh_stream_fn
        self.stale_after_minutes = stale_after_minutes
        self._streams_by_id: dict[str, StreamConfig] = {
            s.id: s for s in registry.streams
        }

    def is_public_query_update(self, update: dict[str, Any]) -> bool:
        """Return True if this Telegram update is a public status command/button query."""
        callback = update.get("callback_query")
        if isinstance(callback, dict):
            return parse_status_callback(str(callback.get("data") or "")) is not None

        message = update.get("message")
        if isinstance(message, dict) and message.get("text"):
            return self._classify_message(str(message["text"])) is not None
        return False

    def process_update(
        self,
        update: dict[str, Any],
        *,
        dry_run: bool = False,
        now: Optional[datetime] = None,
    ) -> Optional[QueryActionResult]:
        """Handle a single public status callback_query or text message update."""
        ref_now = _ensure_utc(now or datetime.now(timezone.utc))
        update_id = update.get("update_id") if isinstance(update.get("update_id"), int) else None

        # 1. Inline keyboard tap: status:<target>
        callback = update.get("callback_query")
        if isinstance(callback, dict):
            target = parse_status_callback(str(callback.get("data") or ""))
            if target is None:
                return None

            callback_id = str(callback.get("id") or "")
            chat_id = _extract_callback_chat_id(callback)
            if chat_id is None:
                return None

            if not dry_run and callback_id:
                self.notifier.answer_callback_query(callback_id)

            return self._reply_for_target(
                chat_id=chat_id,
                target=target,
                update_id=update_id,
                dry_run=dry_run,
                now=ref_now,
            )

        # 2. Text command or natural Hebrew query message
        message = update.get("message")
        if not isinstance(message, dict) or not message.get("text"):
            return None

        chat = message.get("chat")
        chat_id_raw = chat.get("id") if isinstance(chat, dict) else None
        if chat_id_raw is None:
            return None
        chat_id = str(chat_id_raw)

        classified = self._classify_message(str(message["text"]))
        if classified is None:
            return None

        return self._reply_for_target(
            chat_id=chat_id,
            target=classified,
            update_id=update_id,
            dry_run=dry_run,
            now=ref_now,
        )

    def _classify_message(self, raw_text: str) -> Optional[str]:
        """Classify incoming text into 'menu', 'all', '<stream_id>', or None."""
        text = raw_text.strip()
        if not text:
            return None

        # Command format: /status, /status@BotName, /status nahal_og, /places, /start, /help
        if text.startswith("/"):
            first, *rest = text.split(maxsplit=1)
            cmd = first.split("@", 1)[0].lower()
            if cmd not in STATUS_MENU_COMMANDS:
                return None
            arg = rest[0].strip() if rest else ""
            if arg:
                if arg.lower() in ("all", "הכל", "כולם"):
                    return "all"
                matched = match_stream_from_query(arg, self.registry.streams)
                if matched is not None:
                    return matched.id
            return "menu"

        # Free-text Hebrew / English place mention (e.g. "מה המצב בנחל דרגה?")
        matched = match_stream_from_query(text, self.registry.streams)
        if matched is not None:
            return matched.id

        lower = text.lower()
        if any(kw in lower for kw in STATUS_MENU_KEYWORDS_HE):
            return "menu"

        return None

    def _reply_for_target(
        self,
        *,
        chat_id: str,
        target: str,
        update_id: Optional[int],
        dry_run: bool,
        now: datetime,
    ) -> QueryActionResult:
        if target == "menu":
            text = format_places_menu_text(self.registry.streams)
            keyboard = build_places_menu_keyboard(self.registry.streams)
            delivery = self.notifier.send_chat_message(
                chat_id,
                text,
                reply_markup=keyboard,
                dry_run=dry_run,
            )
            return QueryActionResult(
                update_id=update_id,
                chat_id=chat_id,
                query_type="menu",
                stream_id=None,
                handled=True,
                delivery=delivery,
            )

        if target == "all":
            states = {
                s.id: self.state_manager.get_stream_state(s.id)
                for s in self.registry.streams
            }
            snapshots = self._get_fresh_snapshots_all(now=now)
            text = format_all_places_summary(
                self.registry.streams,
                states,
                snapshots,
                tz_name=self.tz_name,
            )
            keyboard = build_places_menu_keyboard(self.registry.streams)
            delivery = self.notifier.send_chat_message(
                chat_id,
                text,
                reply_markup=keyboard,
                dry_run=dry_run,
            )
            return QueryActionResult(
                update_id=update_id,
                chat_id=chat_id,
                query_type="all",
                stream_id=None,
                handled=True,
                delivery=delivery,
            )

        if target.startswith("region:"):
            regions = group_streams_by_region(self.registry.streams)
            raw_idx = target.split(":", 1)[1].strip()
            try:
                r_idx = int(raw_idx)
            except ValueError:
                r_idx = -1
            if 0 <= r_idx < len(regions):
                region_name, region_streams = regions[r_idx]
                states = {
                    s.id: self.state_manager.get_stream_state(s.id)
                    for s in region_streams
                }
                snapshots = self.state_manager.get_all_snapshots()
                text = format_region_menu_text(
                    region_name,
                    region_streams,
                    states,
                    snapshots,
                )
                keyboard = build_region_streams_keyboard(region_streams)
                delivery = self.notifier.send_chat_message(
                    chat_id,
                    text,
                    reply_markup=keyboard,
                    dry_run=dry_run,
                )
                return QueryActionResult(
                    update_id=update_id,
                    chat_id=chat_id,
                    query_type="region",
                    stream_id=None,
                    handled=True,
                    delivery=delivery,
                )

        stream = self._streams_by_id.get(target)
        if stream is None:
            text = format_places_menu_text(self.registry.streams)
            keyboard = build_places_menu_keyboard(self.registry.streams)
            delivery = self.notifier.send_chat_message(
                chat_id,
                text,
                reply_markup=keyboard,
                dry_run=dry_run,
            )
            return QueryActionResult(
                update_id=update_id,
                chat_id=chat_id,
                query_type="menu",
                stream_id=None,
                handled=True,
                delivery=delivery,
            )

        state_record = self.state_manager.get_stream_state(stream.id)
        snapshot = self._get_fresh_snapshot(stream.id, now=now)
        text = format_stream_status_card(
            stream,
            state_record,
            snapshot,
            tz_name=self.tz_name,
        )
        keyboard = build_stream_detail_keyboard(stream.id, stream=stream)
        delivery = self.notifier.send_chat_message(
            chat_id,
            text,
            reply_markup=keyboard,
            dry_run=dry_run,
        )
        return QueryActionResult(
            update_id=update_id,
            chat_id=chat_id,
            query_type="stream",
            stream_id=stream.id,
            handled=True,
            delivery=delivery,
        )

    def _get_fresh_snapshot(
        self,
        stream_id: str,
        *,
        now: datetime,
    ) -> Optional[StreamSnapshot]:
        snap = self.state_manager.get_snapshot(stream_id)
        if self._is_stale(snap, now) and self.refresh_stream_fn is not None:
            try:
                refreshed = self.refresh_stream_fn(stream_id)
                if refreshed is not None:
                    return refreshed
            except Exception as exc:
                logger.warning("On-demand refresh failed for %s: %s", stream_id, exc)
        return snap

    def _get_fresh_snapshots_all(
        self,
        *,
        now: datetime,
    ) -> dict[str, StreamSnapshot]:
        snapshots = self.state_manager.get_all_snapshots()
        if self.refresh_stream_fn is not None:
            for stream in self.registry.streams:
                if self._is_stale(snapshots.get(stream.id), now):
                    try:
                        refreshed = self.refresh_stream_fn(stream.id)
                        if refreshed is not None:
                            snapshots[stream.id] = refreshed
                    except Exception as exc:
                        logger.warning("On-demand refresh failed for %s: %s", stream.id, exc)
        return snapshots

    def _is_stale(self, snap: Optional[StreamSnapshot], now: datetime) -> bool:
        if snap is None:
            return True
        age = _ensure_utc(now) - _ensure_utc(snap.evaluated_at)
        return age > timedelta(minutes=self.stale_after_minutes)


def _extract_callback_chat_id(callback: dict[str, Any]) -> Optional[str]:
    msg = callback.get("message")
    if isinstance(msg, dict):
        chat = msg.get("chat")
        if isinstance(chat, dict) and chat.get("id") is not None:
            return str(chat["id"])
    sender = callback.get("from")
    if isinstance(sender, dict) and sender.get("id") is not None:
        return str(sender["id"])
    return None


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
