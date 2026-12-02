"""RainViewer radar tile fetcher and basemap compositor using Pillow.

RainViewer's free public API serves native radar tiles up to zoom 7. To preserve
crisp local geography (zoom 10-11), this client renders an OpenStreetMap basemap
at the configured stream zoom and cleanly projects/overzooms the RainViewer radar
layer onto the exact same Web Mercator viewport.
"""

from __future__ import annotations

import io
import logging
import math
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo

import httpx
from PIL import Image, ImageDraw

from src.clients.http_utils import build_http_client, request_with_retry

logger = logging.getLogger(__name__)

RAINVIEWER_MAPS_URL = "https://api.rainviewer.com/public/weather-maps.json"
BASEMAP_TEMPLATES: tuple[str, ...] = (
    "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
    "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
)
TILE_SIZE = 256
OUTPUT_SIZE = 512
MAX_FREE_RADAR_ZOOM = 7
ISRAEL_TZ = ZoneInfo("Asia/Jerusalem")


def lat_lon_to_tile_float(lat: float, lon: float, zoom: int) -> tuple[float, float]:
    """Convert WGS84 lat/lon to fractional Slippy Map Web Mercator tile coordinates."""
    lat_rad = math.radians(max(-85.0511, min(85.0511, lat)))
    n = 2.0**zoom
    tx = (lon + 180.0) / 360.0 * n
    ty = (1.0 - math.log(math.tan(lat_rad) + 1.0 / math.cos(lat_rad)) / math.pi) / 2.0 * n
    return tx, ty


class RainViewerClient:
    """Fetches latest RainViewer radar tiles, composites over a basemap, and draws markers."""

    def __init__(
        self,
        *,
        maps_url: str = RAINVIEWER_MAPS_URL,
        basemap_templates: tuple[str, ...] = BASEMAP_TEMPLATES,
        color_scheme: int = 2,
        radar_opacity: float = 0.72,
        max_radar_zoom: int = MAX_FREE_RADAR_ZOOM,
        timeout: float = 15.0,
        max_retries: int = 2,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.maps_url = maps_url
        self.basemap_templates = basemap_templates
        self.color_scheme = color_scheme
        self.radar_opacity = radar_opacity
        self.max_radar_zoom = max_radar_zoom
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "RainViewerClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_radar_image(
        self,
        *,
        center_lat: float,
        center_lon: float,
        zoom: int = 11,
        marker_lat: Optional[float] = None,
        marker_lon: Optional[float] = None,
    ) -> Optional[bytes]:
        """Return a 512x512 composited PNG radar map centered on the watershed, or None on error."""
        try:
            host, frame_path, frame_ts = self._get_latest_radar_frame()
        except Exception as exc:
            logger.warning("RainViewer metadata fetch failed: %s", exc)
            return None

        center_tx_f, center_ty_f = lat_lon_to_tile_float(center_lat, center_lon, zoom)
        center_tx = int(math.floor(center_tx_f))
        center_ty = int(math.floor(center_ty_f))

        # Assemble 3x3 basemap grid at target zoom so watershed sits dead center
        grid_size = 3 * TILE_SIZE
        basemap_canvas = Image.new("RGBA", (grid_size, grid_size), (235, 240, 245, 255))

        basemap_tiles_loaded = 0
        max_tile_index = (1 << zoom) - 1

        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                tx = (center_tx + dx) % (1 << zoom)
                ty = center_ty + dy
                if ty < 0 or ty > max_tile_index:
                    continue

                paste_x = (dx + 1) * TILE_SIZE
                paste_y = (dy + 1) * TILE_SIZE

                base_tile = self._fetch_basemap_tile(zoom, tx, ty)
                if base_tile is not None:
                    basemap_canvas.paste(base_tile, (paste_x, paste_y))
                    basemap_tiles_loaded += 1

        if basemap_tiles_loaded == 0:
            logger.warning("Failed to load any basemap tiles for RainViewer radar composite.")
            return None

        # Crop exact 512x512 viewport around watershed center
        origin_tx = center_tx - 1
        origin_ty = center_ty - 1
        center_px_x = (center_tx_f - origin_tx) * TILE_SIZE
        center_px_y = (center_ty_f - origin_ty) * TILE_SIZE

        half = OUTPUT_SIZE / 2.0
        left = max(0, min(grid_size - OUTPUT_SIZE, int(round(center_px_x - half))))
        top = max(0, min(grid_size - OUTPUT_SIZE, int(round(center_px_y - half))))
        cropped_base = basemap_canvas.crop((left, top, left + OUTPUT_SIZE, top + OUTPUT_SIZE))

        # Viewport bounding box in target-zoom fractional tile coordinates
        vp_x0 = origin_tx + left / TILE_SIZE
        vp_y0 = origin_ty + top / TILE_SIZE
        vp_x1 = origin_tx + (left + OUTPUT_SIZE) / TILE_SIZE
        vp_y1 = origin_ty + (top + OUTPUT_SIZE) / TILE_SIZE

        # Fetch RainViewer radar layer at native supported zoom and project onto viewport
        radar_layer = self._build_radar_overlay(
            host=host,
            frame_path=frame_path,
            target_zoom=zoom,
            vp_x0=vp_x0,
            vp_y0=vp_y0,
            vp_x1=vp_x1,
            vp_y1=vp_y1,
        )

        if radar_layer is not None:
            if self.radar_opacity < 1.0:
                r, g, b, a = radar_layer.split()
                a = a.point(lambda px: int(px * self.radar_opacity))
                radar_layer = Image.merge("RGBA", (r, g, b, a))
            composed = Image.alpha_composite(cropped_base, radar_layer)
        else:
            composed = cropped_base

        draw = ImageDraw.Draw(composed, "RGBA")

        # Draw watershed center ring
        ws_x = center_px_x - left
        ws_y = center_px_y - top
        _draw_watershed_marker(draw, ws_x, ws_y)

        # Draw observation point pin (e.g., Nabi Musa bridge) if inside viewport
        obs_lat = marker_lat if marker_lat is not None else center_lat
        obs_lon = marker_lon if marker_lon is not None else center_lon
        obs_tx_f, obs_ty_f = lat_lon_to_tile_float(obs_lat, obs_lon, zoom)
        obs_x = (obs_tx_f - origin_tx) * TILE_SIZE - left
        obs_y = (obs_ty_f - origin_ty) * TILE_SIZE - top
        if 8 <= obs_x <= OUTPUT_SIZE - 8 and 8 <= obs_y <= OUTPUT_SIZE - 28:
            _draw_observation_pin(draw, obs_x, obs_y)

        _draw_footer_bar(draw, OUTPUT_SIZE, frame_ts)

        buf = io.BytesIO()
        composed.convert("RGB").save(buf, format="PNG", optimize=True)
        return buf.getvalue()

    def _build_radar_overlay(
        self,
        *,
        host: str,
        frame_path: str,
        target_zoom: int,
        vp_x0: float,
        vp_y0: float,
        vp_x1: float,
        vp_y1: float,
    ) -> Optional[Image.Image]:
        radar_zoom = min(target_zoom, self.max_radar_zoom)
        scale = 2.0 ** (target_zoom - radar_zoom)

        r_x0 = vp_x0 / scale
        r_y0 = vp_y0 / scale
        r_x1 = vp_x1 / scale
        r_y1 = vp_y1 / scale

        min_tx = int(math.floor(r_x0))
        max_tx = int(math.floor(r_x1))
        min_ty = int(math.floor(r_y0))
        max_ty = int(math.floor(r_y1))

        cols = max(1, max_tx - min_tx + 1)
        rows = max(1, max_ty - min_ty + 1)
        grid = Image.new("RGBA", (cols * TILE_SIZE, rows * TILE_SIZE), (0, 0, 0, 0))

        max_idx = (1 << radar_zoom) - 1
        any_loaded = False
        for ty in range(min_ty, max_ty + 1):
            if ty < 0 or ty > max_idx:
                continue
            for tx in range(min_tx, max_tx + 1):
                wrapped_tx = tx % (1 << radar_zoom)
                tile = self._fetch_radar_tile(host, frame_path, radar_zoom, wrapped_tx, ty)
                if tile is not None:
                    grid.paste(tile, ((tx - min_tx) * TILE_SIZE, (ty - min_ty) * TILE_SIZE))
                    any_loaded = True

        if not any_loaded:
            return None

        crop_box = (
            (r_x0 - min_tx) * TILE_SIZE,
            (r_y0 - min_ty) * TILE_SIZE,
            (r_x1 - min_tx) * TILE_SIZE,
            (r_y1 - min_ty) * TILE_SIZE,
        )
        return grid.crop(crop_box).resize(
            (OUTPUT_SIZE, OUTPUT_SIZE),
            resample=Image.Resampling.BILINEAR,
        )

    def _get_latest_radar_frame(self) -> tuple[str, str, int]:
        response = request_with_retry(
            self._client,
            "GET",
            self.maps_url,
            max_retries=self.max_retries,
        )
        response.raise_for_status()
        data = response.json()
        host = str(data.get("host", "https://tilecache.rainviewer.com")).rstrip("/")
        past_frames = data.get("radar", {}).get("past", [])
        if not past_frames:
            raise ValueError("RainViewer response contains no radar.past frames")
        latest = past_frames[-1]
        return host, str(latest["path"]), int(latest["time"])

    def _fetch_basemap_tile(self, zoom: int, x: int, y: int) -> Optional[Image.Image]:
        for template in self.basemap_templates:
            url = template.format(z=zoom, x=x, y=y)
            try:
                response = request_with_retry(
                    self._client,
                    "GET",
                    url,
                    max_retries=1,
                )
                if response.status_code == 200 and response.content:
                    return Image.open(io.BytesIO(response.content)).convert("RGBA")
            except Exception as exc:
                logger.debug("Basemap tile %s failed: %s", url, exc)
        return None

    def _fetch_radar_tile(
        self,
        host: str,
        frame_path: str,
        zoom: int,
        x: int,
        y: int,
    ) -> Optional[Image.Image]:
        url = f"{host}{frame_path}/{TILE_SIZE}/{zoom}/{x}/{y}/{self.color_scheme}/1_1.png"
        try:
            response = request_with_retry(
                self._client,
                "GET",
                url,
                max_retries=1,
            )
            if response.status_code == 200 and response.content:
                return Image.open(io.BytesIO(response.content)).convert("RGBA")
        except Exception as exc:
            logger.debug("Radar tile %s failed: %s", url, exc)
        return None


def _draw_watershed_marker(draw: ImageDraw.ImageDraw, x: float, y: float) -> None:
    """Draw a subtle blue target ring representing the upper watershed center."""
    r = 10
    draw.ellipse((x - r, y - r, x + r, y + r), outline=(255, 255, 255, 230), width=4)
    draw.ellipse((x - r, y - r, x + r, y + r), outline=(30, 110, 220, 230), width=2)
    draw.ellipse((x - 3, y - 3, x + 3, y + 3), fill=(30, 110, 220, 240))


def _draw_observation_pin(draw: ImageDraw.ImageDraw, x: float, y: float) -> None:
    """Draw a high-contrast red/white pin at the bridge / observation point."""
    r = 7
    draw.ellipse(
        (x - r - 2, y - r - 2, x + r + 2, y + r + 2),
        fill=(255, 255, 255, 245),
    )
    draw.ellipse(
        (x - r, y - r, x + r, y + r),
        fill=(220, 38, 38, 255),
        outline=(127, 29, 29, 255),
        width=1,
    )
    draw.ellipse((x - 2, y - 2, x + 2, y + 2), fill=(255, 255, 255, 255))


def _draw_footer_bar(draw: ImageDraw.ImageDraw, width: int, frame_ts: int) -> None:
    """Draw a compact bottom banner with radar timestamp (Asia/Jerusalem) and attribution."""
    bar_height = 22
    top = width - bar_height
    draw.rectangle((0, top, width, width), fill=(15, 23, 42, 195))
    local_dt = datetime.fromtimestamp(frame_ts, tz=timezone.utc).astimezone(ISRAEL_TZ)
    label = f"Radar {local_dt.strftime('%Y-%m-%d %H:%M %Z')} | RainViewer / OpenStreetMap"
    draw.text((8, top + 5), label, fill=(241, 245, 249, 255))
