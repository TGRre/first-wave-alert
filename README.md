# First Wave Alert (התראת גל ראשון)

Automated, config-driven **Flash Flood Early Warning System** for Israeli desert streams. Aggregates real-time rainfall intensity, soil moisture, official IMS warnings, and live weather radar imagery to broadcast Hebrew alerts to a Telegram channel before the first flash flood wave reaches observation points.

**MVP Target:** Nahal Og (**נחל אוג**) — Nabi Musa Bridge (**גשר נחל אוג ליד נבי מוסא**).

---

## Architecture

```text
shitfonot/
├── config/
│   └── streams.yaml            # Config-driven watershed registry (Nahal Og + Nahal Darga template)
├── src/
│   ├── config.py               # Pydantic v2 schemas & YAML/env loaders
│   ├── models.py               # Shared hydrological & alert domain models
│   ├── clients/
│   │   ├── http_utils.py       # Shared httpx retry & timeout helper
│   │   ├── ims_client.py       # IMS Envista 10-min station API + --mock scenarios
│   │   ├── open_meteo_client.py# Open-Meteo hourly soil moisture (0-7cm & 7-28cm)
│   │   ├── ims_rss_client.py   # Official IMS RSS warnings (Hebrew + English)
│   │   └── rainviewer_client.py# RainViewer radar tiles + CARTO/OSM basemap compositor (Pillow)
│   ├── analyzer.py             # Sliding-window rainfall intensity, soil state, ETA & severity engine
│   ├── state.py                # SQLite cooldown tracker with 2x intensity Escalation Override
│   ├── notifier.py             # Hebrew HTML Telegram broadcaster (sendPhoto + sendMessage fallback)
│   └── runner.py               # End-to-end per-stream orchestration pipeline
├── tests/                      # pytest unit & integration suite
├── main.py                     # CLI entry point (one-shot cron or APScheduler daemon)
├── Dockerfile
├── requirements.txt
└── .env.example
```

## Quick Start

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
2. **Configure environment variables:**
   ```bash
   cp .env.example .env
   # Populate BOT_TOKEN, TELEGRAM_CHANNEL_ID, and IMS_API_TOKEN (once approved)
   ```
3. **Test immediately with `--mock` & `--dry-run` (no IMS token or Telegram required):**
   ```bash
   # Dry-soil heavy spike over Ma'ale Adumim -> triggers alert + saves live RainViewer radar PNG
   python main.py --mock dry_spike --dry-run --reset-state

   # Wet-soil moderate spike (saturated 48h antecedent rain) -> triggers wet threshold
   python main.py --mock wet_spike --dry-run --reset-state

   # Slow drizzle (15 mm over 6 hours) -> correctly rejected (no alert)
   python main.py --mock slow_drizzle_no_alert --dry-run --reset-state

   # Escalation override during active cooldown (run right after dry_spike without --reset-state)
   python main.py --mock escalation --dry-run
   ```

## Verifying IMS Station IDs

Once your personal IMS Envista `ApiToken` is approved, set `IMS_API_TOKEN` in `.env` and discover exact station IDs east of the watershed divide:

```bash
python main.py --list-stations --search "Adumim"
python main.py --list-stations --search "Jerusalem"
```

Update the placeholder `station_id` entries in `config/streams.yaml`.

## Adding More Desert Streams

No Python code changes are needed. Copy the commented **Nahal Darga (`nahal_darga`)** template at the bottom of `config/streams.yaml`, populate its watershed coordinates, IMS station IDs, ETA windows, and dry/wet thresholds, and the system automatically monitors it on the next cycle.

## Running in Production

- **One-shot 10-minute Cron / GitHub Actions:**
  ```bash
  python main.py
  ```
- **Docker Daemon (built-in APScheduler every 10 minutes):**
  ```bash
  docker build -t first-wave-alert .
  docker run -d --name first-wave-alert --env-file .env -v $(pwd)/data:/app/data first-wave-alert
  ```

## Running Tests

```bash
pytest -v
```
