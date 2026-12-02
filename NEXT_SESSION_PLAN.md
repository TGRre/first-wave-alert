# Next Session Plan — First Wave Alert (IMS Go-Live & Deployment)

## Current Status (Completed)
- Core config-driven architecture built and verified (`25/25` tests passing in `pytest`):
  - `config/streams.yaml` pre-configured for **Nahal Og (`nahal_og`)** + commented **Nahal Darga** template.
  - Live free APIs verified: **Open-Meteo** (soil moisture), **IMS RSS** (`rssAlert_general_country_he.xml` & `_en.xml`), and **RainViewer + OpenStreetMap** (zoom-11 radar composite with watershed + Nabi Musa bridge markers).
  - Hydrological analyzer (`src/analyzer.py`), SQLite cooldown + 2x escalation override (`src/state.py`), and Hebrew Telegram HTML broadcaster (`src/notifier.py`).
- **Phase 1 completed by user:** Telegram bot + channel configured in `.env`, live Telegram mock alert tested.
- **Blocked only on:** IMS Envista personal `ApiToken` approval.

---

## Fast-Track Checklist (Once IMS `ApiToken` Arrives)

### 1. Configure IMS Token
- Add `IMS_API_TOKEN=<your-token>` to `.env`.

### 2. Discover & Verify Watershed Stations (East of the Divide)
Run station lookup and inspect coordinates (`location.lat`, `location.lon`) and `active` flag:
```powershell
python main.py --list-stations --search "ADUMIM"
python main.py --list-stations --search "JERUSALEM"
python main.py --list-stations --search "MAALE"
python main.py --list-stations --search "MISHOR"
```
- Confirm selected stations have a `Rain` channel and sit **east of the Jerusalem watershed divide** (approx. `lon >= 35.235` — Ma'ale Adumim / Mishor Adumim / Har HaTzofim / Mount of Olives).
- Exclude West Jerusalem stations (e.g., Jerusalem Centre / Givat Ram) that drain west to the Mediterranean.

### 3. Validate Live IMS Envista Payload Format
- Fetch 48h data for one verified station and confirm the live JSON response (`datetime`, `channels`, `Rain` channel name/validity) parses cleanly in `src/clients/ims_client.py` (`parse_ims_rain_payload`).
- Patch any IMS field/date edge cases if observed in live responses and add a regression test in `tests/test_clients.py`.

### 4. Update `config/streams.yaml` & Run Tests
- Replace placeholder station IDs (`23`, `24`) in `config/streams.yaml` with the verified IDs and exact Hebrew names.
- Run:
  ```powershell
  python -m pytest -v
  python main.py --dry-run --reset-state
  ```
- Confirm zero warnings/errors and verify real 48h sample counts + live Open-Meteo + live IMS RSS logs.

### 5. Set Up 24/7 Automated 10-Minute Execution
Decide and configure the production runner:
- **Option A — GitHub Actions (free, zero server):** create `.github/workflows/monitor.yml` (`cron: "*/10 * * * *"`), configure repo secrets (`IMS_API_TOKEN`, `BOT_TOKEN`, `TELEGRAM_CHANNEL_ID`), and cache `data/state.db`.
- **Option B — Docker / VPS (strict 10-min schedule + local SQLite):** build & run `Dockerfile` with `--env-file .env -v ./data:/app/data`.

### 6. Optional Expansion
- Use the IMS station list to add additional Judean Desert streams (starting with **Nahal Darga** template in `config/streams.yaml`).

---

## Copy-Paste Prompt for Next Session
> "My IMS API token arrived and is in `.env`. Follow `NEXT_SESSION_PLAN.md`: find the real IMS stations east of the watershed divide for Nahal Og, verify the live IMS payload format, update `config/streams.yaml`, test live ingestion, and help me deploy 24/7."
