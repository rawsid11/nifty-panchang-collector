"""
Nifty Panchang Data Collector — Parallel Production Build
Collects 10 years of NSE Nifty data with comprehensive Panchang + planet position
data at market open and close times.

Parallel: N workers (one per API key), each processing its own chunk of dates.
Bulletproof: retry with backoff, auto re-auth, append-only CSV, full resume, file logging.
"""

import pandas as pd
import yfinance as yf
import requests
import csv
import math
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, time
import time as time_module
import json
import os
import sys
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / '.env')

# ============================================================================
# CONFIGURATION
# ============================================================================

API_KEYS = []
for i in range(1, 20):
    cid = os.environ.get(f'PROKERALA_CLIENT_ID_{i}')
    csec = os.environ.get(f'PROKERALA_CLIENT_SECRET_{i}')
    if cid and csec:
        API_KEYS.append((cid, csec))

if not API_KEYS:
    raise RuntimeError("No API keys found. Set PROKERALA_CLIENT_ID_1 / _SECRET_1 in .env")

NUM_WORKERS = len(API_KEYS)

START_DATE = "2005-01-01"
END_DATE = "2025-12-31"

MARKET_OPEN_TIME = time(9, 15)
MARKET_CLOSE_TIME = time(15, 30)

LATITUDE = 19.0760
LONGITUDE = 72.8777

API_BASE_URL = "https://api.prokerala.com"
TOKEN_ENDPOINT = f"{API_BASE_URL}/token"
PANCHANG_ENDPOINT = f"{API_BASE_URL}/v2/astrology/panchang"
PLANET_POSITION_ENDPOINT = f"{API_BASE_URL}/v2/astrology/planet-position"

# Rate limit: Prokerala enforces ~10 calls/min (possibly per-IP, not per-key).
# Global rate limiter ensures all workers combined stay under this limit.
# With 4 workers staggered, each worker waits 6s between its own calls,
# and a global lock ensures no two calls happen within 6s of each other.
DELAY_BETWEEN_CALLS = 6.5  # per-worker delay (seconds)
GLOBAL_MIN_GAP = 5.5       # minimum seconds between ANY two API calls globally

PROGRESS_FILE = "collection_progress.json"
OUTPUT_CSV = "nifty_panchang_data.csv"
LOG_FILE = "collector.log"

PLANETS = ['Sun', 'Moon', 'Mercury', 'Venus', 'Mars', 'Jupiter', 'Saturn', 'Rahu', 'Ketu']

MAX_RETRIES = 5
RETRY_BASE_DELAY = 10

COMBUSTION_ORBS = {
    'Moon': 12, 'Mercury': 14, 'Venus': 10, 'Mars': 17,
    'Jupiter': 11, 'Saturn': 15,
}

NAKSHATRA_SPAN = 13 + 20 / 60
PADA_SPAN = NAKSHATRA_SPAN / 4

GANDANTA_ZONES = [
    (116.6667, 123.3333),
    (236.6667, 243.3333),
    (356.6667, 360.0),
    (0.0, 3.3333),
]

# ============================================================================
# LOGGING
# ============================================================================

logger = logging.getLogger('collector')
logger.setLevel(logging.INFO)

_fmt = logging.Formatter('%(asctime)s [%(threadName)s] %(message)s', datefmt='%H:%M:%S')

_fh = logging.FileHandler(LOG_FILE, encoding='utf-8')
_fh.setFormatter(_fmt)
logger.addHandler(_fh)

_ch = logging.StreamHandler(sys.stdout)
_ch.setFormatter(_fmt)
logger.addHandler(_ch)

# ============================================================================
# THREAD-SAFE CSV + PROGRESS
# ============================================================================

csv_lock = threading.Lock()
progress_lock = threading.Lock()

# Global rate limiter — ensures minimum gap between ANY two API calls
_rate_lock = threading.Lock()
_last_call_time = 0.0


def rate_limited_sleep():
    """Wait until at least GLOBAL_MIN_GAP seconds since the last API call."""
    global _last_call_time
    with _rate_lock:
        now = time_module.time()
        elapsed = now - _last_call_time
        if elapsed < GLOBAL_MIN_GAP:
            wait = GLOBAL_MIN_GAP - elapsed
            time_module.sleep(wait)
        _last_call_time = time_module.time()


class SharedState:
    """Thread-safe shared state for CSV writing and progress tracking."""

    def __init__(self):
        self.processed_dates = set()
        self.csv_columns = None
        self.total_calls = 0
        self.days_done = 0
        self.run_start = time_module.time()
        self._load_existing_csv()
        self._load_progress()

    def _load_progress(self):
        if os.path.exists(PROGRESS_FILE):
            with open(PROGRESS_FILE, 'r') as f:
                p = json.load(f)
                self.total_calls = p.get('total_calls', 0)

    def _load_existing_csv(self):
        if os.path.exists(OUTPUT_CSV):
            try:
                df = pd.read_csv(OUTPUT_CSV)
                self.processed_dates = set(df['date'].astype(str).tolist())
                self.csv_columns = list(df.columns)
                logger.info(f"Resumed: {len(self.processed_dates)} dates already in {OUTPUT_CSV}")
            except Exception as e:
                logger.warning(f"Could not read existing CSV: {e}")

    def is_done(self, date_str):
        return date_str in self.processed_dates

    def write_row(self, row_dict, calls_used):
        with csv_lock:
            file_exists = os.path.exists(OUTPUT_CSV) and os.path.getsize(OUTPUT_CSV) > 0

            if self.csv_columns is None:
                self.csv_columns = list(row_dict.keys())
            for k in row_dict.keys():
                if k not in self.csv_columns:
                    self.csv_columns.append(k)

            with open(OUTPUT_CSV, 'a', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=self.csv_columns, extrasaction='ignore')
                if not file_exists:
                    writer.writeheader()
                writer.writerow(row_dict)

            self.processed_dates.add(row_dict['date'])
            self.total_calls += calls_used
            self.days_done += 1

            # Save progress every 10 days
            if self.days_done % 10 == 0:
                self._save_progress()

    def _save_progress(self):
        p = {'last_date': '', 'total_calls': self.total_calls, 'days_done': self.days_done}
        tmp = PROGRESS_FILE + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(p, f)
        os.replace(tmp, PROGRESS_FILE)

    def save_final(self):
        with csv_lock:
            self._save_progress()

    def get_eta(self, remaining_total):
        elapsed = time_module.time() - self.run_start
        if self.days_done == 0:
            return "calculating..."
        avg = elapsed / self.days_done
        left = remaining_total - self.days_done
        if left <= 0:
            return "done"
        eta_s = left * avg
        h = int(eta_s // 3600)
        m = int((eta_s % 3600) // 60)
        return f"{h}h{m:02d}m"


# ============================================================================
# SINGLE API CLIENT (one per worker thread)
# ============================================================================

class ProkeralaClient:
    """One API client bound to one key. Used by one worker thread."""

    def __init__(self, client_id, client_secret, worker_name):
        self.client_id = client_id
        self.client_secret = client_secret
        self.worker_name = worker_name
        self.access_token = None
        self.token_expires_at = None

    def _authenticate(self):
        data = {
            'grant_type': 'client_credentials',
            'client_id': self.client_id,
            'client_secret': self.client_secret,
        }
        response = requests.post(TOKEN_ENDPOINT, data=data, timeout=30)
        response.raise_for_status()
        td = response.json()
        self.access_token = td['access_token']
        expires_in = td.get('expires_in', 3600)
        self.token_expires_at = datetime.now() + timedelta(seconds=expires_in - 300)

    def _get_token(self):
        if self.access_token and self.token_expires_at:
            if datetime.now() < self.token_expires_at:
                return self.access_token
        self._authenticate()
        return self.access_token

    def api_get(self, endpoint, params):
        last_error = None
        for attempt in range(MAX_RETRIES):
            try:
                token = self._get_token()
                headers = {'Authorization': f'Bearer {token}'}
                response = requests.get(endpoint, headers=headers, params=params, timeout=30)

                if response.status_code == 401:
                    self.access_token = None
                    self.token_expires_at = None
                    logger.info(f"  [{self.worker_name}] Token expired, re-authenticating...")
                    continue

                if response.status_code == 429:
                    wait = RETRY_BASE_DELAY * (2 ** attempt)
                    logger.warning(f"  [{self.worker_name}] Rate limited, waiting {wait}s...")
                    time_module.sleep(wait)
                    continue

                response.raise_for_status()
                return response.json()

            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                last_error = e
                wait = RETRY_BASE_DELAY * (2 ** attempt)
                logger.warning(f"  [{self.worker_name}] Network error (attempt {attempt+1}): {type(e).__name__}")
                time_module.sleep(wait)

            except requests.exceptions.HTTPError as e:
                last_error = e
                wait = RETRY_BASE_DELAY * (2 ** attempt)
                logger.warning(f"  [{self.worker_name}] HTTP {e.response.status_code} (attempt {attempt+1})")
                time_module.sleep(wait)

            except Exception as e:
                last_error = e
                wait = RETRY_BASE_DELAY * (2 ** attempt)
                logger.warning(f"  [{self.worker_name}] Error (attempt {attempt+1}): {e}")
                time_module.sleep(wait)

        raise RuntimeError(f"[{self.worker_name}] Failed after {MAX_RETRIES} retries: {last_error}")


# ============================================================================
# PARSING + DERIVED COMPUTATIONS
# ============================================================================

def extract_panchang(resp, label):
    out = {}
    if not resp or 'data' not in resp:
        return out
    data = resp['data']

    for field in ['nakshatra', 'tithi', 'yoga', 'karana']:
        val = data.get(field)
        if val is None:
            continue
        items = val if isinstance(val, list) else [val]
        if not items:
            continue
        first = items[0]

        out[f'{field}_{label}'] = first.get('name', '')
        out[f'{field}_id_{label}'] = first.get('id', '')
        out[f'{field}_start_{label}'] = first.get('start', '')
        out[f'{field}_end_{label}'] = first.get('end', '')

        if field == 'nakshatra':
            lord = first.get('lord', {})
            out[f'nakshatra_lord_{label}'] = lord.get('name', '')
            out[f'nakshatra_lord_vedic_{label}'] = lord.get('vedic_name', '')

        if field == 'tithi':
            out[f'paksha_{label}'] = first.get('paksha', '')

        if len(items) > 1:
            second = items[1]
            out[f'{field}_next_{label}'] = second.get('name', '')
            out[f'{field}_next_start_{label}'] = second.get('start', '')

    out[f'vaara_{label}'] = str(data.get('vaara', ''))
    out[f'sunrise_{label}'] = data.get('sunrise', '')
    out[f'sunset_{label}'] = data.get('sunset', '')
    out[f'moonrise_{label}'] = data.get('moonrise', '')
    out[f'moonset_{label}'] = data.get('moonset', '')

    tithi_items = data.get('tithi', [])
    tithi_items = tithi_items if isinstance(tithi_items, list) else [tithi_items]
    tithi_names = [t.get('name', '') for t in tithi_items if isinstance(t, dict)]
    out[f'is_purnima_{label}'] = any('Purnima' in n for n in tithi_names)
    out[f'is_amavasya_{label}'] = any('Amavasya' in n for n in tithi_names)

    return out


def extract_planets(resp, label):
    out = {}
    if not resp or 'data' not in resp:
        return out

    planet_list = resp['data'].get('planet_position', [])
    lookup = {p.get('name', '').strip(): p for p in planet_list}

    asc = lookup.get('Ascendant')
    if asc:
        out[f'ascendant_longitude_{label}'] = asc.get('longitude', '')
        out[f'ascendant_degree_{label}'] = asc.get('degree', '')
        rasi = asc.get('rasi', {})
        out[f'ascendant_sign_{label}'] = rasi.get('name', '') if isinstance(rasi, dict) else ''
        lord = rasi.get('lord', {}) if isinstance(rasi, dict) else {}
        out[f'ascendant_lord_{label}'] = lord.get('name', '')
        out[f'ascendant_lord_vedic_{label}'] = lord.get('vedic_name', '')

    for planet in PLANETS:
        p = lookup.get(planet)
        key = planet.lower()

        if p is None:
            for suffix in ['longitude', 'degree', 'sign', 'sign_lord', 'sign_lord_vedic', 'house', 'retrograde']:
                out[f'{key}_{suffix}_{label}'] = ''
            continue

        lon = p.get('longitude', '')
        out[f'{key}_longitude_{label}'] = lon
        out[f'{key}_degree_{label}'] = p.get('degree', '')
        out[f'{key}_retrograde_{label}'] = p.get('is_retrograde', False)
        out[f'{key}_house_{label}'] = p.get('position', '')

        rasi = p.get('rasi', {})
        if isinstance(rasi, dict):
            out[f'{key}_sign_{label}'] = rasi.get('name', '')
            lord = rasi.get('lord', {})
            out[f'{key}_sign_lord_{label}'] = lord.get('name', '')
            out[f'{key}_sign_lord_vedic_{label}'] = lord.get('vedic_name', '')
        else:
            out[f'{key}_sign_{label}'] = str(rasi) if rasi else ''
            out[f'{key}_sign_lord_{label}'] = ''
            out[f'{key}_sign_lord_vedic_{label}'] = ''

        if lon != '':
            try:
                lon_f = float(lon)
                nak_index = int(lon_f / NAKSHATRA_SPAN) % 27
                pada = int((lon_f % NAKSHATRA_SPAN) / PADA_SPAN) + 1
                out[f'{key}_nakshatra_idx_{label}'] = nak_index
                out[f'{key}_nakshatra_pada_{label}'] = min(pada, 4)
            except (ValueError, TypeError):
                pass

    return out


def _angle(lon1, lon2):
    try:
        diff = abs(float(lon1) - float(lon2)) % 360
        return round(min(diff, 360 - diff), 4)
    except (TypeError, ValueError):
        return ''


def _aspect_name(angle):
    if angle == '':
        return ''
    a = float(angle)
    if a <= 8:
        return 'conjunction'
    elif 52 <= a <= 68:
        return 'sextile'
    elif 82 <= a <= 98:
        return 'square'
    elif 112 <= a <= 128:
        return 'trine'
    elif 172 <= a <= 180:
        return 'opposition'
    return ''


def compute_derived(planet_data, label):
    out = {}

    def lon(planet):
        return planet_data.get(f'{planet}_longitude_{label}', '')

    sun_lon = lon('sun')

    aspect_pairs = [
        ('sun', 'moon'), ('sun', 'mars'), ('sun', 'mercury'),
        ('sun', 'jupiter'), ('sun', 'venus'), ('sun', 'saturn'),
        ('sun', 'rahu'), ('sun', 'ketu'),
        ('moon', 'mars'), ('moon', 'mercury'), ('moon', 'jupiter'),
        ('moon', 'venus'), ('moon', 'saturn'), ('moon', 'rahu'),
        ('moon', 'ketu'),
        ('mars', 'jupiter'), ('mars', 'saturn'), ('mars', 'rahu'),
        ('mars', 'ketu'),
        ('mercury', 'jupiter'), ('mercury', 'venus'), ('mercury', 'saturn'),
        ('jupiter', 'saturn'), ('jupiter', 'rahu'),
        ('venus', 'saturn'), ('venus', 'rahu'),
        ('saturn', 'rahu'),
    ]

    for p1, p2 in aspect_pairs:
        ang = _angle(lon(p1), lon(p2))
        out[f'{p1}_{p2}_angle_{label}'] = ang
        out[f'{p1}_{p2}_aspect_{label}'] = _aspect_name(ang)

    for planet, orb in COMBUSTION_ORBS.items():
        key = planet.lower()
        ang = _angle(sun_lon, lon(key))
        if ang != '':
            out[f'{key}_combust_{label}'] = float(ang) <= orb
        else:
            out[f'{key}_combust_{label}'] = ''

    moon_lon = lon('moon')
    if moon_lon != '':
        try:
            ml = float(moon_lon)
            in_gandanta = False
            for zs, ze in GANDANTA_ZONES:
                if zs <= ml <= ze:
                    in_gandanta = True
                    break
            out[f'moon_gandanta_{label}'] = in_gandanta
        except (ValueError, TypeError):
            out[f'moon_gandanta_{label}'] = ''
    else:
        out[f'moon_gandanta_{label}'] = ''

    retro_count = 0
    for planet in PLANETS:
        key = planet.lower()
        r = planet_data.get(f'{key}_retrograde_{label}', False)
        if r is True or r == 'True':
            retro_count += 1
    out[f'retrograde_count_{label}'] = retro_count

    sm_angle = _angle(sun_lon, moon_lon)
    if sm_angle != '':
        out[f'moon_phase_angle_{label}'] = sm_angle
        try:
            diff = (float(moon_lon) - float(sun_lon)) % 360
            out[f'moon_waxing_{label}'] = diff < 180
        except (ValueError, TypeError):
            pass

    return out


# ============================================================================
# WORKER FUNCTION (runs in each thread)
# ============================================================================

def worker_process_days(worker_id, client, days_list, shared, total_remaining):
    """Process a chunk of (date, row) pairs using one API key."""
    worker_name = f"W{worker_id+1}"
    threading.current_thread().name = worker_name

    logger.info(f"[{worker_name}] Starting — {len(days_list)} days to process")

    for i, (date, row) in enumerate(days_list):
        date_str = date.strftime('%Y-%m-%d')

        # Double-check (another worker might have done it in a previous run)
        if shared.is_done(date_str):
            continue

        eta = shared.get_eta(total_remaining)
        logger.info(f"[{worker_name}] {date_str}  ({i+1}/{len(days_list)})  ETA {eta}")

        try:
            record = {
                'date': date_str,
                'day_of_week': date.strftime('%A'),
                'open': round(row['Open'], 2),
                'high': round(row['High'], 2),
                'low': round(row['Low'], 2),
                'close': round(row['Close'], 2),
                'volume': int(row['Volume']),
                'return_pct': round(((row['Close'] - row['Open']) / row['Open']) * 100, 4),
                'range_pct': round(((row['High'] - row['Low']) / row['Low']) * 100, 4),
            }

            # Panchang at open
            rate_limited_sleep()
            resp = client.api_get(PANCHANG_ENDPOINT, {
                'ayanamsa': 1,
                'coordinates': f"{LATITUDE},{LONGITUDE}",
                'datetime': f"{date_str}T{MARKET_OPEN_TIME.hour:02d}:{MARKET_OPEN_TIME.minute:02d}:00+05:30",
            })
            record.update(extract_panchang(resp, 'open'))

            # Panchang at close
            rate_limited_sleep()
            resp = client.api_get(PANCHANG_ENDPOINT, {
                'ayanamsa': 1,
                'coordinates': f"{LATITUDE},{LONGITUDE}",
                'datetime': f"{date_str}T{MARKET_CLOSE_TIME.hour:02d}:{MARKET_CLOSE_TIME.minute:02d}:00+05:30",
            })
            record.update(extract_panchang(resp, 'close'))

            # Planet positions at open
            rate_limited_sleep()
            resp = client.api_get(PLANET_POSITION_ENDPOINT, {
                'ayanamsa': 1,
                'coordinates': f"{LATITUDE},{LONGITUDE}",
                'datetime': f"{date_str}T{MARKET_OPEN_TIME.hour:02d}:{MARKET_OPEN_TIME.minute:02d}:00+05:30",
            })
            planet_data = extract_planets(resp, 'open')
            record.update(planet_data)
            record.update(compute_derived(planet_data, 'open'))

            # Write to CSV (thread-safe)
            shared.write_row(record, 3)

            logger.info(f"  [{worker_name}] OK  total_done={shared.days_done}")

        except Exception as e:
            logger.error(f"  [{worker_name}] FAILED {date_str}: {e} — will retry on next run")
            continue

    logger.info(f"[{worker_name}] Finished chunk")


# ============================================================================
# MAIN
# ============================================================================

def main():
    logger.info("=" * 70)
    logger.info("NIFTY PANCHANG DATA COLLECTOR — PARALLEL PRODUCTION")
    logger.info(f"Workers: {NUM_WORKERS} | Delay: {DELAY_BETWEEN_CALLS}s/call/worker | Retries: {MAX_RETRIES}")
    logger.info(f"Effective throughput: {NUM_WORKERS} calls every {DELAY_BETWEEN_CALLS}s")
    logger.info(f"Log file: {LOG_FILE}")
    logger.info("=" * 70)

    # Fetch market data
    logger.info(f"Fetching Nifty market data {START_DATE} to {END_DATE}...")
    for attempt in range(MAX_RETRIES):
        try:
            nifty = yf.Ticker("^NSEI")
            market_df = nifty.history(start=START_DATE, end=END_DATE)
            if market_df.empty:
                raise RuntimeError("Empty dataframe")
            break
        except Exception as e:
            wait = RETRY_BASE_DELAY * (2 ** attempt)
            logger.warning(f"Yahoo Finance error (attempt {attempt+1}): {e}")
            if attempt < MAX_RETRIES - 1:
                time_module.sleep(wait)
            else:
                raise RuntimeError("Failed to fetch market data after all retries")

    logger.info(f"Retrieved {len(market_df)} trading days")

    # Set up shared state
    shared = SharedState()

    # Filter out already-processed dates
    pending_days = []
    for date, row in market_df.iterrows():
        date_str = date.strftime('%Y-%m-%d')
        if not shared.is_done(date_str):
            pending_days.append((date, row))

    total_remaining = len(pending_days)
    logger.info(f"Already collected:  {len(shared.processed_dates)}")
    logger.info(f"Remaining:          {total_remaining}")
    logger.info(f"API calls needed:   ~{total_remaining * 3}")

    # Estimate: global rate limiter means ~1 call per GLOBAL_MIN_GAP seconds
    # 3 calls per day, all workers share the rate limiter
    est_seconds = total_remaining * 3 * (GLOBAL_MIN_GAP + 1)  # +1 for network
    est_hours = est_seconds / 3600
    logger.info(f"Estimated time:     ~{est_hours:.1f} hours with {NUM_WORKERS} workers")
    logger.info("")

    if total_remaining == 0:
        logger.info("Nothing to do!")
        return

    # Split days across workers (round-robin for even distribution across years)
    chunks = [[] for _ in range(NUM_WORKERS)]
    for i, day in enumerate(pending_days):
        chunks[i % NUM_WORKERS].append(day)

    for i, chunk in enumerate(chunks):
        logger.info(f"  Worker {i+1}: {len(chunk)} days")

    # Create one API client per worker
    clients = []
    for i, (cid, csec) in enumerate(API_KEYS):
        clients.append(ProkeralaClient(cid, csec, f"W{i+1}"))

    # Launch workers
    logger.info("")
    logger.info("Launching workers...")

    with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
        futures = []
        for i in range(NUM_WORKERS):
            f = executor.submit(
                worker_process_days, i, clients[i], chunks[i], shared, total_remaining
            )
            futures.append(f)

        # Wait for all to finish
        for f in as_completed(futures):
            try:
                f.result()
            except Exception as e:
                logger.error(f"Worker crashed: {e}")

    shared.save_final()

    elapsed = time_module.time() - shared.run_start
    logger.info("")
    logger.info("=" * 70)
    logger.info("COLLECTION COMPLETE!")
    logger.info(f"Records: {len(shared.processed_dates)} | API calls: {shared.total_calls}")
    logger.info(f"Time: {elapsed/3600:.1f} hours ({elapsed/60:.0f} minutes)")
    logger.info(f"Output: {OUTPUT_CSV}")
    logger.info("=" * 70)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("\nInterrupted by user. Progress saved. Run again to resume.")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        import traceback
        logger.error(traceback.format_exc())
