# Nifty Panchang Data Collector

Collects ~18 years of NSE Nifty market data combined with Vedic Panchang and planetary position data from the Prokerala API.

## What it collects (228 columns per trading day)

- **Market data**: OHLCV, return %, range %, day of week
- **Panchang at market open & close**: Nakshatra, Tithi, Yoga, Karana, Paksha, Vaara, sunrise/sunset/moonrise/moonset, Purnima/Amavasya flags
- **Planet positions at open**: Longitude, degree, sign, sign lord, house, retrograde status, nakshatra index & pada for Sun, Moon, Mercury, Venus, Mars, Jupiter, Saturn, Rahu, Ketu
- **Ascendant (Lagna)**: Sign, lord, longitude at market open
- **Planetary aspects**: 27 planet pair angles with aspect classification (conjunction, sextile, square, trine, opposition)
- **Derived**: Combustion flags, Moon Gandanta, retrograde count, Moon phase angle, waxing/waning

## Setup

```bash
cd src
python -m venv ../venv
source ../venv/bin/activate
pip install -r requirements.txt
```

Create `src/.env` with your Prokerala API keys:

```
PROKERALA_CLIENT_ID_1=your-client-id
PROKERALA_CLIENT_SECRET_1=your-client-secret
PROKERALA_CLIENT_ID_2=your-second-id
PROKERALA_CLIENT_SECRET_2=your-second-secret
```

## Usage

Test API credentials first:

```bash
python test_api.py
```

Run the collector:

```bash
caffeinate -i python nifty_panchang_collector.py
```

- Supports multiple API keys (round-robin for credit distribution)
- Parallel workers (one per key) with global rate limiter
- Auto-retry with exponential backoff on all errors
- Resume-safe: interrupt anytime, restart to continue
- Output: `nifty_panchang_data.csv`
- Logs: `collector.log`
