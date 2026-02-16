"""
Test script to verify Prokerala API credentials, panchang, and planet-position endpoints.
Tests all configured API keys from .env.
"""

import os
import json
import requests
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / '.env')

API_BASE_URL = "https://api.prokerala.com"
TOKEN_ENDPOINT = f"{API_BASE_URL}/token"
PANCHANG_ENDPOINT = f"{API_BASE_URL}/v2/astrology/panchang"
PLANET_POSITION_ENDPOINT = f"{API_BASE_URL}/v2/astrology/planet-position"

# Load all key pairs
keys = []
for i in range(1, 20):
    cid = os.environ.get(f'PROKERALA_CLIENT_ID_{i}')
    csec = os.environ.get(f'PROKERALA_CLIENT_SECRET_{i}')
    if cid and csec:
        keys.append((i, cid, csec))

if not keys:
    print("ERROR: No API keys found in .env")
    exit(1)

print("=" * 60)
print("PROKERALA API TEST")
print(f"Found {len(keys)} API key(s)")
print("=" * 60)

# ------------------------------------------------------------------
# Test 1: Authenticate all keys
# ------------------------------------------------------------------
tokens = {}
for idx, cid, csec in keys:
    print(f"\n[Test 1.{idx}] Authenticating key #{idx} ...")
    try:
        resp = requests.post(TOKEN_ENDPOINT, data={
            'grant_type': 'client_credentials',
            'client_id': cid,
            'client_secret': csec,
        })
        resp.raise_for_status()
        td = resp.json()
        tokens[idx] = td['access_token']
        print(f"  OK  token={td['access_token'][:20]}...  expires_in={td.get('expires_in')}")
    except Exception as e:
        print(f"  FAIL  {e}")

if not tokens:
    print("\nNo valid tokens. Exiting.")
    exit(1)

# Use first valid token for remaining tests
token = list(tokens.values())[0]
headers = {'Authorization': f'Bearer {token}'}

# ------------------------------------------------------------------
# Test 2: Panchang endpoint
# ------------------------------------------------------------------
print("\n[Test 2] Panchang for today at 09:15 IST ...")
params = {
    'ayanamsa': 1,
    'coordinates': '19.0760,72.8777',
    'datetime': datetime.now().strftime('%Y-%m-%dT09:15:00+05:30'),
}
try:
    resp = requests.get(PANCHANG_ENDPOINT, headers=headers, params=params)
    resp.raise_for_status()
    pdata = resp.json()

    if 'data' in pdata:
        d = pdata['data']
        print("  OK  Panchang data received")

        for field in ['nakshatra', 'tithi', 'yoga', 'karana']:
            val = d.get(field)
            if val is None:
                print(f"    {field}: (not in response)")
            elif isinstance(val, list):
                names = [v.get('name', '?') for v in val[:2]]
                print(f"    {field}: {names}")
            elif isinstance(val, dict):
                print(f"    {field}: {val.get('name', val)}")
            else:
                print(f"    {field}: {val}")

        vaara = d.get('vaara')
        if vaara:
            print(f"    vaara: {vaara.get('name', vaara) if isinstance(vaara, dict) else vaara}")
    else:
        print("  WARNING: no 'data' key in response")
        print(f"  Response keys: {list(pdata.keys())}")
except Exception as e:
    print(f"  FAIL  {e}")

# ------------------------------------------------------------------
# Test 3: Planet position endpoint
# ------------------------------------------------------------------
print("\n[Test 3] Planet positions for today at 09:15 IST ...")
params['datetime'] = datetime.now().strftime('%Y-%m-%dT09:15:00+05:30')
try:
    resp = requests.get(PLANET_POSITION_ENDPOINT, headers=headers, params=params)
    resp.raise_for_status()
    pp = resp.json()

    if 'data' in pp:
        planet_list = pp['data'].get('planet_position', [])
        print(f"  OK  {len(planet_list)} planet(s) returned")
        for p in planet_list[:5]:
            name = p.get('name', '?')
            lon = p.get('longitude', '?')
            rasi = p.get('rasi', p.get('sign', {}))
            sign_name = rasi.get('name', rasi) if isinstance(rasi, dict) else rasi
            retro = p.get('is_retrograde', p.get('isRetrograde', ''))
            print(f"    {str(name):10s}  lon={str(lon):>10s}  sign={sign_name}  retro={retro}")
        if len(planet_list) > 5:
            print(f"    ... and {len(planet_list) - 5} more")
    else:
        print("  WARNING: no 'data' key in response")
        print(f"  Full response:\n{json.dumps(pp, indent=2)[:500]}")
except Exception as e:
    print(f"  FAIL  {e}")

# ------------------------------------------------------------------
print("\n" + "=" * 60)
print("TESTS COMPLETE")
print("=" * 60)
print("\nIf all tests passed, run the collector:")
print("  python nifty_panchang_collector.py")
