import requests, json, os, sys
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(Path(__file__).parent / '.env')

resp = requests.post('https://api.prokerala.com/token', data={
    'grant_type': 'client_credentials',
    'client_id': os.environ['PROKERALA_CLIENT_ID_1'],
    'client_secret': os.environ['PROKERALA_CLIENT_SECRET_1'],
}, timeout=15)
token = resp.json()['access_token']
headers = {'Authorization': f'Bearer {token}'}
params = {
    'ayanamsa': 1,
    'coordinates': '19.0760,72.8777',
    'datetime': '2025-02-12T09:15:00+05:30',
}

print('=== PANCHANG ===')
sys.stdout.flush()
r1 = requests.get('https://api.prokerala.com/v2/astrology/panchang', headers=headers, params=params, timeout=15)
json.dump(r1.json(), open('/tmp/panchang_dump.json', 'w'), indent=2)
print(json.dumps(r1.json(), indent=2)[:3000])
sys.stdout.flush()

print('\n=== PLANET POSITION ===')
sys.stdout.flush()
r2 = requests.get('https://api.prokerala.com/v2/astrology/planet-position', headers=headers, params=params, timeout=15)
json.dump(r2.json(), open('/tmp/planet_dump.json', 'w'), indent=2)
print(json.dumps(r2.json(), indent=2)[:3000])
print('\nDONE')
