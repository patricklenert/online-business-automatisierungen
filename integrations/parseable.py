import wmill
import requests
import json
from base64 import b64encode
from f.integrations.casavi import CasaviAPI
import time
from datetime import datetime

class ParseableClient:
    def __init__(self, url="https://parseable.example.com"):
        credentials = wmill.get_resource("f/integrations/parseable")
        auth = b64encode(
            f"{credentials['username']}:{credentials['password']}".encode()
        ).decode()
        self.url = url
        self.headers = {
            "Content-Type": "application/json",
            "Authorization": f"Basic {auth}",
        }

    def store_data(self, client: str, stream: str, data: dict) -> bool:
        headers = {**self.headers, "X-P-META-client": client, "X-P-Stream": stream}

        formatted_data = {}
        for k, v in data.items():
            if v is None:
                v = "" if k == "address" else "0.00" if k == "area" else None
            if k == "votingShare":
                v = None
            if isinstance(v, (dict, list)):
                v = json.dumps(v)
            if isinstance(v, (int, float)) and k not in ("latitude", "longitude"):
                v = str(v)
            formatted_data[k] = v

        if "propertyId" not in formatted_data:
            formatted_data["propertyId"] = None

        response = requests.post(
            f"{self.url}/api/v1/ingest",
            headers=headers,
            json=[formatted_data],
        )

        if response.status_code != 200:
            print(f"Error storing data: {response.text}")
            # Store the error in a dedicated error stream
            error_data = {
                "id": formatted_data.get('id'),
                "stream": stream,
                "error": response.text
            }
            self.store_error(error_data)
        return response.status_code == 200

    def store_error(self, error_data: dict) -> None:
        """Store error information in a dedicated error stream"""
        headers = {**self.headers, "X-P-META-client": "error_tracking", "X-P-Stream": "sync_errors"}
        requests.post(
            f"{self.url}/api/v1/ingest",
            headers=headers,
            json=[error_data],
        )

    def get_error_ids(self, stream: str) -> set:
        """Get all error IDs for a specific stream"""
        response = requests.post(
            f"{self.url}/api/v1/query",
            headers=self.headers,
            json={
                "stream": "sync_errors",
                "query": f"SELECT id FROM sync_errors WHERE stream = '{stream}'"
            }
        )
        if response.status_code == 200:
            return {str(item['id']) for item in response.json() if 'id' in item}
        return set()

    def get_existing_data(self, stream: str) -> dict:
        """Holt alle existierenden Datensätze aus Parseable"""
        start_time = "2024-01-01T00:00:00Z"
            
        # Endzeit auf die aktuelle Zeit setzen
        end_time = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
        
        response = requests.post(
            f"{self.url}/api/v1/query",
            headers=self.headers,
            json={
                "stream": stream,
                "startTime": start_time,
                "endTime": end_time,
                "query": f"SELECT * FROM {stream}"
            }
        )
        if response.status_code != 200:
            print(f"Fehler beim Abrufen der Daten: {response.text}")
            return {}
        
        data_list = response.json()  # Antwort ist eine Liste von Datensätzen
        return {item['id']: item for item in data_list if 'id' in item}

    def clear_stream(self, stream: str) -> bool:
        """Löscht alle Daten aus einem Stream"""
        response = requests.delete(
            f"{self.url}/api/v1/logstream/{stream}",
            headers=self.headers,
        )
        return response.status_code == 200


def geocode_address(address: str) -> tuple[float, float]:
    try:
        response = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={
                "q": address,
                "format": "json",
                "limit": 1,
                "countrycodes": "de"
            },
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        response.raise_for_status()
        results = response.json()
        if results:
            lat, lon = float(results[0]["lat"]), float(results[0]["lon"])
            return lat, lon
    except (requests.RequestException, KeyError, ValueError) as e:
        print(f"Fallback geocoding failed for address '{address}': {e}")
        return geocode_address_fallback(address)
    return 0.0, 0.0


def geocode_address_fallback(address: str) -> tuple[float, float]:
    try:
        response = requests.get(
            "https://photon.komoot.io/api/",
            params={
                "q": f"{address}, Germany",
                "limit": 1,
                # Land auf Deutschland beschränken
                "bbox": "5.98865807458,47.3024876979,15.0169958839,54.983104153",  # Deutschland BBox
                "lang": "de"
            },
            timeout=10,
        )
        response.raise_for_status()
        features = response.json().get("features", [])
        if features:
            # Überprüfen, ob das Ergebnis in Deutschland liegt
            properties = features[0].get("properties", {})
            if properties.get("country") == "Deutschland" or properties.get("country_code") == "DE":
                lon, lat = features[0]["geometry"]["coordinates"]
                return lat, lon
    except (requests.RequestException, KeyError, ValueError) as e:
        print(f"Geocoding failed for address '{address}': {e}")
    return 0.0, 0.0


def sync_data(parseable_client: ParseableClient, data_type: str, fetch_func) -> None:
    # Hole existierende Daten aus Parseable
    existing_data = parseable_client.get_existing_data(data_type)
    
    # Add error IDs to existing_data
    error_ids = parseable_client.get_error_ids(data_type)
    for error_id in error_ids:
        if error_id not in existing_data:
            existing_data[error_id] = None

    new_data = {}
    params = {"page": 1}
    next_url = None

    if data_type == "properties":
        params["includeInactiveContracts"] = "false"

    # Sammle erst alle neuen Daten
    while True:
        try:
            if next_url:
                response = fetch_func(params=None, full_url=next_url)
            else:
                response = fetch_func(params=params)

            items = response.get("list", [])
            if not items:
                break

            for item in items:
                item_id = str(item.get('id'))
                new_data[item_id] = item

            next_url = response.get("_links", {}).get("next")
            if not next_url:
                break
            time.sleep(1.5)

        except Exception as e:
            print(f"Error syncing {data_type}: {e}")
            return

    # Prüfe NUR ob sich die IDs unterscheiden
    existing_ids = set(existing_data.keys())
    print("existing_ids:", existing_ids)
    requests.post("https://ntfy.example.com/ai-pipeline", data=f"Existing IDs: {len(existing_ids)}")

    new_ids = set(new_data.keys())
    print("new_ids:", new_ids)
    requests.post("https://ntfy.example.com/ai-pipeline", data=f"New IDs: {len(new_ids)}")

    has_changes = existing_ids != new_ids

    if has_changes:
        print(f"Änderung in IDs erkannt für {data_type}")
        print(f"Gelöschte IDs: {existing_ids - new_ids}")
        print(f"Neue IDs: {new_ids - existing_ids}")

    # Wenn es Änderungen gibt, lösche den Stream und lade alle Daten neu
    if has_changes:
        print(f"Änderungen erkannt in {data_type}, Stream wird neu geladen...")
        requests.post("https://ntfy.example.com/ai-pipeline", data=f"Änderungen erkannt in {data_type}, Stream wird neu geladen...".encode(encoding='utf-8'))
        if parseable_client.clear_stream(data_type):
            success_count = 0
            for item in new_data.values():
                if "addresses" in item and data_type == "properties":
                    addresses = item["addresses"] if isinstance(item["addresses"], list) else json.loads(item["addresses"])
                    first_street = addresses[0]["street"] if addresses else ""
                    print(first_street)
                    item["latitude"], item["longitude"] = geocode_address(first_street)
                elif "address" in item and data_type == "properties":
                    item["latitude"], item["longitude"] = geocode_address(item["address"])
                    
                if parseable_client.store_data("casavi", data_type, item):
                    success_count += 1
                    time.sleep(0.1)
            
            print(f"Synchronisiert: {success_count} {data_type}")
            requests.post("https://ntfy.example.com/ai-pipeline", data=f"Synchronisiert: {success_count} {data_type}".encode(encoding='utf-8'))
        else:
            print(f"Fehler beim Löschen des Streams {data_type}")
    else:
        print(f"Keine Änderungen in {data_type} erkannt")


def main():
    parseable_client = ParseableClient()
    casavi_creds = wmill.get_resource("f/integrations/casavi")
    casavi_api = CasaviAPI(casavi_creds["client_key"], casavi_creds["client_secret"])

    try:
        casavi_api.authenticate()
        for data_type, fetch_func in {
            "properties": casavi_api.get_properties,
            "units": casavi_api.get_units,
        }.items():
            sync_data(parseable_client, data_type, fetch_func)
        return {"status": "success"}
    except Exception as e:
        print(f"Sync failed: {e}")
        return {"status": "error", "message": str(e)}
