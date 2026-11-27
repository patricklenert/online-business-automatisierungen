import wmill
import os
import redis
import json
from casavi import CasaviAPI
from typing import Any, Dict
import requests


def geocode_address(address: str) -> tuple[float, float]:
    try:
        response = requests.get(
            "https://photon.komoot.io/api/",
            params={"q": f"{address}, Germany", "limit": 1},
            timeout=10,
        )
        if response.ok:
            features = response.json().get("features", [])
            if features:
                lon, lat = features[0]["geometry"]["coordinates"]
                print(f"Found coordinates for {address}: {lat}, {lon}")
                return lat, lon
        print(f"No coordinates found for {address}")
    except Exception as e:
        print(f"Geocoding error for {address}: {e}")
    return 0.0, 0.0


class RedisClient:
    def __init__(
        self,
        host="redis.example.com",
        password=None,  # set via environment or secret store
    ):
        password = password or os.environ.get("REDIS_PASSWORD")
        self.redis = redis.Redis(host=host, password=password, decode_responses=True)

    def store_data(self, client: str, stream: str, data: Dict[str, Any]) -> bool:
        try:
            formatted_data = {
                k: (
                    ""
                    if v is None
                    else (
                        json.dumps(v)
                        if isinstance(v, (dict, list))
                        else str(v).lower() if isinstance(v, bool) else v
                    )
                )
                for k, v in data.items()
            }
            key = f"{client}:{stream}:{formatted_data.get('id', '')}"

            if self.redis.hexists(key, "id"):
                print(f"Data for {key} already exists, skipping.")
                return False

            self.redis.hset(key, mapping=formatted_data)
            self.redis.sadd(f"{client}:{stream}", key)
            return True
        except Exception as e:
            print(f"Error storing data in Redis: {e}")
            return False


def sync_data(
    data_type: str, fetch_func, casavi_api: CasaviAPI, redis_client: RedisClient
):
    casavi_api.authenticate()
    success_count = 0
    page = 1

    while True:
        data = fetch_func(params={"page": page})
        data_list = data.get("list", [])

        # Break if no more data
        if not data_list:
            break

        for item in data_list:
            if data_type != "contacts" and "address" in item:
                print(
                    f"Geocoding {data_type[:-1]}: {item.get('address', item.get('name', ''))}"
                )
                lat, lon = geocode_address(item.get("address", item.get("name", "")))
                item.update({"latitude": lat, "longitude": lon})
            if redis_client.store_data("casavi", data_type, item):
                success_count += 1

        # Check if we've reached the last page
        if len(data_list) < 50:  # Assuming 50 is the page size
            break

        page += 1

    print(f"Synced {success_count} {data_type}")


def main():
    """
    Windmill entry point to sync Casavi data to Redis
    """
    casavi_credentials = wmill.get_resource("u/patricklenert/casavi")
    casavi_api = CasaviAPI(
        casavi_credentials["client_key"], casavi_credentials["client_secret"]
    )
    redis_client = RedisClient()

    try:
        sync_data("properties", casavi_api.get_properties, casavi_api, redis_client)
        sync_data("units", casavi_api.get_units, casavi_api, redis_client)
        sync_data("contacts", casavi_api.get_contacts, casavi_api, redis_client)
        return {"status": "success", "message": "Data synchronization completed"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
