import asyncio
import logging
from typing import Any, Callable, Tuple

import requests
from prisma import Prisma
from casavi import CasaviAPI
import wmill

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def geocode_address(address: str) -> Tuple[float, float]:
    """Geocode an address to latitude and longitude using the Photon API."""
    try:
        response = requests.get(
            "https://photon.komoot.io/api/",
            params={"q": f"{address}, Germany", "limit": 1},
            timeout=10,
        )
        response.raise_for_status()
        features = response.json().get("features", [])
        if features:
            lon, lat = features[0]["geometry"]["coordinates"]
            return lat, lon
    except (requests.RequestException, KeyError, ValueError) as e:
        logger.warning(f"Geocoding failed for address '{address}': {e}")
    return 0.0, 0.0


async def sync_data(
    db: Prisma,
    data_type: str,
    fetch_func: Callable[..., Any],
    casavi_api: CasaviAPI,
    page_size: int = 50,
) -> None:
    """Synchronize data from the Casavi API into the database.

    Args:
        db: Prisma database instance.
        data_type: A string key corresponding to the type of data (e.g. 'property', 'unit', 'contact').
        fetch_func: A callable that fetches the data from the Casavi API.
        casavi_api: An instance of the CasaviAPI client.
        page_size: The number of items to fetch per page.
    """
    page = 1
    while True:
        data_page = fetch_func(params={"page": page}).get("list", [])
        if not data_page:
            break

        for item in data_page:
            if "address" in item and data_type != "contact":
                item["latitude"], item["longitude"] = geocode_address(item["address"])

            # Upsert (create or update) the item in the database
            await getattr(db, data_type).upsert(
                where={"id": item["id"]},
                data={"create": item, "update": item},
            )

        if len(data_page) < page_size:
            break
        page += 1


async def main() -> dict:
    db = Prisma()
    await db.connect()

    casavi_api = CasaviAPI(wmill.get_resource("u/patricklenert/casavi"))

    # Map the data types to their corresponding fetch functions
    fetch_mapping = {
        "property": casavi_api.get_properties,
        "unit": casavi_api.get_units,
        "contact": casavi_api.get_contacts,
    }

    try:
        for data_type, fetch_func in fetch_mapping.items():
            logger.info(f"Syncing {data_type} data...")
            await sync_data(db, data_type, fetch_func, casavi_api)
        return {"status": "success"}
    except Exception as e:
        logger.error(f"An error occurred during synchronization: {e}")
        return {"status": "error", "message": str(e)}
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
