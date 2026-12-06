from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

STATIONS = [
    {"station_id": "tampere", "name": "Tampere", "lat": 61.4978, "lon": 23.7610},
    {"station_id": "helsinki", "name": "Helsinki", "lat": 60.1699, "lon": 24.9384},
    {"station_id": "oulu", "name": "Oulu", "lat": 65.0121, "lon": 25.4651},
]

HOURLY_VARIABLES = [
    "temperature_2m",
    "precipitation",
    "wind_speed_10m",
    "relative_humidity_2m",
]


def fetch_weather_payload(
    lat: float,
    lon: float,
    hourly_vars: list[str],
    past_days: int = 3,
    forecast_days: int = 1,
    timeout: int = 15,
) -> dict[str, Any]:
    # Hakee säädatan Open-Meteo API:sta ilman muokkauksia
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": ",".join(hourly_vars),
        "past_days": past_days,
        "forecast_days": forecast_days,
        "timezone": "UTC",
    }
    response = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()


def write_bronze_record(
    bronze_root: Path,
    station: dict[str, Any],
    raw_payload: dict[str, Any],
    ingested_at: datetime,
) -> Path:
    # Tallentaa raakavastauksen ja ajon metatiedot Bronze-kansioon 
    ingest_date = ingested_at.strftime("%Y-%m-%d")
    timestamp_slug = ingested_at.strftime("%Y%m%dT%H%M%SZ")

    output_dir = bronze_root / "weather" / f"ingest_date={ingest_date}"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / f"{station['station_id']}_{timestamp_slug}.json"

    envelope = {
        "metadata": {
            "ingested_at": ingested_at.isoformat(),
            "source_endpoint": OPEN_METEO_URL,
            "station_id": station["station_id"],
            "station_name": station["name"],
            "requested_lat": station["lat"],
            "requested_lon": station["lon"],
        },
        "raw_payload": raw_payload,
    }

    output_path.write_text(
        json.dumps(envelope, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return output_path


def run_bronze_ingestion(bronze_dir: str = "data/bronze") -> None:
    # Ajaa Bronze-kerroksen haun kaikille määritellyille asemille
    ingested_at = datetime.now(timezone.utc)
    bronze_root = Path(bronze_dir)
    failures: list[str] = []

    for station in STATIONS:
        try:
            logger.info("Haetaan säädataa asemalle %s...", station["name"])
            payload = fetch_weather_payload(
                lat=station["lat"],
                lon=station["lon"],
                hourly_vars=HOURLY_VARIABLES,
            )
            saved_path = write_bronze_record(
                bronze_root=bronze_root,
                station=station,
                raw_payload=payload,
                ingested_at=ingested_at,
            )
            logger.info("Tallennettu Bronze-kerrokseen: %s", saved_path)
        except requests.RequestException as exc:
            logger.error("API-virhe asemalla %s: %s", station["name"], exc)
            failures.append(station["station_id"])
        except OSError as exc:
            logger.error("Tiedostovirhe asemalla %s: %s", station["name"], exc)
            failures.append(station["station_id"])

    if failures:
        raise RuntimeError(f"Bronze-ajo epäonnistui asemilla: {', '.join(failures)}")


if __name__ == "__main__":
    run_bronze_ingestion()