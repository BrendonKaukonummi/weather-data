from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def flatten_bronze_records(bronze_root: Path) -> pd.DataFrame:
    # Lukee Bronze-JSON-tiedostot ja purkaa tuntikohtaiset havainnot riveiksi
    files = sorted(bronze_root.glob("weather/ingest_date=*/**/*.json"))
    if not files:
        logger.warning("Bronze-tiedostoja ei löytynyt polusta: %s", bronze_root)
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []

    for file_path in files:
        try:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.error("Virhe luettaessa tiedostoa %s: %s", file_path, exc)
            continue

        meta = payload.get("metadata", {})
        raw = payload.get("raw_payload", {})
        hourly = raw.get("hourly", {})

        times = hourly.get("time", [])
        if not times:
            logger.warning("Tyhjä 'hourly.time'-lista tiedostossa %s", file_path)
            continue

        temps = hourly.get("temperature_2m", [None] * len(times))
        precip = hourly.get("precipitation", [None] * len(times))
        wind = hourly.get("wind_speed_10m", [None] * len(times))
        humidity = hourly.get("relative_humidity_2m", [None] * len(times))

        station_id = meta.get("station_id")
        station_name = meta.get("station_name")
        ingested_at = meta.get("ingested_at")
        source_endpoint = meta.get("source_endpoint")

        for idx, obs_time in enumerate(times):
            rows.append(
                {
                    "station_id": station_id,
                    "station_name": station_name,
                    "observation_timestamp": obs_time,
                    "temperature_c": temps[idx] if idx < len(temps) else None,
                    "precipitation_mm": precip[idx] if idx < len(precip) else None,
                    "wind_speed_ms": wind[idx] if idx < len(wind) else None,
                    "relative_humidity_pct": humidity[idx] if idx < len(humidity) else None,
                    "ingested_at": ingested_at,
                    "source_endpoint": source_endpoint,
                    "source_file": str(file_path),
                }
            )

    logger.info("Purettiin yhteensä %d raakariviä %d tiedostosta.", len(rows), len(files))
    return pd.DataFrame(rows)


def clean_and_deduplicate_silver(df: pd.DataFrame) -> pd.DataFrame:
    # Siivoaa tietotyypit, validoi rajat ja deduplikoi tuoreimman haun mukaan
    if df.empty:
        return df

    cleaned = df.copy()

    # Aikaleimat UTC-muotoon
    cleaned["observation_timestamp"] = pd.to_datetime(
        cleaned["observation_timestamp"], utc=True, errors="coerce"
    )
    cleaned["ingested_at"] = pd.to_datetime(
        cleaned["ingested_at"], utc=True, errors="coerce"
    )

    # Numeeriset kentät
    numeric_cols = [
        "temperature_c",
        "precipitation_mm",
        "wind_speed_ms",
        "relative_humidity_pct",
    ]
    for col in numeric_cols:
        cleaned[col] = pd.to_numeric(cleaned[col], errors="coerce")

    # Pakolliset avaimet pois, jos puuttuvat
    cleaned = cleaned.dropna(
        subset=["station_id", "observation_timestamp", "ingested_at"]
    )
    cleaned["station_id"] = cleaned["station_id"].astype(str).str.strip().str.lower()
    cleaned["station_name"] = cleaned["station_name"].astype(str).str.strip()

    # Epäloogisten tai virheellisten arvojen käsittely (merkintä + nullaus tarvittaessa)
    valid_temp = cleaned["temperature_c"].between(-80.0, 60.0) | cleaned["temperature_c"].isna()
    valid_precip = (cleaned["precipitation_mm"] >= 0.0) | cleaned["precipitation_mm"].isna()
    valid_wind = (cleaned["wind_speed_ms"] >= 0.0) | cleaned["wind_speed_ms"].isna()
    valid_humidity = (
        cleaned["relative_humidity_pct"].between(0.0, 100.0)
        | cleaned["relative_humidity_pct"].isna()
    )

    cleaned["is_valid_observation"] = (
        valid_temp & valid_precip & valid_wind & valid_humidity
    )

    # Nollataan selvästi fyysisesti mahdottomat mittausarvot säilyttäen rivi ja lippu
    cleaned.loc[~valid_temp, "temperature_c"] = None
    cleaned.loc[~valid_precip, "precipitation_mm"] = None
    cleaned.loc[~valid_wind, "wind_speed_ms"] = None
    cleaned.loc[~valid_humidity, "relative_humidity_pct"] = None

    # Deduplikointi: säilytetään tuorein ingested_at per (station_id, observation_timestamp)
    cleaned = cleaned.sort_values(by="ingested_at", ascending=False)
    cleaned = cleaned.drop_duplicates(
        subset=["station_id", "observation_timestamp"], keep="first"
    )

    # Lisätään hyödyllisiä partitio- ja auditointikenttiä
    cleaned["observation_date"] = cleaned["observation_timestamp"].dt.date
    cleaned["processed_at"] = datetime.now(timezone.utc)

    ordered_cols = [
        "station_id",
        "station_name",
        "observation_timestamp",
        "observation_date",
        "temperature_c",
        "precipitation_mm",
        "wind_speed_ms",
        "relative_humidity_pct",
        "is_valid_observation",
        "ingested_at",
        "processed_at",
        "source_endpoint",
    ]
    cleaned = cleaned[ordered_cols].sort_values(
        by=["observation_timestamp", "station_id"]
    ).reset_index(drop=True)

    logger.info("Silver-rivien määrä deduplikoinnin jälkeen: %d", len(cleaned))
    return cleaned


def write_silver_parquet(df: pd.DataFrame, silver_dir: str = "data/silver") -> Path:
    # Tallentaa Silver-datan Parquet-muotoon partitioituna havaintopäivän mukaan
    silver_root = Path(silver_dir) / "weather_hourly"
    silver_root.mkdir(parents=True, exist_ok=True)

    output_path = silver_root / "weather_hourly.parquet"
    df.to_parquet(output_path, index=False, engine="pyarrow")
    logger.info("Tallennettu Silver-taulu: %s", output_path)
    return output_path


def run_silver_transformation(
    bronze_dir: str = "data/bronze",
    silver_dir: str = "data/silver",
) -> None:
    # Ajaa Bronze -> Silver -muunnoksen
    raw_df = flatten_bronze_records(Path(bronze_dir))
    if raw_df.empty:
        logger.info("Ei uutta Silver-dataa kirjoitettavaksi.")
        return

    silver_df = clean_and_deduplicate_silver(raw_df)
    write_silver_parquet(silver_df, silver_dir=silver_dir)


if __name__ == "__main__":
    run_silver_transformation()