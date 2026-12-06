from datetime import datetime, timezone
import json

import pandas as pd
import pytest

from ingest_open_meteo_bronze import write_bronze_record
from transform_bronze_to_silver import (
    clean_and_deduplicate_silver,
    flatten_bronze_records,
)
from transform_silver_to_gold import (
    build_dim_date,
    build_dim_station,
    build_dim_time,
    build_fact_weather_observation,
)


def _sample_bronze_payload(temps: list[float | None], times: list[str]) -> dict:
    """Luo minimaalisen Open-Meteo-vastauksen testeille."""
    n = len(times)
    return {
        "hourly": {
            "time": times,
            "temperature_2m": temps,
            "precipitation": [0.0] * n,
            "wind_speed_10m": [3.5] * n,
            "relative_humidity_2m": [80.0] * n,
        }
    }


def test_write_bronze_record_creates_partitioned_json(tmp_path):
    station = {"station_id": "tampere", "name": "Tampere", "lat": 61.5, "lon": 23.7}
    ingested_at = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    payload = _sample_bronze_payload([1.5], ["2026-12-02T09:00"])

    out_path = write_bronze_record(
        bronze_root=tmp_path,
        station=station,
        raw_payload=payload,
        ingested_at=ingested_at,
    )

    assert out_path.exists()
    assert "ingest_date=2026-12-02" in str(out_path)

    saved = json.loads(out_path.read_text(encoding="utf-8"))
    assert saved["metadata"]["station_id"] == "tampere"
    assert saved["raw_payload"] == payload


def test_silver_deduplicates_by_latest_ingested_at_and_flags_invalid(tmp_path):
    station = {"station_id": "helsinki", "name": "Helsinki", "lat": 60.1, "lon": 24.9}
    times = ["2026-12-02T08:00", "2026-12-02T09:00"]

    # Vanhempi ajo
    write_bronze_record(
        tmp_path,
        station,
        _sample_bronze_payload([2.0, -999.0], times),
        datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc),
    )
    # Tuoreempi ajo päivittää klo 08:00 lämpötilan
    write_bronze_record(
        tmp_path,
        station,
        _sample_bronze_payload([2.5, -999.0], times),
        datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc),
    )

    raw_df = flatten_bronze_records(tmp_path)
    silver_df = clean_and_deduplicate_silver(raw_df)

    # Deduplikointi jättää 2 riviä (klo 08:00 ja 09:00)
    assert len(silver_df) == 2

    row_08 = silver_df.iloc[0]
    assert row_08["temperature_c"] == pytest.approx(2.5)
    assert bool(row_08["is_valid_observation"]) is True

    # Mahdoton arvo (-999.0) nollataan ja merkitään virheelliseksi
    row_09 = silver_df.iloc[1]
    assert pd.isna(row_09["temperature_c"])
    assert bool(row_09["is_valid_observation"]) is False


def test_gold_star_schema_keys_and_dimensions():
    silver_df = pd.DataFrame(
        {
            "station_id": ["oulu", "tampere"],
            "station_name": ["Oulu", "Tampere"],
            "observation_timestamp": pd.to_datetime(
                ["2026-12-01T06:00:00Z", "2026-12-02T18:00:00Z"], utc=True
            ),
            "temperature_c": [-4.2, 1.1],
            "precipitation_mm": [0.0, 0.5],
            "wind_speed_ms": [4.0, 3.2],
            "relative_humidity_pct": [85.0, 90.0],
            "is_valid_observation": [True, True],
        }
    )

    dim_station = build_dim_station(silver_df)
    dim_date = build_dim_date(silver_df)
    dim_time = build_dim_time()
    fact = build_fact_weather_observation(silver_df, dim_station)

    assert list(dim_station["station_key"]) == [1, 2]
    assert list(dim_date["date_key"]) == [20261201, 20261202]
    assert len(dim_time) == 24
    assert fact["station_key"].isna().sum() == 0
    assert set(fact["time_key"]) == {"0600", "1800"}