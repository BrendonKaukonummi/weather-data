import logging
from pathlib import Path

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

FINNISH_MONTHS = {
    1: "Tammikuu",
    2: "Helmikuu",
    3: "Maaliskuu",
    4: "Huhtikuu",
    5: "Toukokuu",
    6: "Kesäkuu",
    7: "Heinäkuu",
    8: "Elokuu",
    9: "Syyskuu",
    10: "Lokakuu",
    11: "Marraskuu",
    12: "Joulukuu",
}

FINNISH_WEEKDAYS = {
    0: "Maanantai",
    1: "Tiistai",
    2: "Keskiviikko",
    3: "Torstai",
    4: "Perjantai",
    5: "Lauantai",
    6: "Sunnuntai",
}


def _season_fi(month: int) -> str:
    # Palauttaa vuodenajan suomeksi
    if month in (12, 1, 2):
        return "Talvi"
    if month in (3, 4, 5):
        return "Kevät"
    if month in (6, 7, 8):
        return "Kesä"
    return "Syksy"


def _time_of_day_fi(hour: int) -> str:
    # Palauttaa vuorokaudenajan suomeksi
    if 0 <= hour <= 5:
        return "Yö"
    if 6 <= hour <= 11:
        return "Aamu"
    if 12 <= hour <= 17:
        return "Päivä"
    return "Ilta"


def build_dim_station(silver_df: pd.DataFrame) -> pd.DataFrame:
    # Luo DimStation-dimension uniikeista asemista
    stations = (
        silver_df[["station_id", "station_name"]]
        .drop_duplicates(subset=["station_id"])
        .sort_values("station_id")
        .reset_index(drop=True)
    )
    stations.insert(0, "station_key", stations.index + 1)
    return stations[["station_key", "station_id", "station_name"]]


def build_dim_date(silver_df: pd.DataFrame) -> pd.DataFrame:
    # Luo DimDate-dimension kattaen koko havaintoaikavälin
    obs_ts = pd.to_datetime(silver_df["observation_timestamp"], utc=True)
    min_date = obs_ts.min().normalize().tz_localize(None)
    max_date = obs_ts.max().normalize().tz_localize(None)

    dates = pd.date_range(start=min_date, end=max_date, freq="D")
    dim_date = pd.DataFrame({"date": dates})

    dim_date["date_key"] = dim_date["date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["year"] = dim_date["date"].dt.year.astype(int)
    dim_date["quarter"] = dim_date["date"].dt.quarter.astype(int)
    dim_date["month"] = dim_date["date"].dt.month.astype(int)
    dim_date["month_name_fi"] = dim_date["month"].map(FINNISH_MONTHS)
    dim_date["day"] = dim_date["date"].dt.day.astype(int)
    dim_date["day_of_week"] = dim_date["date"].dt.dayofweek.astype(int) + 1  # 1=Ma..7=Su
    dim_date["weekday_name_fi"] = dim_date["date"].dt.dayofweek.map(FINNISH_WEEKDAYS)
    dim_date["is_weekend"] = dim_date["date"].dt.dayofweek >= 5
    dim_date["season_fi"] = dim_date["month"].map(_season_fi)
    dim_date["date"] = dim_date["date"].dt.date

    cols = [
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name_fi",
        "day",
        "day_of_week",
        "weekday_name_fi",
        "is_weekend",
        "season_fi",
    ]
    return dim_date[cols].reset_index(drop=True)


def build_dim_time() -> pd.DataFrame:
    # Luo 24 tuntia kattavan DimTime-dimension (UTC-tunnit)
    hours = list(range(24))
    dim_time = pd.DataFrame(
        {
            "time_key": [f"{h:02d}00" for h in hours],
            "hour_24": hours,
            "hour_label": [f"{h:02d}:00" for h in hours],
            "time_of_day_fi": [_time_of_day_fi(h) for h in hours],
            "is_business_hours": [8 <= h <= 16 for h in hours],
        }
    )
    return dim_time


def build_fact_weather_observation(
    silver_df: pd.DataFrame,
    dim_station: pd.DataFrame,
) -> pd.DataFrame:
    # Liittää avaimet ja muodostaa FactWeatherObservation-taulun
    df = silver_df.copy()
    obs_ts = pd.to_datetime(df["observation_timestamp"], utc=True)

    df = df.merge(
        dim_station[["station_key", "station_id"]],
        on="station_id",
        how="left",
    )

    if df["station_key"].isna().any():
        raise ValueError("Joillekin riveille ei löytynyt station_key-avainta DimStationista.")

    df["station_key"] = df["station_key"].astype(int)
    df["date_key"] = obs_ts.dt.strftime("%Y%m%d").astype(int)
    df["time_key"] = obs_ts.dt.strftime("%H00")

    fact_cols = [
        "station_key",
        "date_key",
        "time_key",
        "observation_timestamp",
        "temperature_c",
        "precipitation_mm",
        "wind_speed_ms",
        "relative_humidity_pct",
        "is_valid_observation",
    ]

    fact_df = (
        df[fact_cols]
        .sort_values(["date_key", "time_key", "station_key"])
        .reset_index(drop=True)
    )
    return fact_df


def write_gold_tables(
    gold_root: Path,
    dim_station: pd.DataFrame,
    dim_date: pd.DataFrame,
    dim_time: pd.DataFrame,
    fact_weather: pd.DataFrame,
) -> None:
    # Tallentaa kaikki Gold-tason taulut Parquet-muotoon
    tables = {
        "dim_station": dim_station,
        "dim_date": dim_date,
        "dim_time": dim_time,
        "fact_weather_observation": fact_weather,
    }

    for table_name, table_df in tables.items():
        out_dir = gold_root / table_name
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{table_name}.parquet"
        table_df.to_parquet(out_path, index=False, engine="pyarrow")
        logger.info("Tallennettu %s (%d riviä) -> %s", table_name, len(table_df), out_path)


def run_gold_transformation(
    silver_path: str = "data/silver/weather_hourly/weather_hourly.parquet",
    gold_dir: str = "data/gold",
) -> None:
    # Ajaa Silver -> Gold -tähtiskeeman muodostuksen 
    source_file = Path(silver_path)
    if not source_file.exists():
        raise FileNotFoundError(f"Silver-tiedostoa ei löytynyt: {source_file}")

    silver_df = pd.read_parquet(source_file, engine="pyarrow")
    if silver_df.empty:
        logger.warning("Silver-taulu on tyhjä, Gold-ajo ohitetaan.")
        return

    dim_station = build_dim_station(silver_df)
    dim_date = build_dim_date(silver_df)
    dim_time = build_dim_time()
    fact_weather = build_fact_weather_observation(silver_df, dim_station)

    write_gold_tables(
        gold_root=Path(gold_dir),
        dim_station=dim_station,
        dim_date=dim_date,
        dim_time=dim_time,
        fact_weather=fact_weather,
    )


if __name__ == "__main__":
    run_gold_transformation()