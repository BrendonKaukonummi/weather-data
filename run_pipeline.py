import argparse
from datetime import datetime, timezone
import logging
from pathlib import Path
import sys
import time
from typing import Callable

from ingest_open_meteo_bronze import run_bronze_ingestion
from transform_bronze_to_silver import run_silver_transformation
from transform_silver_to_gold import run_gold_transformation

logger = logging.getLogger("weather_pipeline")


def configure_logging(log_file: Path | None = None) -> None:
    # Määrittää konsoli- ja valinnaisen tiedostolokituksen
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s - %(message)s"
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)


def run_step(step_name: str, func: Callable[[], None]) -> float:
    # Ajaa yksittäisen putkivaiheen ja palauttaa keston sekunteina
    start = time.perf_counter()
    logger.info("Vaihe alkaa: %s", step_name)
    try:
        func()
    except Exception as exc:
        elapsed = time.perf_counter() - start
        logger.exception(
            "Vaihe epäonnistui: %s (kesto %.2f s) - %s",
            step_name,
            elapsed,
            exc,
        )
        raise
    elapsed = time.perf_counter() - start
    logger.info("Vaihe valmis: %s (kesto %.2f s)", step_name, elapsed)
    return elapsed


def run_pipeline(
    bronze_dir: str = "data/bronze",
    silver_dir: str = "data/silver",
    gold_dir: str = "data/gold",
    log_file: Path | None = None,
) -> int:
    #Ajaa koko Medallion-putken peräkkäin
    configure_logging(log_file=log_file)
    run_started_at = datetime.now(timezone.utc)
    pipeline_start = time.perf_counter()

    logger.info("Dataputki käynnistetty (UTC: %s)", run_started_at.isoformat())

    steps: list[tuple[str, Callable[[], None]]] = [
        ("Bronze (Open-Meteo ingest)", lambda: run_bronze_ingestion(bronze_dir=bronze_dir)),
        (
            "Silver (flatten, clean, deduplicate)",
            lambda: run_silver_transformation(bronze_dir=bronze_dir, silver_dir=silver_dir),
        ),
        (
            "Gold (Star Schema build)",
            lambda: run_gold_transformation(
                silver_path=str(Path(silver_dir) / "weather_hourly" / "weather_hourly.parquet"),
                gold_dir=gold_dir,
            ),
        ),
    ]

    try:
        for step_name, step_func in steps:
            run_step(step_name, step_func)
    except Exception:
        total_elapsed = time.perf_counter() - pipeline_start
        logger.error("Dataputki keskeytyi virheeseen (kokonaiskesto %.2f s).", total_elapsed)
        return 1

    total_elapsed = time.perf_counter() - pipeline_start
    logger.info("Dataputki suoritettu onnistuneesti (kokonaiskesto %.2f s).", total_elapsed)
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ajaa Open-Meteo Bronze -> Silver -> Gold -dataputken."
    )
    parser.add_argument("--bronze-dir", default="data/bronze", help="Bronze-kansion polku")
    parser.add_argument("--silver-dir", default="data/silver", help="Silver-kansion polku")
    parser.add_argument("--gold-dir", default="data/gold", help="Gold-kansion polku")
    parser.add_argument(
        "--log-file",
        type=Path,
        default=None,
        help="Valinnainen lokitiedoston polku (esim. logs/pipeline.log)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sys.exit(
        run_pipeline(
            bronze_dir=args.bronze_dir,
            silver_dir=args.silver_dir,
            gold_dir=args.gold_dir,
            log_file=args.log_file,
        )
    )