import logging
import os
import sys
from datetime import date
from pathlib import Path
from dotenv import load_dotenv
import pyarrow.parquet as pq

from src.loader import load_records_to_postgres

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("load_raw")


def run_load(ingestion_date: str | None = None) -> None:
    load_dotenv()
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise ValueError("Falta la variable de entorno DATABASE_URL en .env")

    ing_date = ingestion_date or date.today().isoformat()
    parquet_path = Path("data/parquet") / f"ingestion_date={ing_date}" / "world_bank_per.parquet"

    if not parquet_path.exists():
        raise FileNotFoundError(f"No existe el archivo Parquet: {parquet_path}")

    logger.info("Leyendo %s", parquet_path)
    table = pq.read_table(parquet_path)
    records = table.to_pylist()

    affected = load_records_to_postgres(dsn, records)
    logger.info("Carga completada. Filas procesadas en Postgres: %s", affected)


if __name__ == "__main__":
    run_load()