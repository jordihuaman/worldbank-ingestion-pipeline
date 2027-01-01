import json
import logging
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path
import requests

from src.config import settings
from src.http_client import fetch_with_retry
from src.storage import write_parquet_partition
from src.validation import validate_records

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("ingest_api")


def write_json_atomic(data: dict | list, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)


def fetch_world_bank_gdp(country: str = "PER", indicator: str = "NY.GDP.MKTP.CD") -> list[dict]:
    url = f"{settings.api_base_url}/country/{country}/indicator/{indicator}"
    page = 1
    total_pages = 1
    raw_items: list[dict] = []

    with requests.Session() as session:
        while page <= total_pages:
            params = {"format": "json", "per_page": 50, "page": page}
            resp = fetch_with_retry(session, url, params=params)
            payload = resp.json()

            metadata, records = payload[0], payload[1]
            total_pages = metadata["pages"]
            raw_items.extend(records)
            logger.info("Descargada página %s/%s (%s registros)", page, total_pages, len(records))
            page += 1

    return raw_items


def run_ingestion(ingestion_date: str | None = None) -> None:
    ing_date = ingestion_date or date.today().isoformat()
    logger.info("Iniciando ingesta para ingestion_date=%s", ing_date)

    # 1. Descargar de la API
    raw_items = fetch_world_bank_gdp()

    # 2. Guardar JSON crudo (idempotente y atómico)
    raw_path = Path("data/raw") / f"ingestion_date={ing_date}" / "world_bank_per.json"
    write_json_atomic(raw_items, raw_path)
    logger.info("JSON crudo guardado en %s", raw_path)

    # 3. Transformar al esquema plano
    mapped = [
        {
            "country_id": item["country"]["id"],
            "country_name": item["country"]["value"],
            "indicator_id": item["indicator"]["id"],
            "year": item["date"],
            "value": item["value"],
            "ingestion_date": ing_date,
        }
        for item in raw_items
    ]

    # 4. Validar con Pydantic + reglas de lote
    validated = validate_records(mapped, max_null_ratio=0.5)
    logger.info("Validación exitosa: %s registros válidos", len(validated))

    # 5. Guardar Parquet particionado e idempotente
    parquet_path = write_parquet_partition(
        records=validated,
        base_dir=Path("data/parquet"),
        ingestion_date=ing_date,
        filename="world_bank_per.parquet",
    )
    logger.info("Parquet guardado en %s", parquet_path)

    # 6. Guardar manifest.json (observabilidad)
    manifest = {
        "pipeline": "world_bank_gdp",
        "ingestion_date": ing_date,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "raw_records": len(raw_items),
        "validated_records": len(validated),
        "raw_path": str(raw_path),
        "parquet_path": str(parquet_path),
        "status": "success",
    }
    manifest_path = Path("data/manifests") / f"manifest_{ing_date}.json"
    write_json_atomic(manifest, manifest_path)
    logger.info("Manifest guardado en %s", manifest_path)


if __name__ == "__main__":
    run_ingestion()