import os
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

WB_SCHEMA = pa.schema([
    ("country_id", pa.string()),
    ("country_name", pa.string()),
    ("indicator_id", pa.string()),
    ("year", pa.int32()),
    ("value", pa.float64()),
    ("ingestion_date", pa.string()),
])


def deduplicate_records(records: list[dict]) -> list[dict]:
    """Conserva el último registro por clave natural (country_id, indicator_id, year)."""
    unique: dict[tuple, dict] = {}
    for row in records:
        key = (row["country_id"], row["indicator_id"], row["year"])
        unique[key] = row
    return list(unique.values())


def write_parquet_partition(
    records: list[dict],
    base_dir: Path,
    ingestion_date: str,
    filename: str = "data.parquet",
) -> Path:
    partition_dir = base_dir / f"ingestion_date={ingestion_date}"
    partition_dir.mkdir(parents=True, exist_ok=True)

    final_path = partition_dir / filename
    tmp_path = partition_dir / f"{filename}.tmp"

    clean_records = deduplicate_records(records)
    table = pa.Table.from_pylist(clean_records, schema=WB_SCHEMA)

    # 1. Escribir en archivo temporal
    pq.write_table(table, tmp_path, compression="snappy")
    # 2. Reemplazo atómico (si existía, lo sobrescribe limpio; no deja basura .tmp)
    os.replace(tmp_path, final_path)

    return final_path

def test_write_parquet_is_idempotent_and_deduplicates(tmp_path):
    row = {
        "country_id": "PE",
        "country_name": "Peru",
        "indicator_id": "NY.GDP.MKTP.CD",
        "year": 2023,
        "value": 267603248441.5,
        "ingestion_date": "2026-12-29",
    }
    # Enviamos el mismo registro dos veces
    sample_with_dup = [row, row]

    # Corremos la función dos veces sobre la misma partición
    out1 = write_parquet_partition(sample_with_dup, tmp_path, ingestion_date="2026-12-29")
    out2 = write_parquet_partition(sample_with_dup, tmp_path, ingestion_date="2026-12-29")

    assert out1 == out2
    assert not out1.with_suffix(".parquet.tmp").exists()

    table = pq.read_table(out2)
    assert table.num_rows == 1