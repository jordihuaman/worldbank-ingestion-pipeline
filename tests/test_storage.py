import pyarrow.parquet as pq
from src.storage import write_parquet_partition


def test_write_parquet_partition(tmp_path):
    sample = [
        {
            "country_id": "PE",
            "country_name": "Peru",
            "indicator_id": "NY.GDP.MKTP.CD",
            "year": 2023,
            "value": 267603248441.5,
            "ingestion_date": "2026-12-29",
        },
        {
            "country_id": "PE",
            "country_name": "Peru",
            "indicator_id": "NY.GDP.MKTP.CD",
            "year": 2022,
            "value": None,
            "ingestion_date": "2026-12-29",
        },
    ]

    out = write_parquet_partition(sample, tmp_path, ingestion_date="2026-12-29")

    assert out.exists()
    assert out.parent.name == "ingestion_date=2026-12-29"

    table = pq.read_table(out)
    assert table.num_rows == 2
    assert table.schema.field("year").type == "int32"
    assert table.schema.field("value").type == "double"