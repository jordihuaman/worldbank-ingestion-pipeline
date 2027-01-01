import logging
import psycopg

logger = logging.getLogger(__name__)

DDL_RAW_TABLE = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.world_bank_gdp (
    country_id     TEXT NOT NULL,
    country_name   TEXT NOT NULL,
    indicator_id   TEXT NOT NULL,
    year           INT NOT NULL,
    value          DOUBLE PRECISION,
    ingestion_date DATE NOT NULL,
    PRIMARY KEY (country_id, indicator_id, year)
);
"""

UPSERT_SQL = """
INSERT INTO raw.world_bank_gdp (
    country_id, country_name, indicator_id, year, value, ingestion_date
)
SELECT
    country_id, country_name, indicator_id, year, value, ingestion_date
FROM stg_world_bank_gdp
ON CONFLICT (country_id, indicator_id, year)
DO UPDATE SET
    country_name   = EXCLUDED.country_name,
    value          = EXCLUDED.value,
    ingestion_date = EXCLUDED.ingestion_date;
"""


def load_records_to_postgres(dsn: str, records: list[dict]) -> int:
    if not records:
        return 0

    with psycopg.connect(dsn) as conn:
        # Todo dentro de una sola transacción atómica
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(DDL_RAW_TABLE)

                # 1. Tabla staging temporal (se borra sola al terminar la transacción)
                cur.execute(
                    "CREATE TEMP TABLE stg_world_bank_gdp "
                    "(LIKE raw.world_bank_gdp) ON COMMIT DROP;"
                )

                # 2. Carga masiva con COPY hacia staging
                copy_sql = (
                    "COPY stg_world_bank_gdp "
                    "(country_id, country_name, indicator_id, year, value, ingestion_date) "
                    "FROM STDIN"
                )
                with cur.copy(copy_sql) as copy:
                    for r in records:
                        copy.write_row((
                            r["country_id"],
                            r["country_name"],
                            r["indicator_id"],
                            r["year"],
                            r["value"],
                            r["ingestion_date"],
                        ))

                # 3. Upsert idempotente de staging -> tabla final
                cur.execute(UPSERT_SQL)
                affected = cur.rowcount

    logger.info("Cargadas %s filas en raw.world_bank_gdp", affected)
    return affected