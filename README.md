# Ingesta Python — World Bank GDP

Pipeline de ingesta de datos en Python que descarga indicadores del **World Bank API**, los valida, los almacena en **Parquet** particionado por fecha y finalmente los carga de forma idempotente en **PostgreSQL**.

Actualmente ingesta el indicador `NY.GDP.MKTP.CD` (PIB, en USD corrientes) para `PER` (Perú).

## Flujo del pipeline

```
ingest_api.py  →  src/http_client.py  →  src/validation.py  →  src/storage.py
   (descarga)      (reintentos HTTP)      (Pydantic + calidad)   (Parquet particionado)
                                                                          │
                                                                          ▼
load_raw.py  ←  data/parquet/ingestion_date=YYYY-MM-DD/world_bank_per.parquet
   │
   ▼
src/loader.py  →  PostgreSQL (raw.world_bank_gdp, upsert idempotente)
```

1. **Descarga**: `ingest_api.py` consulta la API del World Bank paginando resultados (50 registros por página).
2. **Reintentos**: `src/http_client.py` reintenta ante errores de red y códigos `429/500/502/503/504` con backoff exponencial + jitter y respeto de `Retry-After`.
3. **JSON crudo**: se guarda el JSON original de forma atómica en `data/raw/ingestion_date=YYYY-MM-DD/world_bank_per.json`.
4. **Validación**: `src/validation.py` valida cada registro con Pydantic y aplica reglas de lote (el lote no puede estar vacío y la proporción de nulos en `value` no puede superar el 50 %).
5. **Parquet**: `src/storage.py` deduplica por clave natural `(country_id, indicator_id, year)`, y escribe el Parquet de forma atómica (archivo `.tmp` + `os.replace`) en `data/parquet/ingestion_date=YYYY-MM-DD/world_bank_per.parquet`.
6. **Manifest**: se guarda `data/manifests/manifest_YYYY-MM-DD.json` con métricas de la ejecución para observabilidad.
7. **Carga a Postgres**: `load_raw.py` lee el Parquet y `src/loader.py` lo carga en una sola transacción usando tabla temporal + `COPY` + `UPSERT` sobre `raw.world_bank_gdp`.

## Estructura del proyecto

```
ingesta-python/
├── ingest_api.py          # Punto de entrada: descarga, validación, Parquet y manifest
├── load_raw.py            # Punto de entrada: carga el Parquet en PostgreSQL
├── docker-compose.yaml    # PostgreSQL 16 para desarrollo local
├── requirements.txt       # Dependencias
├── .env.example           # Variables de entorno de ejemplo
├── src/
│   ├── config.py          # Settings (URL de API, timeouts, reintentos)
│   ├── http_client.py     # Cliente HTTP con reintentos
│   ├── exceptions.py      # Excepciones del pipeline
│   ├── validation.py      # Validación con Pydantic y reglas de calidad
│   ├── storage.py         # Deduplicación y escritura Parquet atómica
│   └── loader.py          # Carga idempotente a PostgreSQL
├── tests/                 # Tests con pytest
└── data/                  # Salidas generadas (raw, parquet, manifests)
```

## Requisitos

- Python 3.12+
- Docker (opcional, para levantar PostgreSQL localmente)

## Configuración

```bash
# Crear entorno virtual e instalar dependencias
python -m venv .venv
.venv\Scripts\activate          # Windows
# source .venv/bin/activate     # Linux/macOS
pip install -r requirements.txt

# Variables de entorno
copy .env.example .env          # Windows
# cp .env.example .env          # Linux/macOS
```

Variables de entorno:

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `API_BASE_URL` | `https://api.worldbank.org/v2` | URL base de la API del World Bank |
| `DATABASE_URL` | — | DSN de PostgreSQL (usado por `load_raw.py`) |
| `HTTP_TIMEOUT_CONNECT` | `5` | Timeout de conexión HTTP (segundos) |
| `HTTP_TIMEOUT_READ` | `15` | Timeout de lectura HTTP (segundos) |
| `HTTP_MAX_RETRIES` | `3` | Número máximo de reintentos HTTP |

## Uso

### 1. Levantar PostgreSQL (opcional para desarrollo local)

```bash
docker compose up -d
```

Esto expone PostgreSQL en `localhost:5436` con base `ingesta_db`, usuario `ingesta_user` y contraseña `ingesta_password` (ver `docker-compose.yaml`).

### 2. Ejecutar la ingesta

```bash
python ingest_api.py
```

Genera:
- `data/raw/ingestion_date=YYYY-MM-DD/world_bank_per.json`
- `data/parquet/ingestion_date=YYYY-MM-DD/world_bank_per.parquet`
- `data/manifests/manifest_YYYY-MM-DD.json`

La fecha de partición por defecto es la fecha actual (`date.today()`). Para ejecutar con una fecha concreta, en Python:

```python
from ingest_api import run_ingestion
run_ingestion(ingestion_date="2026-12-30")
```

### 3. Cargar a PostgreSQL

```bash
python load_raw.py
```

Lee el Parquet de la fecha actual y hace upsert en `raw.world_bank_gdp`. También admite fecha explícita:

```python
from load_raw import run_load
run_load(ingestion_date="2026-12-30")
```

## Modelo de datos

Esquema lógico de los registros (columnas del Parquet y de la tabla destino):

| Columna | Tipo Parquet | Tipo PostgreSQL | Descripción |
|---|---|---|---|
| `country_id` | string | TEXT | Código ISO del país (p. ej. `PER`) |
| `country_name` | string | TEXT | Nombre del país |
| `indicator_id` | string | TEXT | Código del indicador (p. ej. `NY.GDP.MKTP.CD`) |
| `year` | int32 | INT | Año del dato |
| `value` | double | DOUBLE PRECISION | Valor (puede ser nulo) |
| `ingestion_date` | string | DATE | Fecha de ingesta |

Clave primaria / natural: `(country_id, indicator_id, year)`.

## Calidad y garantías

- **Reintentos HTTP** ante errores transitorios (`429`, `5xx`, timeouts, errores de conexión).
- **Validación estricta**: `country_id` (mín. 2 caracteres), `country_name` no vacío, `year` entre 1900 y 2100, fecha de ingesta de al menos 10 caracteres.
- **Regla de lote**: falla si el lote está vacío o si más del 50 % de los `value` son nulos.
- **Idempotencia**: deduplicación por clave natural y escritura atómica en Parquet; `UPSERT` en PostgreSQL.
- **Atomicidad en Postgres**: DDL + staging + `COPY` + upsert dentro de una única transacción.
- **Observabilidad**: logs estructurados y manifest por ejecución con conteos y rutas.

## Tests

```bash
pytest
```

Tests disponibles:
- `tests/test_http_client.py`: reintento ante `429` y éxito posterior.
- `tests/test_storage.py`: escritura Parquet particionada y tipos de esquema.

> Nota: `src/storage.py` contiene además una función de test (`test_write_parquet_is_idempotent_and_deduplicates`) que pytest también recoge al importar el módulo.
