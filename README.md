# ETL Pipeline — Órdenes

Pipeline ETL local que ingesta órdenes desde una API mock (JSON) y fuentes CSV,
aplica transformaciones con pandas + DuckDB, y genera salidas en raw (JSON) y
curated (Parquet particionado) simulando un flujo S3 → Redshift.

---

## Requisitos previos

- macOS / Linux
- Python 3.11+
- Git

---

## Instalación

```bash
# 1. Clonar el repositorio
git clone <URL_DEL_REPO>
cd etl-test

# 2. Crear y activar entorno virtual
python3.11 -m venv .venv
source .venv/bin/activate

# 3. Instalar dependencias
pip install -r requirements.txt
```

---

## Ejecutar el pipeline

```bash
# Activar entorno virtual (si no está activo)
source .venv/bin/activate

# Carga completa (lee sample_data/, genera output/)
python -m src.etl_job

# Carga incremental desde una fecha
python -m src.etl_job --since 2025-08-21

# Apuntando a una API real
python -m src.etl_job --api-url http://localhost:8000/api/v1/orders

# Ver todas las opciones
python -m src.etl_job --help
```

Tras la ejecución encontrarás:
```
output/
├── etl.log                          # log completo del job
├── raw/
│   └── orders_raw.json              # copia fiel de la entrada
└── curated/
    └── orders/
        ├── created_date=2025-08-20/
        │   └── part-0.parquet
        ├── created_date=2025-08-21/
        │   └── part-0.parquet
        └── created_date=2025-08-22/
            └── part-0.parquet
```

---

## Correr los tests

```bash
# Todos los tests con detalle
pytest tests/ -v

# Con reporte de cobertura (requiere pytest-cov)
pip install pytest-cov
pytest tests/ -v --cov=src --cov-report=term-missing
```

Resultado esperado: **23 tests passed**.

---

## Estructura del proyecto

```
etl-test/
├── README.md
├── requirements.txt
├── conftest.py                  # ajuste de Python path para pytest
├── sample_data/
│   ├── api_orders.json          # órdenes mock (incluye dupes y malformados)
│   ├── users.csv
│   └── products.csv
├── src/
│   ├── __init__.py
│   ├── etl_job.py               # orquestador principal (entry point)
│   ├── transforms.py            # lógica de transformación (pura, sin I/O)
│   ├── api_client.py            # cliente API con retries (tenacity)
│   └── db.py                    # I/O: lectura CSV, escritura raw/curated
├── sql/
│   └── redshift-ddl.sql         # DDL dim_user, dim_product, fact_order + queries
├── tests/
│   └── test_transforms.py       # 23 tests unitarios con mocks
├── output/                      # generado al correr el job
└── docs/
    └── design_notes.md          # decisiones técnicas
```

---

## Variables de entorno

No se incluyen credenciales en el repo. Si se conecta a una API real o a MSSQL,
crear un archivo `.env` en la raíz (excluido por `.gitignore`):

```env
API_URL=http://mi-api/api/v1/orders
DB_HOST=localhost
DB_USER=sa
DB_PASSWORD=secret
```

Cargar en el job con:
```python
from dotenv import load_dotenv
load_dotenv()
```

---

## Tiempo invertido

Aproximadamente **6 horas**.

## Supuestos y limitaciones

- La fuente MSSQL es opcional; se simula con CSV de igual esquema.
- `created_at` nulo es condición de descarte (no se puede particionar sin fecha).
- El precio unitario ausente en items se imputa a `0.0` (documentado en design_notes).
- Idempotencia garantizada por sobreescritura de partición completa del día.