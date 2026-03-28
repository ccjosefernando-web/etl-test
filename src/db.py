"""
db.py
Responsabilidad: toda la I/O — lectura de CSVs, escritura raw (JSON) y curated (Parquet).
Idempotencia: al escribir curated sobreescribe la partición completa del día,
por lo que ejecutar el job N veces produce el mismo resultado.
"""

import json
import logging
import shutil
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)


# ── Lectura de dimensiones ──────────────────────────────────────────────────

def load_users(path: str | Path = "sample_data/users.csv") -> pd.DataFrame:
    logger.info("Loading users from %s", path)
    df = pd.read_csv(path, parse_dates=["created_at"])
    logger.info("Loaded %d users", len(df))
    return df


def load_products(path: str | Path = "sample_data/products.csv") -> pd.DataFrame:
    logger.info("Loading products from %s", path)
    df = pd.read_csv(path)
    logger.info("Loaded %d products", len(df))
    return df


# ── Escritura raw ───────────────────────────────────────────────────────────

def save_raw(data: list[dict], output_dir: str | Path = "output/raw") -> Path:
    """
    Guarda la respuesta cruda de la API como JSON.
    Formato: output/raw/orders_raw.json
    """
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    dest = out / "orders_raw.json"
    with dest.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    logger.info("Raw data saved to %s (%d records)", dest, len(data))
    return dest


# ── Escritura curated (Parquet particionado) ────────────────────────────────

def save_curated(
    df: pd.DataFrame,
    output_dir: str | Path = "output/curated",
    partition_col: str = "created_date",
) -> None:
    """
    Escribe el DataFrame particionado por fecha en Parquet.

    Estructura compatible con Redshift COPY:
        output/curated/orders/created_date=2025-08-20/part-0.parquet

    Idempotencia: antes de escribir cada partición, elimina el directorio
    existente para esa fecha → ejecutar 2 veces = mismo resultado.
    """
    if df.empty:
        logger.warning("No data to write to curated layer")
        return

    base = Path(output_dir) / "orders"
    base.mkdir(parents=True, exist_ok=True)

    # Asegurar que partition_col existe y es string serializable
    df = df.copy()
    df[partition_col] = df[partition_col].astype(str)

    partitions = df[partition_col].unique()
    logger.info("Writing %d partitions to %s", len(partitions), base)

    for date_val in sorted(partitions):
        partition_dir = base / f"{partition_col}={date_val}"

        # Idempotencia: limpiar partición antes de reescribir
        if partition_dir.exists():
            shutil.rmtree(partition_dir)
            logger.debug("Overwriting existing partition: %s", partition_dir)

        partition_dir.mkdir(parents=True)
        subset = df[df[partition_col] == date_val].drop(columns=[partition_col])
        dest = partition_dir / "part-0.parquet"
        subset.to_parquet(dest, index=False, engine="pyarrow")
        logger.info("  Partition %s → %d rows → %s", date_val, len(subset), dest)


# ── DuckDB: queries analíticas sobre curated ───────────────────────────────

def query_curated(sql: str, curated_dir: str | Path = "output/curated") -> pd.DataFrame:
    """
    Ejecuta SQL sobre los Parquet curated usando DuckDB.
    Útil para validación y queries ejemplo del DDL.

    Ejemplo:
        query_curated("SELECT created_date, COUNT(*) n FROM orders GROUP BY 1")
    """
    pattern = str(Path(curated_dir) / "orders" / "*" / "*.parquet")
    con = duckdb.connect()
    # Registra los parquet como tabla virtual
    con.execute(f"CREATE VIEW orders AS SELECT * FROM read_parquet('{pattern}', hive_partitioning=true)")
    result = con.execute(sql).df()
    con.close()
    return result


def get_existing_order_ids(curated_dir: str | Path = "output/curated") -> set[str]:
    """
    Devuelve los order_id ya presentes en curated.
    Útil para deduplicación incremental entre runs.
    """
    pattern = str(Path(curated_dir) / "orders" / "*" / "*.parquet")
    if not list(Path(curated_dir).rglob("*.parquet")):
        return set()
    con = duckdb.connect()
    try:
        result = con.execute(
            f"SELECT DISTINCT order_id FROM read_parquet('{pattern}', hive_partitioning=true)"
        ).df()
        return set(result["order_id"].tolist())
    except Exception as e:
        logger.warning("Could not read existing order IDs: %s", e)
        return set()
    finally:
        con.close()