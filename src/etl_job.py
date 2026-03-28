"""
etl_job.py
Orquestador principal del pipeline ETL.

Uso:
    # Carga completa
    python -m src.etl_job

    # Carga incremental desde fecha
    python -m src.etl_job --since 2025-08-21

    # Apuntando a una API real
    python -m src.etl_job --api-url http://localhost:8000/api/v1/orders
"""

import argparse
import logging
import sys
import time
from pathlib import Path

from src.api_client import get_orders
from src.db import load_products, load_users, save_curated, save_raw
from src.transforms import (
    deduplicate_orders,
    filter_since,
    normalize_orders,
    validate_orders,
    enrich_with_users,
)

# ── Logging ─────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("output/etl.log", mode="a", encoding="utf-8"),
    ],
)
logger = logging.getLogger("etl_job")


# ── CLI ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ETL pipeline — órdenes")
    parser.add_argument(
        "--since",
        type=str,
        default=None,
        help="Fecha ISO8601 desde la que procesar (ej: 2025-08-21). "
             "Si se omite, procesa todo (carga completa).",
    )
    parser.add_argument(
        "--api-url",
        type=str,
        default=None,
        help="URL del endpoint de órdenes. Si se omite, usa sample_data/.",
    )
    parser.add_argument(
        "--orders-file",
        type=str,
        default="sample_data/api_orders.json",
        help="Ruta al JSON local de órdenes (fallback si no hay api-url).",
    )
    parser.add_argument(
        "--users-file",
        type=str,
        default="sample_data/users.csv",
    )
    parser.add_argument(
        "--products-file",
        type=str,
        default="sample_data/products.csv",
    )
    parser.add_argument(
        "--raw-dir",
        type=str,
        default="output/raw",
    )
    parser.add_argument(
        "--curated-dir",
        type=str,
        default="output/curated",
    )
    return parser.parse_args()


# ── Pipeline ─────────────────────────────────────────────────────────────────

def run(args: argparse.Namespace) -> None:
    start = time.time()
    logger.info("=" * 60)
    logger.info("ETL job started | since=%s | api_url=%s", args.since, args.api_url)

    # Asegurar directorios de output
    Path(args.raw_dir).mkdir(parents=True, exist_ok=True)
    Path(args.curated_dir).mkdir(parents=True, exist_ok=True)

    # ── EXTRACT ──────────────────────────────────────────────────────────────
    logger.info("[EXTRACT] Fetching orders...")
    raw_orders = get_orders(
        api_url=args.api_url,
        fallback_path=args.orders_file,
    )

    logger.info("[EXTRACT] Loading dimension tables...")
    users_df = load_users(args.users_file)
    products_df = load_products(args.products_file)

    # Guardar raw (copia fiel de lo recibido)
    save_raw(raw_orders, output_dir=args.raw_dir)

    # ── TRANSFORM ─────────────────────────────────────────────────────────────
    logger.info("[TRANSFORM] Normalizing orders...")
    orders_df = normalize_orders(raw_orders)

    if orders_df.empty:
        logger.warning("No valid orders after normalization. Exiting.")
        return

    logger.info("[TRANSFORM] Deduplicating...")
    orders_df = deduplicate_orders(orders_df)

    logger.info("[TRANSFORM] Applying incremental filter (since=%s)...", args.since)
    orders_df = filter_since(orders_df, args.since)

    if orders_df.empty:
        logger.info("No new orders to process for the given --since filter. Done.")
        return

    logger.info("[TRANSFORM] Validating...")
    orders_df = validate_orders(orders_df)

    logger.info("[TRANSFORM] Enriching with users...")
    orders_df = enrich_with_users(orders_df, users_df)

    # ── LOAD ──────────────────────────────────────────────────────────────────
    logger.info("[LOAD] Writing curated Parquet (partitioned by created_date)...")
    save_curated(orders_df, output_dir=args.curated_dir)

    elapsed = time.time() - start
    logger.info("ETL job finished successfully in %.2fs | rows_written=%d", elapsed, len(orders_df))
    logger.info("=" * 60)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    args = parse_args()
    try:
        run(args)
    except Exception as exc:
        logger.exception("ETL job failed: %s", exc)
        sys.exit(1)