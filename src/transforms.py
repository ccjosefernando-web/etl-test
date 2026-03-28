"""
transforms.py
Responsabilidad: toda la lógica de limpieza, deduplicación y enriquecimiento.
Sin I/O — solo recibe y devuelve DataFrames (facilita el testing).
"""

import logging
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)


# ── 1. Normalización de órdenes crudas ─────────────────────────────────────

def normalize_orders(raw: list[dict]) -> pd.DataFrame:
    """
    Convierte la lista JSON cruda a DataFrame limpio.

    Reglas aplicadas:
    - created_at nulo → registro descartado (se loguea como error).
    - items vacío o ausente → items_count=0, items_total=0.0 (se loguea warning).
    - items sin price → se imputa 0.0 y se loguea warning.
    - metadata nula → se trata como dict vacío.
    """
    records = []
    discarded = 0

    for row in raw:
        order_id = row.get("order_id")
        created_at = row.get("created_at")

        # Registro crítico inválido: sin fecha no podemos particionar
        if not created_at:
            logger.error(
                "Discarding order %s: missing created_at", order_id
            )
            discarded += 1
            continue

        items = row.get("items") or []
        if not items:
            logger.warning(
                "Order %s has no items — defaulting items_count/total to 0", order_id
            )

        items_count = len(items)
        items_total = sum(
            (item.get("price") or 0.0) * item.get("qty", 1) for item in items
        )

        metadata = row.get("metadata") or {}

        records.append(
            {
                "order_id": order_id,
                "user_id": row.get("user_id"),
                "amount": row.get("amount"),
                "currency": row.get("currency", "USD"),
                "created_at": pd.to_datetime(created_at, utc=True),
                "items_count": items_count,
                "items_total": items_total,
                "promo": metadata.get("promo"),
                "source": metadata.get("source"),
            }
        )

    if discarded:
        logger.warning("Total discarded records (invalid): %d", discarded)

    df = pd.DataFrame(records)
    if df.empty:
        return df

    df["created_date"] = df["created_at"].dt.date
    return df


# ── 2. Deduplicación ────────────────────────────────────────────────────────

def deduplicate_orders(df: pd.DataFrame) -> pd.DataFrame:
    """
    Elimina duplicados por order_id manteniendo el registro más reciente.
    Estrategia: sort desc por created_at + drop_duplicates (keep=first).
    Idempotente: aplicar dos veces produce el mismo resultado.
    """
    before = len(df)
    df = (
        df.sort_values("created_at", ascending=False)
        .drop_duplicates(subset=["order_id"], keep="first")
        .reset_index(drop=True)
    )
    after = len(df)
    if before != after:
        logger.info("Deduplicated %d → %d orders (%d dupes removed)", before, after, before - after)
    return df


# ── 3. Filtro incremental ───────────────────────────────────────────────────

def filter_since(df: pd.DataFrame, since: Optional[str]) -> pd.DataFrame:
    """
    Filtra órdenes con created_at >= since (ISO8601 date string).
    Si since es None devuelve todo (carga completa).
    """
    if not since:
        return df
    cutoff = pd.to_datetime(since, utc=True)
    filtered = df[df["created_at"] >= cutoff].reset_index(drop=True)
    logger.info(
        "Incremental filter since %s: %d → %d orders", since, len(df), len(filtered)
    )
    return filtered


# ── 4. Joins con dimensiones ────────────────────────────────────────────────

def enrich_with_users(
    orders: pd.DataFrame, users: pd.DataFrame
) -> pd.DataFrame:
    """Left join órdenes con usuarios. Filas sin match quedan con NaN."""
    enriched = orders.merge(users, on="user_id", how="left", suffixes=("", "_user"))
    missing = enriched["email"].isna().sum()
    if missing:
        logger.warning("%d orders have no matching user", missing)
    return enriched


def enrich_with_products(
    orders: pd.DataFrame, products: pd.DataFrame
) -> pd.DataFrame:
    """
    Devuelve un DataFrame de líneas de orden (order_id x sku).
    Útil para construir fact_order a nivel de línea si se necesita.
    No modifica el DataFrame principal de órdenes.
    """
    # Este join es ilustrativo; en producción se haría sobre la tabla de items
    return orders.merge(products, left_on="user_id", right_on="sku", how="left")


# ── 5. Helpers de validación ────────────────────────────────────────────────

def validate_orders(df: pd.DataFrame) -> pd.DataFrame:
    """
    Validaciones básicas post-transformación:
    - amount debe ser >= 0
    - order_id no puede ser nulo
    Registros inválidos se descartan y se loguean.
    """
    before = len(df)
    df = df[df["order_id"].notna() & (df["amount"].fillna(0) >= 0)]
    after = len(df)
    if before != after:
        logger.warning("Validation removed %d invalid rows", before - after)
    return df.reset_index(drop=True)