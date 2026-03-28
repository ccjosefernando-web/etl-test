"""
api_client.py
Responsabilidad: obtener órdenes desde la API mock (o desde disco como fallback).
En producción apuntaría a un endpoint real; aquí lee sample_data/api_orders.json.
"""

import json
import logging
from pathlib import Path
from typing import Any

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

logger = logging.getLogger(__name__)

# ── Configuración de retries ────────────────────────────────────────────────
# 3 intentos, backoff exponencial 2s → 4s → 8s
_RETRY_CONFIG = dict(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout)),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)


@retry(**_RETRY_CONFIG)
def _get(url: str, timeout: int = 10) -> list[dict[str, Any]]:
    """GET con retries automáticos ante errores de red."""
    logger.debug("GET %s", url)
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    return response.json()


def fetch_orders_from_api(url: str) -> list[dict[str, Any]]:
    """
    Llama al endpoint de órdenes y devuelve la lista cruda.
    Lanza RequestException si los 3 intentos fallan.
    """
    logger.info("Fetching orders from API: %s", url)
    data = _get(url)
    logger.info("Received %d records from API", len(data))
    return data


def fetch_orders_from_file(path: str | Path) -> list[dict[str, Any]]:
    """
    Fallback local: lee api_orders.json desde disco.
    """
    path = Path(path)
    logger.info("Loading orders from file: %s", path)
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    logger.info("Loaded %d records from file", len(data))
    return data


def get_orders(
    api_url: str | None = None,
    fallback_path: str | Path = "sample_data/api_orders.json",
) -> list[dict[str, Any]]:
    """
    Punto de entrada principal.
    - Si se pasa api_url, intenta la API con retries.
    - Si falla o no se pasa url, usa el archivo local como fallback.
    """
    if api_url:
        try:
            return fetch_orders_from_api(api_url)
        except Exception as exc:
            logger.warning(
                "API unavailable (%s). Falling back to local file: %s",
                exc,
                fallback_path,
            )
    return fetch_orders_from_file(fallback_path)