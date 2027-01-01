import logging
import random
import time
import requests
from src.config import settings
from src.exceptions import ApiRequestError

logger = logging.getLogger(__name__)
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def fetch_with_retry(
    session: requests.Session,
    url: str,
    params: dict | None = None,
    max_retries: int = settings.max_retries,
    timeout: tuple[int, int] = (settings.timeout_connect, settings.timeout_read),
) -> requests.Response:
    for attempt in range(max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)

            if resp.status_code not in RETRYABLE_STATUS:
                resp.raise_for_status()
                return resp

            if attempt == max_retries:
                raise ApiRequestError(f"Agotados reintentos para {url}: HTTP {resp.status_code}")

            retry_after = resp.headers.get("Retry-After")
            wait = float(retry_after) if (retry_after and retry_after.isdigit()) else (2**attempt) + random.uniform(0, 1)
            logger.warning("Intento %s falló con %s. Esperando %.2fs...", attempt + 1, resp.status_code, wait)
            time.sleep(wait)

        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == max_retries:
                raise ApiRequestError(f"Error de red en {url}: {exc}") from exc
            wait = (2**attempt) + random.uniform(0, 1)
            logger.warning("Intento %s error de red (%s). Esperando %.2fs...", attempt + 1, type(exc).__name__, wait)
            time.sleep(wait)

    raise ApiRequestError(f"Fallo inesperado en {url}")