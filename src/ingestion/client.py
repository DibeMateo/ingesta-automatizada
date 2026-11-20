"""Cliente asíncrono de OpenWeather: solo se ocupa de DESCARGAR (no limpia ni guarda)."""
import asyncio
import logging

import httpx

from ingestion.exceptions import PermanentError, TransientError

logger = logging.getLogger(__name__)

BASE_URL = "https://api.openweathermap.org/data/2.5/weather"
TRANSIENT_STATUS = {429, 500, 502, 503, 504}


class DataCollector:
    """Gestiona la sesión HTTP y descarga el clima actual de una ciudad.

    Se usa como context manager asíncrono para abrir y cerrar la sesión una sola vez:

        async with DataCollector(api_key) as collector:
            data = await collector.fetch_city("Madrid,ES")
    """

    def __init__(self, api_key: str, timeout: float = 10.0, max_retries: int = 3, max_concurrency: int = 5):
        self._api_key = api_key
        self._timeout = timeout
        self._max_retries = max_retries
        self._semaphore = asyncio.Semaphore(max_concurrency)  # tope de peticiones simultáneas
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "DataCollector":
        self._client = httpx.AsyncClient(timeout=self._timeout)
        return self

    async def __aexit__(self, *exc_info) -> None:
        if self._client is not None:
            await self._client.aclose()  # cierre garantizado, aunque haya habido errores

    async def fetch_city(self, city: str) -> dict:
        """Devuelve el JSON crudo de una ciudad. Reintenta solo los errores transitorios."""
        if self._client is None:
            raise RuntimeError("Usá DataCollector dentro de 'async with'")

        for attempt in range(1, self._max_retries + 1):
            try:
                async with self._semaphore:
                    return await self._request(city)
            except PermanentError as exc:
                logger.error("Error permanente en '%s': %s. No se reintenta.", city, exc)
                raise
            except TransientError as exc:
                if attempt == self._max_retries:
                    logger.error("'%s' falló tras %d intentos: %s", city, attempt, exc)
                    raise
                wait = 2 ** (attempt - 1)  # backoff exponencial: 1 s, 2 s, 4 s...
                logger.warning("Fallo transitorio en '%s' (intento %d/%d): %s. Reintento en %ds.",
                               city, attempt, self._max_retries, exc, wait)
                await asyncio.sleep(wait)
        raise AssertionError("inalcanzable")

    async def _request(self, city: str) -> dict:
        """Hace una petición y traduce los fallos de red y de HTTP a nuestros dos tipos de error."""
        params = {"q": city, "appid": self._api_key, "units": "metric", "lang": "es"}
        try:
            response = await self._client.get(BASE_URL, params=params)
        except httpx.TimeoutException as exc:
            raise TransientError(f"timeout tras {self._timeout}s") from exc
        except httpx.TransportError as exc:  # sin conexión, DNS, conexión cortada
            raise TransientError(f"error de red: {exc.__class__.__name__}") from exc

        if response.status_code in TRANSIENT_STATUS:
            raise TransientError(f"HTTP {response.status_code}")
        if response.status_code == 401:
            raise PermanentError("HTTP 401: API key inválida o todavía no activada")
        if response.status_code == 404:
            raise PermanentError("HTTP 404: ciudad no encontrada")
        if response.status_code >= 400:
            raise PermanentError(f"HTTP {response.status_code}: {response.text[:100]}")

        logger.debug("'%s' descargada correctamente", city)
        return response.json()
