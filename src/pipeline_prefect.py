"""Pipeline de ingesta de clima orquestado con Prefect 3.

Reutiliza las piezas del Módulo 2 (DataCollector, parse_weather) y las reparte en tres tasks:

    fetch_data  ->  transform_data  ->  save_results

Uso (desde la raíz del proyecto, con `prefect server start` corriendo en otra terminal):
    python src/pipeline_prefect.py
"""
import asyncio
import csv
from datetime import datetime
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.tasks import exponential_backoff

from config import load_settings
from ingestion.client import DataCollector
from ingestion.exceptions import IngestionError, TransientError
from ingestion.parser import WeatherRecord, parse_weather

# Rutas relativas al proyecto, no al directorio desde donde se ejecuta el script
BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = BASE_DIR / "data" / "processed"


def es_transitorio(task, task_run, state) -> bool:
    """Solo reintentamos errores transitorios (timeout, red, 429, 5xx); un 401/404 no se arregla reintentando."""
    try:
        state.result()
    except TransientError:
        return True
    except Exception:
        return False
    return False


async def _descargar(cities: list[str]) -> list:
    """Lanza todas las ciudades a la vez con asyncio.gather (igual que en el Módulo 2)."""
    settings = load_settings()
    # max_retries=1: los reintentos ya no los hace el cliente, los gestiona Prefect
    async with DataCollector(settings.api_key, settings.request_timeout, max_retries=1) as collector:
        return await asyncio.gather(*(collector.fetch_city(c) for c in cities), return_exceptions=True)


@task(
    retries=3,                                         # hasta 3 reintentos además del intento original
    retry_delay_seconds=exponential_backoff(backoff_factor=2),  # espera 2 s, 4 s, 8 s
    retry_jitter_factor=0.5,                           # +-50 % de azar para no golpear la API en sincronía
    retry_condition_fn=es_transitorio,                 # no reintenta errores permanentes
    timeout_seconds=60,
)
def fetch_data(cities: list[str]) -> dict[str, dict]:
    """Descarga en paralelo el JSON crudo de cada ciudad desde OpenWeather."""
    logger = get_run_logger()
    logger.info("fetch_data: inicio, %d ciudades", len(cities))
    results = asyncio.run(_descargar(cities))  # la concurrencia del Módulo 2 queda dentro de la task

    raw, transitorios = {}, []
    for city, result in zip(cities, results):
        if isinstance(result, TransientError):
            transitorios.append(city)
        elif isinstance(result, IngestionError):
            logger.error("'%s' descartada (error permanente): %s", city, result)
        else:
            raw[city] = result

    if transitorios:  # Prefect captura la excepción y reprograma la task con backoff
        raise TransientError(f"fallo transitorio en {transitorios}")

    logger.info("fetch_data: fin, %d/%d respuestas OK", len(raw), len(cities))
    return raw


@task
def transform_data(raw: dict[str, dict]) -> list[dict]:
    """Valida cada respuesta con Pydantic, la aplana y agrega columnas derivadas."""
    logger = get_run_logger()
    logger.info("transform_data: inicio, %d respuestas", len(raw))

    filas = []
    for city, payload in raw.items():
        try:
            record: WeatherRecord = parse_weather(payload)
        except IngestionError as exc:
            logger.error("'%s' no pasa la validación: %s", city, exc)
            continue
        fila = record.model_dump(mode="json")
        fila["temperature_f"] = round(record.temperature_c * 9 / 5 + 32, 1)
        fila["diff_sensacion_c"] = round(record.feels_like_c - record.temperature_c, 2)
        filas.append(fila)

    filas.sort(key=lambda f: f["temperature_c"], reverse=True)  # de la ciudad más cálida a la más fría
    logger.info("transform_data: fin, %d registros válidos", len(filas))
    return filas


@task
def save_results(filas: list[dict], output_dir: Path = OUTPUT_DIR) -> Path:
    """Guarda el resultado en CSV con la fecha de ejecución en el nombre."""
    logger = get_run_logger()
    logger.info("save_results: inicio, %d registros", len(filas))
    if not filas:
        raise ValueError("No hay registros para guardar")

    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / f"clima_{datetime.now():%Y-%m-%d_%H%M%S}.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(filas[0]))
        writer.writeheader()
        writer.writerows(filas)

    logger.info("save_results: fin, archivo %s", path.relative_to(BASE_DIR))
    return path


@flow(name="ingesta-clima", log_prints=True)
def ingesta_clima_flow() -> Path:
    """Orquesta las tres tasks en orden: cada una recibe la salida de la anterior."""
    logger = get_run_logger()
    cities = load_settings().cities
    logger.info("Flow iniciado para %d ciudades", len(cities))

    raw = fetch_data(cities)
    filas = transform_data(raw)
    path = save_results(filas)

    logger.info("Flow terminado: %s", path.name)
    return path


if __name__ == "__main__":
    ingesta_clima_flow()
