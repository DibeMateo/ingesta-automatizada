"""Punto de entrada: descarga el clima de varias ciudades en paralelo, lo valida y lo guarda.

Uso:
    python src/main.py             # ingesta concurrente (asyncio.gather)
    python src/main.py --comparar  # mide secuencial vs concurrente
"""
import argparse
import asyncio
import logging
import sys
import time

from config import Settings, load_settings
from ingestion.client import DataCollector
from ingestion.exceptions import IngestionError
from ingestion.parser import WeatherRecord, parse_weather
from ingestion.storage import LocalStorage
from utils.logger import setup_logging

logger = logging.getLogger("main")


async def fetch_concurrent(collector: DataCollector, cities: list[str]) -> list:
    """Lanza todas las ciudades a la vez. return_exceptions=True: si una falla, las demás siguen."""
    return await asyncio.gather(*(collector.fetch_city(c) for c in cities), return_exceptions=True)


async def fetch_sequential(collector: DataCollector, cities: list[str]) -> list:
    """Una ciudad por vez, esperando cada respuesta (solo para comparar tiempos)."""
    results = []
    for city in cities:
        try:
            results.append(await collector.fetch_city(city))
        except IngestionError as exc:
            results.append(exc)
    return results


def parse_results(cities: list[str], results: list) -> tuple[list[WeatherRecord], list[str]]:
    """Separa éxitos de fallos y parsea los éxitos. El parseo vive fuera de la descarga."""
    records, failed = [], []
    for city, result in zip(cities, results):
        if isinstance(result, Exception):
            failed.append(city)
            continue
        try:
            records.append(parse_weather(result))
        except IngestionError as exc:
            logger.error("No se pudo parsear '%s': %s", city, exc)
            failed.append(city)
    return records, failed


async def run_ingestion(settings: Settings, sequential: bool = False) -> tuple[list[WeatherRecord], list[str], float]:
    """Descarga y parsea todas las ciudades. Devuelve registros, ciudades fallidas y segundos transcurridos."""
    async with DataCollector(settings.api_key, settings.request_timeout, settings.max_retries) as collector:
        start = time.perf_counter()
        fetch = fetch_sequential if sequential else fetch_concurrent
        results = await fetch(collector, settings.cities)
        elapsed = time.perf_counter() - start
    records, failed = parse_results(settings.cities, results)
    return records, failed, elapsed


async def main(compare: bool) -> int:
    settings = load_settings()
    logger.info("Iniciando ingesta de %d ciudades", len(settings.cities))

    if compare:
        _, _, t_seq = await run_ingestion(settings, sequential=True)
        logger.info("Secuencial: %.2f s", t_seq)

    records, failed, t_conc = await run_ingestion(settings)
    logger.info("Concurrente: %.2f s", t_conc)
    if compare and t_conc > 0:
        logger.info("Mejora: %.1fx más rápido con asyncio.gather", t_seq / t_conc)

    LocalStorage().save(records)
    logger.info("Resumen: %d OK, %d con error %s", len(records), len(failed), failed or "")
    return 0 if records else 1  # código de salida 1 si no se obtuvo nada (para orquestadores)


def run() -> None:
    parser = argparse.ArgumentParser(description="Ingesta asíncrona de clima desde OpenWeather")
    parser.add_argument("--comparar", action="store_true", help="mide secuencial vs concurrente")
    args = parser.parse_args()

    try:
        settings_level = load_settings().log_level
    except ValueError as exc:  # configuración incompleta: error permanente, salir ordenadamente
        setup_logging("INFO")
        logger.critical("Configuración inválida: %s", exc)
        sys.exit(1)

    setup_logging(settings_level)
    sys.exit(asyncio.run(main(args.comparar)))


if __name__ == "__main__":
    run()
