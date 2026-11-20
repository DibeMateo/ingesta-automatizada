"""Configuración del ingestor: lee las variables del archivo .env y las valida."""
import os
from dataclasses import dataclass

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    api_key: str
    cities: list[str]
    request_timeout: float
    max_retries: int
    log_level: str


def load_settings() -> Settings:
    """Carga el .env y falla rápido con un mensaje claro si falta algo obligatorio."""
    load_dotenv()

    api_key = os.getenv("OPENWEATHER_API_KEY", "").strip()
    if not api_key or api_key == "tu_api_key_aca":
        raise ValueError("Falta OPENWEATHER_API_KEY en el archivo .env (ver .env.example)")

    cities = [c.strip() for c in os.getenv("CITIES", "").split(";") if c.strip()]
    if not cities:
        raise ValueError("Definí al menos una ciudad en CITIES dentro del .env")

    return Settings(
        api_key=api_key,
        cities=cities,
        request_timeout=float(os.getenv("REQUEST_TIMEOUT", "10")),
        max_retries=int(os.getenv("MAX_RETRIES", "3")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
