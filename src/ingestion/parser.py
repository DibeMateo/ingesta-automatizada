"""Parser: transforma el JSON crudo de OpenWeather en un registro plano y validado."""
from datetime import datetime, timezone

from pydantic import BaseModel, Field, ValidationError

from ingestion.exceptions import DataValidationError


class WeatherRecord(BaseModel):
    """Una observación del clima, lista para guardar o analizar."""

    city: str
    country: str
    temperature_c: float
    feels_like_c: float
    humidity_pct: int = Field(ge=0, le=100)
    pressure_hpa: int
    wind_speed_ms: float = Field(ge=0)
    description: str
    observed_at: datetime  # momento de la medición (UTC), informado por la API
    ingested_at: datetime  # momento en que nuestro script la descargó (UTC)


def parse_weather(raw: dict) -> WeatherRecord:
    """Aplana la respuesta anidada y valida tipos y rangos. Si no cumple el esquema, lanza DataValidationError."""
    try:
        return WeatherRecord(
            city=raw["name"],
            country=raw["sys"]["country"],
            temperature_c=raw["main"]["temp"],
            feels_like_c=raw["main"]["feels_like"],
            humidity_pct=raw["main"]["humidity"],
            pressure_hpa=raw["main"]["pressure"],
            wind_speed_ms=raw.get("wind", {}).get("speed", 0.0),  # opcional en la API
            description=raw["weather"][0]["description"],
            observed_at=datetime.fromtimestamp(raw["dt"], tz=timezone.utc),
            ingested_at=datetime.now(timezone.utc),
        )
    except (KeyError, IndexError, TypeError) as exc:
        raise DataValidationError(f"falta el campo {exc} en la respuesta") from exc
    except ValidationError as exc:
        raise DataValidationError(f"datos fuera de esquema: {exc.errors()[0]['msg']}") from exc
