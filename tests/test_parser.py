"""Pruebas del parser con una respuesta de ejemplo (datos sintéticos con la forma real de la API)."""
import pytest

from ingestion.exceptions import DataValidationError
from ingestion.parser import parse_weather

SAMPLE = {
    "name": "Ciudad Ejemplo",
    "sys": {"country": "AR"},
    "main": {"temp": 21.5, "feels_like": 20.9, "humidity": 60, "pressure": 1013},
    "wind": {"speed": 3.2},
    "weather": [{"description": "cielo claro"}],
    "dt": 1700000000,
}


def test_aplana_la_respuesta():
    record = parse_weather(SAMPLE)
    assert record.city == "Ciudad Ejemplo"
    assert record.temperature_c == 21.5
    assert record.description == "cielo claro"
    assert record.observed_at.year == 2023


def test_campo_faltante_es_error_de_validacion():
    incompleto = {k: v for k, v in SAMPLE.items() if k != "main"}
    with pytest.raises(DataValidationError):
        parse_weather(incompleto)


def test_humedad_fuera_de_rango_es_error_de_validacion():
    malo = {**SAMPLE, "main": {**SAMPLE["main"], "humidity": 150}}
    with pytest.raises(DataValidationError):
        parse_weather(malo)
