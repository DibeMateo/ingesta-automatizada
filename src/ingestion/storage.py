"""Almacenamiento temporal: guarda los registros en data/raw como JSON Lines (una línea por registro)."""
import logging
from datetime import datetime, timezone
from pathlib import Path

from ingestion.parser import WeatherRecord

logger = logging.getLogger(__name__)


class LocalStorage:
    """Escribe cada corrida en un archivo nuevo con fecha y hora, sin pisar los anteriores."""

    def __init__(self, base_dir: str | Path = "data/raw"):
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def save(self, records: list[WeatherRecord]) -> Path | None:
        if not records:
            logger.warning("No hay registros para guardar")
            return None
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        path = self.base_dir / f"weather_{stamp}.jsonl"
        with path.open("w", encoding="utf-8") as f:
            for record in records:
                f.write(record.model_dump_json() + "\n")
        logger.info("%d registros guardados en %s", len(records), path)
        return path
