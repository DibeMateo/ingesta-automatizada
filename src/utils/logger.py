"""Logger estructurado: cada línea lleva fecha y hora, nivel, módulo y mensaje."""
import logging
from pathlib import Path

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
LOG_DIR = Path("logs")


def setup_logging(level: str = "INFO") -> None:
    """Configura el logging una sola vez: a consola y a logs/ingesta.log."""
    LOG_DIR.mkdir(exist_ok=True)
    logging.basicConfig(
        level=level,
        format=LOG_FORMAT,
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(LOG_DIR / "ingesta.log", encoding="utf-8"),
        ],
    )
    # httpx loguea cada petición en INFO; lo bajamos para no ensuciar nuestros logs
    logging.getLogger("httpx").setLevel(logging.WARNING)
