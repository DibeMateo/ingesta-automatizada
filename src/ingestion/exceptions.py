"""Errores propios del ingestor, separados según si vale la pena reintentar o no."""


class IngestionError(Exception):
    """Error base de la ingesta."""


class TransientError(IngestionError):
    """Error temporal (timeout, red, 429, 5xx): tiene sentido reintentar."""


class PermanentError(IngestionError):
    """Error definitivo (401, 404, 400): reintentar no lo arregla; hay que avisar y seguir."""


class DataValidationError(PermanentError):
    """La API respondió, pero el JSON no tiene la forma esperada (cambió el esquema o vino incompleto)."""
