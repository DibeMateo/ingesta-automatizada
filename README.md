# Ingesta automatizada de clima (OpenWeather)

Motor de ingesta asíncrono en Python: descarga **en paralelo** el clima actual de varias ciudades desde la
API de [OpenWeather](https://openweathermap.org/current), valida cada respuesta y la guarda como JSON Lines.
Es el primer componente del proyecto final de *AI Automation para Data Scientist* (Coderhouse).

## Qué datos descarga

Para cada ciudad configurada en `CITIES`, un registro con:

| Campo | Descripción |
|---|---|
| `city`, `country` | Ciudad y código de país |
| `temperature_c`, `feels_like_c` | Temperatura y sensación térmica (°C) |
| `humidity_pct` | Humedad relativa (0-100) |
| `pressure_hpa` | Presión atmosférica (hPa) |
| `wind_speed_ms` | Velocidad del viento (m/s) |
| `description` | Descripción del cielo, en español |
| `observed_at` | Momento de la medición (UTC) |
| `ingested_at` | Momento de la descarga (UTC) |

Cada corrida genera un archivo nuevo en `data/raw/weather_AAAAMMDD_HHMMSS.jsonl`.

## Arquitectura

```
src/
├── main.py              # orquestador: asyncio.gather, medición de tiempos, código de salida
├── config.py            # lee y valida el .env
├── ingestion/
│   ├── client.py        # DataCollector: sesión httpx asíncrona, timeout, reintentos (solo DESCARGA)
│   ├── parser.py        # WeatherRecord (Pydantic): aplana y valida el JSON (solo LIMPIA)
│   ├── storage.py       # LocalStorage: guarda en JSON Lines (solo GUARDA)
│   └── exceptions.py    # TransientError / PermanentError / DataValidationError
└── utils/
    └── logger.py        # logging estructurado a consola y a logs/ingesta.log
```

Descarga, parseo y almacenamiento están desacoplados: cada pieza se puede cambiar o probar por separado.

## Resiliencia

| Situación | Tipo | Comportamiento |
|---|---|---|
| Timeout, error de red, HTTP 429 o 5xx | Transitorio | Reintenta con backoff exponencial (1 s, 2 s, 4 s...) hasta `MAX_RETRIES` |
| HTTP 401 (key inválida), 404 (ciudad inexistente), 400 | Permanente | No reintenta; registra `ERROR` y sigue con las demás ciudades |
| JSON con campos faltantes o fuera de rango | Permanente | `DataValidationError`; la ciudad se descarta y se registra |
| `.env` incompleto | Configuración | Termina con `CRITICAL` y código de salida 1 |

Además: cada petición tiene timeout, un semáforo limita la concurrencia (evita el HTTP 429) y la sesión HTTP se
cierra siempre. El script devuelve código de salida `0` si obtuvo datos y `1` si no, para que un orquestador
(Prefect, cron, GitHub Actions) sepa si la corrida falló.

Ejemplo de log:

```
2026-11-20 15:25:46 | WARNING  | ingestion.client | Fallo transitorio en 'Madrid,ES' (intento 1/3): timeout tras 10.0s. Reintento en 1s.
2026-11-20 15:25:46 | ERROR    | ingestion.client | Error permanente en 'Ciudad Inexistente,XX': HTTP 404: ciudad no encontrada. No se reintenta.
```

## Instalación

Requiere Python 3.11 o superior y una API key gratuita de OpenWeather
([crear cuenta](https://home.openweathermap.org/users/sign_up); la key puede tardar unas horas en activarse).

```bash
git clone https://github.com/DibeMateo/Proyectos-Coderhouse.git
cd "Proyectos-Coderhouse/IA/IA Automation/ingesta-automatizada"
python3 -m venv .venv
source .venv/bin/activate          # en Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env               # y completá OPENWEATHER_API_KEY con tu key
```

También se puede instalar como paquete: `pip install -e .` (deja disponible el comando `ingesta`).

## Configuración (`.env`)

| Variable | Ejemplo | Descripción |
|---|---|---|
| `OPENWEATHER_API_KEY` | `abc123...` | Tu API key (nunca se sube al repo) |
| `CITIES` | `Buenos Aires,AR;Madrid,ES` | Ciudades separadas por `;`, en formato `Ciudad,País` |
| `REQUEST_TIMEOUT` | `10` | Segundos máximos por petición |
| `MAX_RETRIES` | `3` | Intentos ante errores transitorios |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` o `ERROR` |

## Ejecución

```bash
python src/main.py              # ingesta concurrente
python src/main.py --comparar   # mide secuencial vs concurrente y muestra la mejora
```

`--comparar` descarga las mismas ciudades primero una por una y después todas a la vez con `asyncio.gather`,
e informa ambos tiempos y cuántas veces más rápido fue el modo concurrente.

### Resultado real (5 ciudades, 20/11/2026)

```
INFO | main | Iniciando ingesta de 5 ciudades
INFO | main | Secuencial: 1.26 s
INFO | main | Concurrente: 0.55 s
INFO | main | Mejora: 2.3x más rápido con asyncio.gather
INFO | ingestion.storage | 5 registros guardados en data/raw/weather_20261120_184252.jsonl
INFO | main | Resumen: 5 OK, 0 con error
```

Con más ciudades la mejora crece: el tiempo secuencial suma la latencia de cada petición, mientras que el
concurrente se acerca al de la petición más lenta.

Ejemplo de registro guardado (una línea del `.jsonl`):

```json
{"city": "Buenos Aires", "country": "AR", "temperature_c": 27.06, "feels_like_c": 27.6, "humidity_pct": 52,
 "pressure_hpa": 1008, "wind_speed_ms": 4.37, "description": "lluvia ligera",
 "observed_at": "2026-11-20T18:39:13Z", "ingested_at": "2026-11-20T18:42:52.884901Z"}
```

## Tests

```bash
python -m pytest
```

Las pruebas del parser usan datos sintéticos, así que no necesitan internet ni API key.
