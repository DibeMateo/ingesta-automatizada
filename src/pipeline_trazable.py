"""Pipeline de clima orquestado con Prefect y trazado con MLflow (Checkpoint de MLOps).

Flujo completo de una ejecución:

    Prefect @flow  ──►  abre UN run de MLflow (a nivel de flow, nunca dentro de una task)
        ├── log_params  : inputs del flow (hiperparámetros y configuración)
        ├── set_tags    : IDs de Prefect (linaje Prefect -> MLflow)
        ├── fetch_data -> transform_data -> save_results   (tasks del Módulo 3)
        ├── build_dataset -> train_model -> write_report    (tasks nuevas)
        ├── log_metrics / log_artifact : métricas, CSV de datos y reporte de evaluación
        ├── sklearn.log_model          : modelo registrado en el Model Registry
        └── markdown artifact en Prefect con el run_id de MLflow (linaje MLflow -> Prefect)

Uso (desde la raíz del proyecto, con `mlflow server` corriendo en otra terminal):
    python src/pipeline_trazable.py
"""
import os
from pathlib import Path

import mlflow
import mlflow.sklearn
import pandas as pd
from dotenv import load_dotenv
from mlflow.models import infer_signature
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.runtime import deployment, flow_run
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import train_test_split

from config import load_settings
# Reutilizamos las tasks del Módulo 3 en lugar de copiarlas
from pipeline_prefect import BASE_DIR, OUTPUT_DIR, fetch_data, save_results, transform_data

EXPERIMENT_NAME = "AI_Automation_Pipeline"
FEATURES = ["temperature_c", "humidity_pct", "wind_speed_ms", "pressure_hpa"]
TARGET = "feels_like_c"  # el modelo predice la sensación térmica
REPORTS_DIR = BASE_DIR / "data" / "reports"


# ---------------------------------------------------------------------------
# [MLflow] Configuración del tracking: la URI sale del .env, nunca hardcodeada
# ---------------------------------------------------------------------------
def configurar_mlflow() -> str:
    load_dotenv(BASE_DIR / ".env")
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        raise ValueError("Falta MLFLOW_TRACKING_URI en el archivo .env (ver .env.example)")
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)  # lo crea si no existe
    return tracking_uri


# ---------------------------------------------------------------------------
# Tasks nuevas (no tocan MLflow: solo calculan y devuelven resultados)
# ---------------------------------------------------------------------------
@task
def build_dataset(processed_dir: Path = OUTPUT_DIR) -> pd.DataFrame:
    """Une todos los CSV históricos de data/processed: cada ejecución suma datos nuevos."""
    logger = get_run_logger()
    archivos = sorted(processed_dir.glob("clima_*.csv"))
    df = pd.concat((pd.read_csv(a) for a in archivos), ignore_index=True)
    df = df.drop_duplicates(subset=["city", "observed_at"]).dropna(subset=FEATURES + [TARGET])
    logger.info("build_dataset: %d filas de %d archivos", len(df), len(archivos))
    if len(df) < 5:
        raise ValueError("Muy pocos datos para entrenar: ejecutá la ingesta algunas veces más")
    return df


@task
def train_model(df: pd.DataFrame, alpha: float, test_size: float, random_state: int):
    """Entrena una regresión Ridge y devuelve el modelo, sus métricas y los datos de train."""
    logger = get_run_logger()
    X = df[FEATURES].astype(float)
    y = df[TARGET].astype(float)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=random_state
    )
    model = Ridge(alpha=alpha).fit(X_train, y_train)
    pred = model.predict(X_test)
    metrics = {
        "mae_test": float(mean_absolute_error(y_test, pred)),
        "r2_test": float(r2_score(y_test, pred)) if len(y_test) > 1 else 0.0,
        "n_train": len(X_train),
        "n_test": len(X_test),
    }
    logger.info("train_model: %s", metrics)
    return model, metrics, X_train


@task
def write_report(model: Ridge, df: pd.DataFrame) -> Path:
    """Genera un CSV de evaluación: sensación térmica real vs. predicha por ciudad."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    reporte = df[["city", "observed_at", TARGET]].copy()
    reporte["prediccion"] = model.predict(df[FEATURES].astype(float)).round(2)
    reporte["error_abs"] = (reporte[TARGET] - reporte["prediccion"]).abs().round(2)
    path = REPORTS_DIR / "reporte_evaluacion.csv"
    reporte.to_csv(path, index=False)
    return path


# ---------------------------------------------------------------------------
# Flow principal: acá ocurre TODA la integración con MLflow
# ---------------------------------------------------------------------------
@flow(name="pipeline-trazable-clima", log_prints=True)
def pipeline_trazable(
    alpha: float = 1.0,
    test_size: float = 0.25,
    random_state: int = 42,
    registered_model_name: str = "clima_sensacion_termica",
) -> str:
    logger = get_run_logger()
    tracking_uri = configurar_mlflow()
    cities = load_settings().cities

    # [MLflow] UN run por ejecución del flow -> evita runs "huérfanos" por task
    with mlflow.start_run(run_name=f"prefect-{flow_run.name}") as run:

        # [MLflow] Parámetros: los inputs del flow + la configuración del pipeline
        mlflow.log_params({
            "alpha": alpha,
            "test_size": test_size,
            "random_state": random_state,
            "registered_model_name": registered_model_name,
            "model_type": "Ridge",
            "features": ",".join(FEATURES),
            "target": TARGET,
            "cities": ";".join(cities),
            "n_cities": len(cities),
        })

        # [MLflow <- Prefect] Tags de linaje: con esto se encuentra el run desde Prefect
        mlflow.set_tags({
            "prefect_flow_run_id": str(flow_run.id),
            "prefect_flow_run_name": flow_run.name,
            "prefect_flow_name": flow_run.flow_name,
            "prefect_deployment_id": str(deployment.id) if deployment.id else "ejecucion_local",
        })

        # Tasks del Módulo 3: ingesta (Prefect maneja los reintentos)
        raw = fetch_data(cities)
        filas = transform_data(raw)
        csv_path = save_results(filas)

        # Tasks nuevas: dataset histórico, entrenamiento y reporte
        df = build_dataset()
        model, metrics, X_train = train_model(df, alpha, test_size, random_state)
        report_path = write_report(model, df)

        # [MLflow] Métricas y artefactos (archivos que quedan guardados en el Tracking Server)
        mlflow.log_metrics(metrics)
        mlflow.log_artifact(str(csv_path), artifact_path="datos")
        mlflow.log_artifact(str(report_path), artifact_path="reportes")

        # [MLflow] Modelo: se guarda y se registra en el Model Registry con nombre formal
        model_info = mlflow.sklearn.log_model(
            sk_model=model,
            name="modelo",
            signature=infer_signature(X_train, model.predict(X_train)),
            input_example=X_train.head(3),
            registered_model_name=registered_model_name,
        )

        run_id = run.info.run_id
        run_url = f"{tracking_uri}/#/experiments/{run.info.experiment_id}/runs/{run_id}"

    # [Prefect <- MLflow] Linaje inverso: el flow run de Prefect muestra el run de MLflow
    create_markdown_artifact(
        key="mlflow-run",
        markdown=(
            f"## Run de MLflow\n"
            f"- **run_id:** `{run_id}`\n"
            f"- **Modelo:** `{registered_model_name}` v{model_info.registered_model_version}\n"
            f"- **MAE test:** {metrics['mae_test']:.3f}\n"
            f"- [Abrir en MLflow]({run_url})\n"
        ),
        description="Vínculo con el run de MLflow de esta ejecución",
    )
    logger.info("MLflow run_id=%s | modelo %s v%s", run_id, registered_model_name,
                model_info.registered_model_version)
    return run_id


if __name__ == "__main__":
    pipeline_trazable()
