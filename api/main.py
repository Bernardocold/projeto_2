import os
import glob
from typing import Optional

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

PROCESSED_PATH = os.getenv("PROCESSED_DATA_PATH", "/app/data/processed")

app = FastAPI(
    title="Taxi Trips API",
    description="API para consulta de dados de corridas de táxi processados com PySpark.",
    version="1.0.0",
)

# Cache simples em memória para evitar releitura a cada request
_cache: dict[str, pd.DataFrame] = {}


def load_parquet(folder: str) -> pd.DataFrame:
    if folder in _cache:
        return _cache[folder]

    path = os.path.join(PROCESSED_PATH, folder)
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"Pasta '{folder}' não encontrada em {PROCESSED_PATH}. "
            "Execute o spark_job.py antes de iniciar a API."
        )

    files = sorted(glob.glob(os.path.join(path, "*.parquet")))
    if not files:
        raise FileNotFoundError(f"Nenhum arquivo .parquet encontrado em: {path}")

    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    _cache[folder] = df
    return df


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/columns")
def columns():
    """Lista as colunas disponíveis e o total de registros."""
    try:
        df = load_parquet("trips")
        return {
            "total_records": len(df),
            "columns": list(df.columns),
        }
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.get("/preview")
def preview(limit: int = Query(default=100, ge=1, le=1000)):
    """Retorna os primeiros N registros dos dados processados."""
    try:
        df = load_parquet("trips")
        return df.head(limit).to_dict(orient="records")
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.get("/filter")
def filter_data(
    column: str = Query(..., description="Nome da coluna para filtrar"),
    value: str = Query(..., description="Valor a buscar"),
    limit: int = Query(default=100, ge=1, le=1000),
):
    """Filtra registros por coluna e valor. Ex: ?column=payment_type&value=1"""
    try:
        df = load_parquet("trips")
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))

    if column not in df.columns:
        raise HTTPException(
            status_code=400,
            detail=f"Coluna '{column}' não existe. Disponíveis: {list(df.columns)}",
        )

    col_dtype = df[column].dtype
    try:
        cast_value = pd.to_numeric(value) if pd.api.types.is_numeric_dtype(col_dtype) else value
    except (ValueError, TypeError):
        cast_value = value

    result = df[df[column] == cast_value].head(limit)
    return result.to_dict(orient="records")


@app.get("/stats")
def stats():
    """Retorna estatísticas agregadas por hora do dia."""
    try:
        df = load_parquet("stats_by_hour")
        return df.to_dict(orient="records")
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
