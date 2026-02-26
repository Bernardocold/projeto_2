# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

**Run the full pipeline (Spark job + API):**
```bash
docker-compose up --build
```

**Run only the Spark job:**
```bash
docker-compose run --rm spark-job
```

**Run only the API (after data is already processed):**
```bash
docker-compose up api --no-deps
```

**Rebuild a single service:**
```bash
docker-compose build spark-job
docker-compose build api
```

## Architecture

This project has two independent components orchestrated by Docker Compose:

### 1. Spark Job (`spark_job.py` + `Dockerfile.spark`)
- Reads CSV files from `data/raw/` (mounted as `/app/data/raw` inside the container)
- Cleans and transforms data using PySpark DataFrames
- Writes two Parquet datasets to `data/processed/`:
  - `trips/` — cleaned trip records with derived columns
  - `stats_by_hour/` — aggregated metrics grouped by pickup hour
- Runs once and exits; Docker Compose waits for successful exit before starting the API

### 2. FastAPI (`api/`)
- Reads from `data/processed/` (mounted as `/app/data/processed` inside the container)
- Loads Parquet files into Pandas DataFrames with a simple in-memory cache (`_cache` dict in `main.py`)
- Exposes `/preview`, `/filter`, `/stats`, `/columns`, `/health` endpoints
- Docs at http://localhost:8000/docs

### Data Flow
```
data/raw/*.csv → spark_job.py → data/processed/trips/*.parquet
                              → data/processed/stats_by_hour/*.parquet
                                       ↓
                              api/main.py → HTTP responses
```

### Key Design Decisions
- Parquet files are written by Spark in a directory (one file per partition), so `api/main.py` uses `glob` to find all `*.parquet` files in the folder and concatenates them.
- `spark.sql.shuffle.partitions=8` is set to avoid creating too many small files on a local machine.
- The API cache is process-scoped (not persistent across restarts); to invalidate it, restart the container.
