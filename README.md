# Projeto 2 — Transformação de Dados em Larga Escala com PySpark e API em Docker

Pipeline de engenharia de dados que processa milhões de registros de corridas de táxi com Apache Spark, salva o resultado em Parquet e disponibiliza os dados via API REST com FastAPI.

## Stack

- Python 3.10+ / 3.11+
- Apache Spark 3.5 (PySpark)
- FastAPI + Uvicorn
- Docker + Docker Compose
- Parquet (via PyArrow)

## Estrutura

```
projeto_2/
├── data/
│   ├── raw/          # CSVs brutos (não versionados)
│   └── processed/    # Parquet gerado pelo Spark (não versionado)
├── api/
│   ├── main.py       # Rotas FastAPI
│   ├── requirements.txt
│   └── Dockerfile
├── spark_job.py      # Job PySpark de limpeza e transformação
├── Dockerfile.spark
└── docker-compose.yml
```

## Como usar

### 1. Obtenha o dataset

Baixe os dados do NYC Yellow Taxi Trip Records (Parquet) em:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Salve o(s) arquivo(s) `.parquet` em `data/raw/`.

### 2. Suba o projeto completo

```bash
docker-compose up --build
```

O Docker Compose irá:
1. Construir e executar o **spark-job** (processa os CSVs e gera os Parquet em `data/processed/`)
2. Após a conclusão bem-sucedida do job, construir e iniciar a **api**

A API ficará disponível em: http://localhost:8000

### 3. Rodar etapas separadamente

Processar dados apenas:
```bash
docker-compose run --rm spark-job
```

Iniciar apenas a API (dados já processados):
```bash
docker-compose up api --no-deps
```

## Endpoints da API

| Método | Rota | Descrição |
|--------|------|-----------|
| GET | `/health` | Status da API |
| GET | `/columns` | Lista de colunas e total de registros |
| GET | `/preview?limit=100` | Primeiros N registros (máx. 1000) |
| GET | `/filter?column=X&value=Y&limit=100` | Filtra por coluna e valor |
| GET | `/stats` | Agregações por hora do dia |

Documentação interativa (Swagger): http://localhost:8000/docs

## Variáveis de Ambiente

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `RAW_DATA_PATH` | `/app/data/raw` | Caminho dos CSVs de entrada |
| `PROCESSED_DATA_PATH` | `/app/data/processed` | Caminho dos Parquet de saída |

## Transformações aplicadas pelo Spark

- Remove linhas com nulos em `trip_distance`, `fare_amount`, `passenger_count`
- Filtra corridas com distância, tarifa e passageiros > 0
- Calcula `trip_duration_min` (duração em minutos)
- Filtra corridas com duração entre 1 e 180 minutos
- Extrai `pickup_hour`, `pickup_day_of_week`, `pickup_month`
- Calcula `avg_speed_mph`
- Lê Parquet diretamente de `data/raw/`
- Salva dados limpos em `data/processed/trips/`
- Salva agregações por hora em `data/processed/stats_by_hour/`
