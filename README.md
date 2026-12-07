<p align="center"><img src="docs/banner.svg" alt="Quant lakehouse: batch pipeline from OKX candles and FRED VIX into a daily BTC versus VIX table" width="100%"></p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.11-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.11">
  <img src="https://img.shields.io/badge/Airflow-2.8.1-017CEE?style=flat-square&logo=apacheairflow&logoColor=white" alt="Apache Airflow 2.8.1">
  <img src="https://img.shields.io/badge/Spark-3.5.1-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="Apache Spark 3.5.1">
  <img src="https://img.shields.io/badge/MinIO-S3A-C72E49?style=flat-square&logo=minio&logoColor=white" alt="MinIO over S3A">
  <img src="https://img.shields.io/badge/licence-MIT-green?style=flat-square" alt="MIT licence">
  <img src="https://img.shields.io/badge/status-portfolio%20project-38bdf8?style=flat-square" alt="Status: portfolio project">
  <img src="https://img.shields.io/github/last-commit/JienWeng/quant-lakehouse?style=flat-square" alt="Last commit">
</p>

# Quant lakehouse

**Personal lakehouse: OKX + FRED, MinIO, Hive DDL, Spark SQL, Airflow.**

Batch pipeline for real public market data (OKX candles) and real macro series (FRED, e.g. VIX). Data lands in MinIO (S3-compatible), transforms run as Spark SQL and orchestration is Apache Airflow. Hive-compatible DDL lives under `hive/ddl/` for external tables (run on a cluster with Hive + S3A, or adapt paths).

Not investment advice; personal / portfolio use only.

## At a glance

| | |
|---|---|
| **Sources** | OKX public `market/candles` (no key) and FRED observations (free API key) |
| **Storage** | MinIO bucket `quant-lake`, Parquet with Hive-style partition paths |
| **Transforms** | Spark SQL 3.5.1 (`spark-sql`, `local[*]`) over S3A |
| **Orchestration** | Airflow 2.8.1, DAG `quant_lakehouse_okx_fred`, `@daily`, LocalExecutor |
| **Runtime** | Docker Compose: Postgres 16 (Airflow metadata), MinIO, Airflow init, webserver and scheduler |
| **Output** | One gold table, `gold/btc_vix_daily` |

## Key result

No run outputs are committed, so there are no measured results to report. This repo holds code and configuration only. Running it needs Docker and a FRED API key.

- **Output:** one gold table, `gold/btc_vix_daily`, with BTC-USDT daily close, daily log return, 20-row rolling standard deviation of log returns and the VIX close, joined on date (`spark/sql/20_gold_btc_vix.sql`).
- **Defaults:** the latest 300 daily OKX candles for BTC-USDT, and FRED `VIXCLS` from 2020-01-01 (`scripts/ingest_okx.py`, `scripts/ingest_fred.py`).
- **Checks:** the QC task reports gold row count, first and last date, and rows without a VIX value (`spark/sql/99_qc_counts.sql`).

## What it does

1. **Ingest:** `scripts/ingest_okx.py` pulls public OKX `market/candles` (e.g. `BTC-USDT`, daily). `scripts/ingest_fred.py` pulls FRED observations (default `VIXCLS`) with your free API key.
2. **Lake:** Parquet files under partitioned prefixes, e.g. `raw/okx/inst_id=BTC-USDT/dt=2026-04-10/`. Partition keys are only in the path (clean for Hive `EXTERNAL` + `MSCK REPAIR`).
3. **Spark SQL:** builds `silver/okx_daily`, `silver/fred_daily` and `gold/btc_vix_daily` (BTC log returns, a rolling standard deviation of log returns over the last 20 rows, joined to VIX).
4. **Airflow:** DAG `quant_lakehouse_okx_fred` wires ingest → silver → gold → QC row counts.
5. **Hive:** `hive/ddl/*.hql` documents external tables pointing at the same `s3a://quant-lake/...` layout (swap endpoint and credentials for your environment).

## Architecture

```mermaid
flowchart LR
  OKX["OKX public candles<br/>BTC-USDT, 1D, no key"]
  FRED["FRED API<br/>VIXCLS, free key"]

  subgraph AF["Airflow DAG quant_lakehouse_okx_fred, daily"]
    T1["ingest_okx<br/>ingest_okx.py"]
    T2["ingest_fred<br/>ingest_fred.py"]
    T3["spark_silver_okx<br/>10_silver_okx.sql"]
    T4["spark_silver_fred<br/>15_silver_fred.sql"]
    T5["spark_gold_btc_vix<br/>20_gold_btc_vix.sql"]
    T6["qc_gold_counts<br/>99_qc_counts.sql"]
  end

  subgraph LAKE["MinIO bucket quant-lake, read by Spark SQL over S3A"]
    R1[("raw/okx<br/>Parquet, inst_id and dt in path")]
    R2[("raw/fred<br/>Parquet, series_id and dt in path")]
    S1[("silver/okx_daily")]
    S2[("silver/fred_daily")]
    G[("gold/btc_vix_daily")]
  end

  HIVE["Hive external tables<br/>quant_raw.okx_candles, quant_raw.fred_observations<br/>hive/ddl, applied by hand"]

  OKX --> T1 --> R1
  FRED --> T2 --> R2
  R1 --> T3 --> S1
  R2 --> T4 --> S2
  S1 --> T5
  S2 --> T5
  T5 --> G --> T6
  HIVE -.-> R1
  HIVE -.-> R2
```

The DAG runs the two ingest tasks, then each silver task after its ingest, then gold once both silver tables exist, then QC. Spark SQL runs through `scripts/run_spark_sql.sh` (`spark-sql`, `local[*]`). The Hive DDL is not part of the DAG; it is for a cluster with Hive and S3A.

## Data layers

| Layer | Path in `quant-lake` | Columns | Built by |
|---|---|---|---|
| Raw | `raw/okx/inst_id=…/dt=…/` | `ts`, `open`, `high`, `low`, `close`, `volume`, `vol_ccy`, `vol_ccy_quote`, `confirm` | `ingest_okx.py` |
| Raw | `raw/fred/series_id=…/dt=…/` | `value`, `realtime_start`, `realtime_end` | `ingest_fred.py` |
| Silver | `silver/okx_daily` | raw OKX columns, partitioned by `inst_id`, `dt` | `10_silver_okx.sql` |
| Silver | `silver/fred_daily` | raw FRED columns, partitioned by `series_id`, `dt` | `15_silver_fred.sql` |
| Gold | `gold/btc_vix_daily` | `dt`, `inst_id`, `btc_close_usdt`, `btc_log_ret`, `btc_roll20d_logret_vol`, `vix_close` | `20_gold_btc_vix.sql` |

## Quick start (Docker)

**Prerequisites:** Docker Compose v2, ~8GB+ RAM free, a [FRED API key](https://fred.stlouisfed.org/docs/api/api_key.html).

1. Copy the env template and set secrets:

   ```bash
   cd quant-lakehouse
   cp .env.example .env
   # Edit .env: FRED_API_KEY=... (optional: AIRFLOW__CORE__FERNET_KEY)
   ```

2. On Linux/macOS, match the host user id for volume mounts (optional but avoids permission noise):

   ```bash
   export AIRFLOW_UID=$(id -u)
   ```

3. Build and start:

   ```bash
   docker compose build
   docker compose up -d
   ```

4. Open the **Airflow UI:** [http://localhost:8080](http://localhost:8080), `admin` / `admin` (change in production).

5. **MinIO console:** [http://localhost:9001](http://localhost:9001), user/pass default `minio` / `minio12345` (override via `.env`).

6. In Airflow, open DAG **`quant_lakehouse_okx_fred`**:
   - If the toggle shows **Paused**, click it so the DAG is **On**.
   - Click **Trigger DAG** (play button on the right).

   `docker compose up` only starts containers; it does not load MinIO. The bucket `quant-lake` is created on the first successful ingest. With a `@daily` schedule, Airflow may not run anything until the next schedule tick unless you trigger manually.

7. After a minute, refresh MinIO → bucket `quant-lake` → prefixes `raw/`, `silver/`, `gold/`.

### Troubleshooting: "MinIO is empty" or "Airflow has no data"

| Symptom | What is going on |
|--------|------------------|
| MinIO shows no buckets | No ingest has succeeded yet. Airflow does not write to MinIO until `ingest_okx` / `ingest_fred` run. |
| DAG is paused | Turn the pause toggle off (or set `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false` in compose; already set for this project after `compose up` picks up the change). |
| Waiting for schedule | `@daily` will not necessarily run immediately. Use **Trigger DAG**. |
| `ingest_fred` fails / **Up For Retry** | Almost always a missing `FRED_API_KEY` in `.env`, or containers not recreated after editing `.env`. Fix the key, run `docker compose up -d`, then clear the failed task or trigger a new DAG run. |
| `spark_silver_*` **Up For Retry** | If `docker compose build --no-cache` failed on Apple Silicon (log shows `java-17-openjdk-amd64 missing` but only `...-arm64` exists), you were still running an old image after `up -d`. The Dockerfile now sets `JAVA_HOME=/opt/java/current` via a symlink to the real JDK. Run `docker compose build` until it finishes without ERROR, then `docker compose up -d`. Also confirm `ingest_okx` succeeded so `raw/okx` exists in MinIO. |
| Wrong MinIO login | Use the same `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` as in `.env` (defaults `minio` / `minio12345`). |

To see errors: Airflow UI → DAG → failed task → **Log**.

### Bucket name

Compose defaults `S3_BUCKET=quant-lake`. The SQL files under `spark/sql/` are written with `s3a://quant-lake/...`; `scripts/run_spark_sql.sh` replaces `quant-lake` with `$S3_BUCKET` before running them, and the ingest scripts read `S3_BUCKET` too. The Hive DDL in `hive/ddl/` is not templated, so update its `LOCATION` paths by hand if you change the bucket.

### Hive DDL on a real cluster

After partitions exist:

```sql
MSCK REPAIR TABLE quant_raw.okx_candles;
MSCK REPAIR TABLE quant_raw.fred_observations;
```

Run the statements in `hive/ddl/` with your Hive / Beeline client and S3A config.

## Project structure

```text
quant-lakehouse/
├── dags/quant_lakehouse_dag.py   Airflow DAG
├── scripts/
│   ├── ingest_okx.py             OKX candles → MinIO
│   ├── ingest_fred.py            FRED observations → MinIO
│   └── run_spark_sql.sh          spark-sql with S3A → MinIO
├── spark/
│   ├── conf/spark-defaults.conf
│   └── sql/                      silver, gold and QC SQL
├── hive/ddl/                     external table DDL (portfolio and EMR-style runs)
├── Dockerfile.airflow            Airflow image with Java 17, Spark and S3A jars
├── docker-compose.yml
└── .env.example
```

## Tech stack

- **Orchestration:** Apache Airflow 2.8.1 (Python 3.11 image), LocalExecutor, Postgres 16 metadata database
- **Processing:** Apache Spark 3.5.1 SQL with `hadoop-aws` 3.3.4 for S3A
- **Storage:** MinIO (S3-compatible), Parquet
- **Ingest:** Python with `requests`, `pandas` and `boto3`
- **Catalogue:** Hive-compatible external table DDL
- **Runtime:** Docker Compose v2

## Licence and data

- Code is released under the [MIT License](LICENSE).
- OKX and FRED data are subject to their respective terms; do not redistribute bulk downloads from this project. This repo holds code and configs only.
