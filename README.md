# E-commerce Big Data Platform — REES46 Lambda Lakehouse

Nền tảng dữ liệu cho sàn TMĐT xây trên **một nguồn duy nhất**: clickstream REES46
(*eCommerce behavior data from multi category store*, ~285M event, 10/2019–04/2020).
Hai luồng xử lý chạy song song trên cùng dữ liệu:

- **Hot path (speed)**: Kafka → Spark Structured Streaming → ClickHouse/Redis → Grafana, Recommend API (độ trễ giây).
- **Cold path (batch)**: Kafka Connect → MinIO landing → Delta Bronze/Silver (Spark) → Gold (dbt-trino) → Superset, ML (theo ngày).
- **Reconciliation** so sánh batch ↔ speed mỗi giờ để đo độ chính xác của speed layer.

```mermaid
flowchart LR
  CSV[(REES46 CSV)] --> P[Replay producer<br/>Avro + chaos] --> K[[Kafka<br/>ecom.clickstream.v1]]
  K --> SS[Spark Streaming<br/>funnel · trending · session state · bot · revenue]
  SS --> CH[(ClickHouse)] --> G[Grafana]
  SS --> R[(Redis)] --> API[Recommend API]
  K --> KC[Kafka Connect S3 sink] --> L[(MinIO landing)]
  L --> B[Bronze Delta] --> S[Silver Delta] --> D[dbt-trino Gold] --> SUP[Superset]
  S --> ML[Spark ML + MLflow] --> R
  S -. reconciliation .- CH
  AF{{Airflow 3}} -.-> B & S & D & ML
```

## Quick start

```bash
make init                 # .env (+ Fernet key), build images  (~10–15 phút lần đầu)
make download && make sample   # REES46 từ Kaggle -> data/raw, tạo sample 1% -> data/sample
make up-core              # Kafka, Schema Registry, MinIO, Postgres, Redis, ClickHouse
make up-stream            # Kafka Connect + Spark + streaming jobs
make replay               # bắt đầu phát lại REES46 (REPLAY_SPEED trong .env)
make up-batch up-bi up-ml # Trino/HMS/Airflow, Grafana/Superset/Jupyter, MLflow/API
make smoke                # kiểm tra end-to-end
```

| UI | URL | Đăng nhập |
|---|---|---|
| Grafana (real-time) | http://localhost:3000 | admin / admin123 |
| Airflow | http://localhost:8091 | (SimpleAuthManager – all admins) |
| Superset (batch BI) | http://localhost:8088 | admin / admin123 |
| Spark master / driver | http://localhost:8080 · :4040 | – |
| Trino | http://localhost:8090 | user bất kỳ |
| MinIO console | http://localhost:9001 | minioadmin / minioadmin123 |
| Kafka UI (`--profile obs`) | http://localhost:8085 | – |
| MLflow | http://localhost:5000 | – |
| Recommend API (OpenAPI) | http://localhost:8000/docs | – |
| Jupyter | http://localhost:8888 | token `ecom` |

> Cần Docker ≥ 24 với Compose v2, **≥ 16 GB RAM** cho Docker khi chạy toàn bộ (core + stream ≈ 8 GB).

## Tài liệu

- **[docs/IMPLEMENTATION_GUIDE.md](docs/IMPLEMENTATION_GUIDE.md)** — hướng dẫn triển khai chi tiết từng flow, data contract, vận hành, roadmap nhóm.
- [docs/adr/](docs/adr/) — các quyết định kiến trúc (scope REES46, Delta path-based, định nghĩa order, Airflow 3 + dbt, thu gọn phạm vi cho môn học).

## Cấu trúc repo (rút gọn)

```
infra/          # Dockerfile + config cho từng hạ tầng (spark, airflow, trino, clickhouse, ...)
schemas/        # data contracts: Avro (Kafka), JSON schema (alerts)
libs/ecom_common/   # code dùng chung: config, spark session, table registry, transforms, features
services/       # long-running apps: clickstream-producer, recommend-api
pipelines/      # streaming/ · batch/ · quality/ · dbt/ · ml/
orchestration/airflow/  # DAGs + helpers
scripts/  tests/  notebooks/  docs/
```

## Phát triển

Môi trường local quản lý bằng [uv](https://docs.astral.sh/uv/) (`pyproject.toml` + `uv.lock`, Python 3.11 pin trong `.python-version`):

```bash
uv sync                      # tạo .venv: nhóm dev + runtime + dbt (thêm --group load cho locust)
uv run ruff check .
uv run pytest
cd pipelines/dbt && uv run dbt parse --profiles-dir .
uv run pre-commit install
```

- Test PySpark cần **Java 17** (`JAVA_HOME`); Java 21 lỗi Arrow `DirectByteBuffer`. Fixture `spark` (local + Delta) ở `tests/conftest.py`.
- **Windows**: thêm `HADOOP_HOME` trỏ tới thư mục có `bin/winutils.exe` + `hadoop.dll` (Hadoop 3.3.x) và đưa `%HADOOP_HOME%\bin` vào `PATH`, nếu không Spark không ghi được file local.
- Airflow không cài trong venv này (không chạy native trên Windows) — test DAG chạy trong container/CI (job `airflow-dags`).
- Thêm/đổi dependency dev: sửa `pyproject.toml` rồi `uv lock`; giữ `requirements-dev.txt` khớp vì CI vẫn cài từ file đó.
