# Kiến trúc & tiến độ — E-commerce Big Data Platform

> Tài liệu tổng quan: hệ thống gồm những luồng nào, code xử lý dữ liệu ra sao ở từng bước, và **đến nay (07/12/2026) đã chạy được tới đâu**.
> Chi tiết vận hành xem [IMPLEMENTATION_GUIDE.md](IMPLEMENTATION_GUIDE.md); các quyết định kiến trúc xem [adr/](adr/).
> **Bản vẽ draw.io có logo công nghệ** (5 trang: kiến trúc tổng thể · ingestion · speed layer · batch layer · reconciliation): [diagrams/architecture.drawio](diagrams/architecture.drawio). Mở bằng app.diagrams.net hoặc extension Draw.io của VS Code; sinh lại bằng `python docs/diagrams/build_drawio.py`.

**Chú giải màu dùng trong mọi sơ đồ**

| Màu | Ý nghĩa |
|---|---|
| 🟩 xanh lá | Đã chạy end-to-end trên dữ liệu thật, có số liệu kiểm chứng |
| 🟦 xanh dương | Hạ tầng đang chạy / phục vụ các luồng khác |
| ⬜ xám, viền đứt | Đã có code nhưng **chưa chạy** (hoặc đề xuất cắt theo ADR-0005) |

---

## 1. Kiến trúc tổng thể

Một nguồn dữ liệu duy nhất (clickstream REES46) đi theo **hai đường song song**: hot path cho chỉ số thời gian thực (độ trễ giây), cold path làm *nguồn sự thật* theo ngày. **Reconciliation** so hai đường mỗi giờ để đo độ chính xác của speed layer: kiến trúc **Lambda**, trong đó speed layer viết theo kiểu Kappa (một log Kafka duy nhất).

Sơ đồ tổng thể chỉ vẽ phần đang thực sự dùng. ML, Recommend API và Redis (được ghi nhưng chưa có gì đọc) xem ở §3 và §7.

```mermaid
flowchart LR
  classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332,stroke-width:1.5px
  classDef infra fill:#dbe4ff,stroke:#3b5bdb,color:#1c2a6b,stroke-width:1.5px
  classDef todo fill:#f1f3f5,stroke:#868e96,color:#495057,stroke-dasharray:5 4
  classDef recon fill:#fff3bf,stroke:#e67700,color:#5c3c00,stroke-width:2px

  subgraph ING["① Nguồn & ingestion"]
    direction TB
    CSV[("REES46 CSV<br/>285M event<br/>10/2019–04/2020")]
    P["Replay producer<br/>Avro · Schema Registry<br/>rate limit · chaos"]
    K[["Kafka KRaft<br/>ecom.clickstream.v1"]]
    CSV --> P --> K
  end

  subgraph SPEED["② Speed layer · độ trễ giây"]
    direction LR
    SS["Spark Structured Streaming<br/>watermark 2' · dedup event_id<br/>Q1 funnel · Q2 trending<br/>Q3 cart abandon · Q4 bot · revenue"]
    CH[("ClickHouse<br/>realtime.rt_*")]
    SS --> CH
  end

  subgraph BATCH["③ Batch layer · theo ngày · Airflow 3"]
    direction LR
    KC["Kafka Connect<br/>S3 sink"] --> L[("MinIO<br/>landing")] --> B["Bronze<br/>Delta"] --> S["Silver<br/>DQ · dedup · SCD2"] --> G["Gold<br/>dbt-trino · Trino + HMS"]
  end

  RECON{{"④ Reconciliation<br/>batch ↔ stream mỗi giờ"}}

  subgraph SERVE["⑤ Phục vụ"]
    direction TB
    GF["Grafana<br/>real-time"]
    SUP["Superset<br/>KPI · speed · đối soát"]
  end

  K --> SS
  K --> KC
  CSV -. "bulk_backfill<br/>(lịch sử 2019)" .-> B
  CH --> GF
  G --> SUP
  CH --> RECON
  S --> RECON
  RECON --> SUP

  class CSV,P,K,SS,CH,KC,L,B,S,G,SUP done
  class GF infra
  class RECON recon
```

| Khối | Công nghệ | Thư mục code |
|---|---|---|
| Producer | Python, confluent-kafka, Avro | [services/clickstream-producer/](../services/clickstream-producer/) |
| Speed layer | Spark 3.5 Structured Streaming, ClickHouse, Redis | [pipelines/streaming/](../pipelines/streaming/) |
| Batch layer | Spark + Delta Lake, dbt-trino, Trino, Hive Metastore, MinIO | [pipelines/batch/](../pipelines/batch/), [pipelines/dbt/](../pipelines/dbt/) |
| Chất lượng dữ liệu | Expectation tự viết + quarantine | [pipelines/quality/](../pipelines/quality/) |
| Điều phối | Airflow 3.3 (LocalExecutor, Assets) | [orchestration/airflow/](../orchestration/airflow/) |
| BI | Superset (batch), Grafana (real-time) | [scripts/superset_batch_dashboard.py](../scripts/superset_batch_dashboard.py), [infra/grafana/](../infra/grafana/) |
| ML / serving | Spark ML, scikit-learn, MLflow, FastAPI | [pipelines/ml/](../pipelines/ml/), [services/recommend-api/](../services/recommend-api/) |
| Code dùng chung | config, Spark session, registry bảng, transform | [libs/ecom_common/](../libs/ecom_common/) |

---

## 2. Luồng ① Ingestion — phát lại REES46 vào Kafka

```mermaid
flowchart LR
  classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
  classDef chaos fill:#fff3bf,stroke:#e67700,color:#5c3c00

  R["reader.py<br/>đọc CSV theo chunk"] --> T["transform.py<br/>event_time → 'now' timeline<br/>event_id = sha256(natural key)"]
  T --> RL["rate_limiter.py<br/>REPLAY_SPEED"]
  RL --> C{"chaos.py<br/>(chỉ khi test)"}
  C -->|bình thường| PUB["publisher.py<br/>Avro + Schema Registry<br/>key = user_id"]
  C -->|"late: giữ lại, gửi sau"| PUB
  C -->|"dup: gửi 2 lần cùng event_id"| PUB
  C -->|"bot: 50–200 view / 10 s<br/>user_id ≥ 2·10⁹"| PUB
  PUB --> K[["Kafka<br/>ecom.clickstream.v1"]]
  K --> KC["Kafka Connect S3 sink<br/>parquet, partition theo ngày ingest"] --> L[("s3a://landing")]

  class R,T,RL,PUB,K,KC,L done
  class C chaos
```

Cách code xử lý:

- **Hai timeline.** Producer dời `event_time` gốc (2019) sang "bây giờ" để speed layer thấy dữ liệu như live. Dữ liệu lịch sử nạp bằng `bulk_backfill` thì giữ nguyên thời gian 2019 và gắn `_source='bulk_csv'`. Vì vậy mọi chart/đối soát đều lọc theo timeline (§6).
- **`event_id` tất định.** Là sha256 của natural key, nên một sự kiện bị gửi lại vẫn có cùng id. Nhờ đó speed layer và batch dedup được độc lập với nhau.
- **Chaos có ground truth.** Mỗi bản ghi chaos mang `chaos_tag`; user bot có `user_id ≥ 2·10⁹`. Nhờ vậy đo được precision của Q4 và số event trễ chính xác.
- **Landing phân vùng theo thời điểm đến.** Event trễ rơi vào partition của ngày nó *đến*, nên không bao giờ mất vì "partition đã đóng".

---

## 3. Luồng ② Speed layer — Spark Structured Streaming

Mặc định cả 6 job chạy chung **một** Spark application ([run.py](../pipelines/streaming/run.py)) để tiết kiệm RAM, nhưng mỗi job có checkpoint riêng nên tách ra chạy độc lập được.

```mermaid
flowchart LR
  classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
  classDef todo fill:#f1f3f5,stroke:#868e96,color:#495057,stroke-dasharray:5 4
  classDef store fill:#dbe4ff,stroke:#3b5bdb,color:#1c2a6b

  K[["Kafka"]] --> PARSE["common.py<br/>giải mã Avro · event bị lỗi → DLQ<br/>withWatermark 2' · dropDuplicatesWithinWatermark(event_id)"]

  PARSE --> F["Q1 funnel.py<br/>tumbling 1' × category_l1<br/>UPDATE"]
  PARSE --> TR["Q2 trending.py<br/>sliding 10' / 1'<br/>điểm: view 1 · cart 3 · buy 5"]
  PARSE --> SST["Q3 session_state.py<br/>applyInPandasWithState<br/>timeout 30' → cart abandon"]
  PARSE --> BOT["Q4 bot_detection.py<br/>tumbling 10'' · z-score > 3<br/>và ≥ 20 event · APPEND"]
  PARSE --> REV["revenue.py<br/>stream–static join<br/>dim_product SCD2 (Delta)"]
  PARSE --> SESS["sessionization.py<br/>session window 30'"]

  F --> CH1[("rt_funnel_1m")]
  TR --> RD[("Redis trending:{cat}")]
  TR --> CH2[("rt_trending_10m")]
  SST --> CH3[("rt_cart_abandon")]
  BOT --> CH4[("rt_bot_alerts")]
  BOT --> KA[["Kafka alerts → bronze.alerts_bot"]]
  REV --> CH5[("rt_purchases")]
  SESS --> CH6[("rt_sessions")]

  CH1 & CH5 --> V["view v_revenue_1m · v_funnel_last_5m<br/>v_consistency_1m"] --> GF["Grafana"]

  class PARSE,F,TR,SST,BOT,REV done
  class SESS todo
  class CH1,CH2,CH3,CH4,CH5,CH6,RD,KA,V,GF store
```

| Job | Câu hỏi nghiệp vụ | Kỹ thuật chính | Ghi vào |
|---|---|---|---|
| `funnel` | Q1: funnel view→cart→purchase theo ngành hàng, từng phút | tumbling window, UPDATE + ReplacingMergeTree | `rt_funnel_1m` |
| `trending` | Q2: top sản phẩm hot 10 phút gần nhất | sliding window, điểm có trọng số, top-K | Redis + `rt_trending_10m` |
| `session_state` | Q3: phiên bỏ giỏ hàng | stateful tự viết (RocksDB), event-time timeout | `rt_cart_abandon` |
| `bot_detection` | Q4: phát hiện bot | z-score trong window 10 s, APPEND để mỗi window chỉ chấm điểm một lần | `rt_bot_alerts`, Kafka alerts |
| `revenue` | doanh thu real-time có thuộc tính sản phẩm | đọc lại dim SCD2 trong `foreachBatch`, thấy phiên bản mới mà không cần restart | `rt_purchases` |
| `sessionization` | KPI phiên (đã đóng) | session window | `rt_sessions` (ADR-0005 đề xuất bỏ) |

Event đến sau watermark sẽ bị **bỏ có chủ đích** ở hot path và được batch thu hồi. Phần chênh lệch đó chính là thứ reconciliation đo được.

---

## 4. Luồng ③ Batch layer — medallion trên Delta Lake

DAG `medallion_daily` chạy lúc 02:00 UTC, xử lý ngày D-1. Mọi bước đều **idempotent**: chạy lại cùng ngày thì cho cùng kết quả.

```mermaid
flowchart LR
  classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
  classDef gate fill:#ffe3e3,stroke:#c92a2a,color:#5c1111
  classDef reg fill:#dbe4ff,stroke:#3b5bdb,color:#1c2a6b

  L[("landing")] --> BL["bronze_load<br/>replaceWhere ingest_date"]
  BF[("CSV lịch sử")] -. bulk_backfill .-> BRZ
  BL --> BRZ[("bronze.clickstream")] --> RB["register_bronze<br/>(HMS)"]

  RB --> SE["silver_events"]
  subgraph SILVER["silver (Spark)"]
    SE --> DQ{"DQ gate<br/>lỗi > 5% → dừng"}
    DQ -->|hỏng| Q[("quarantine")]
    DQ -->|hợp lệ| SEV[("silver.events<br/>MERGE insert-only")]
    SE --> BU[("silver.bot_users")]
    SE --> DQR[("silver.dq_results")]
    SEV --> SSN["silver_sessions<br/>MERGE upsert ±1 ngày"]
    SEV --> SCD["silver_products_scd2<br/>MERGE staged updates<br/>depends_on_past"]
  end

  SSN & SCD --> RS["register_silver"] --> SEED["dbt seed<br/>holidays"] --> DBT["dbt build<br/>models + 54 tests"]
  DBT --> MT["maintenance<br/>OPTIMIZE + Z-ORDER"] --> REC["reconciliation<br/>batch ↔ ClickHouse"]

  class BL,BRZ,SE,SEV,SSN,SCD,SEED,DBT,MT,REC,BU,DQR done
  class DQ,Q gate
  class RB,RS reg
```

**Silver: những việc quan trọng nhất** ([silver_events.py](../pipelines/batch/silver_events.py))

1. **DQ gate** ([checks.py](../pipelines/quality/checks.py)): kiểm tra từng dòng. Dòng hỏng đi vào quarantine kèm lý do `_dq_failed`. Nếu tỷ lệ hỏng vượt 5% thì task fail và Gold **không** bị build lại từ dữ liệu bẩn.
2. **Conform**: ép kiểu, chuẩn hoá brand, tách `category_l1..l3`, tính `event_date` và cờ `arrived_late`.
3. **Bot**: hợp alert online (Q4) với rule offline (event/phút), rồi MERGE vào `silver.bot_users`.
4. **Dedup theo natural key** rồi MERGE insert-only. Event trễ vài ngày vẫn được ghép đúng vào `event_date` của nó.

**SCD Type 2 cho sản phẩm** ([silver_products_scd2.py](../pipelines/batch/silver_products_scd2.py)): giá, brand và ngành của REES46 đổi theo thời gian. Mỗi ngày so hash thuộc tính với phiên bản hiện tại; nếu khác thì đóng bản cũ và mở bản mới **trong một lệnh MERGE nguyên tử**. Vì vậy các ngày phải chạy theo thứ tự.

**Gold: dbt-trino** ([pipelines/dbt/models](../pipelines/dbt/models/))

```mermaid
flowchart LR
  classDef stg fill:#e7f5ff,stroke:#1971c2,color:#0b3a66
  classDef core fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
  classDef mart fill:#fff3bf,stroke:#e67700,color:#5c3c00
  classDef todo fill:#f1f3f5,stroke:#868e96,color:#495057,stroke-dasharray:5 4

  E[("silver.events")] --> SE["stg_events"]
  P[("silver.products_scd2")] --> SP["stg_products"]
  S[("silver.sessions")] --> SS["stg_sessions"]

  SE --> FE["fact_events"] & FOI["fact_order_items"]
  FOI --> FO["fact_orders"]
  SS --> FS["fact_sessions"]
  SP --> DP["dim_product"] & DC["dim_category"]
  DD["dim_date + holidays"]
  DU["dim_user"]

  FO --> M1["mart_daily_sales"]
  FE --> M2["mart_funnel_daily"]
  FE --> M3["mart_category_trends"]
  DP --> M4["mart_price_changes"]
  DU --> M5["mart_customer_segments"]
  FE --> F1["feat_user_offline"] & F2["feat_session_training"]

  class SE,SP,SS stg
  class FE,FOI,FO,FS,DP,DC,DD,DU core
  class M1,M2,M3,M4 mart
  class M5,F1,F2 todo
```

- Định nghĩa đơn hàng (ADR-0003): mỗi purchase event là một order line, gộp thành order theo `(user_session, user_id)`. `fact_orders` là nguồn duy nhất cho doanh thu/số đơn trên dashboard.
- `fact_events` incremental với lookback **riêng cho từng `source_system`**, nên dữ liệu replay ("now") và bulk (2019) không chặn lẫn nhau.
- Test: `unique`/`not_null`/quan hệ, `non_negative`, `one_current_version` (SCD2) và `assert_orders_match_purchase_events`.

---

## 5. Luồng ④ Reconciliation — đo độ chính xác của speed layer

```mermaid
flowchart LR
  classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
  B[("silver.events<br/>_source = kafka_connect<br/>giữ cả bot")] --> AGG1["gộp theo giờ:<br/>views · carts · purchases · revenue"]
  C[("ClickHouse<br/>rt_funnel_1m · rt_purchases")] --> AGG2["gộp theo giờ"]
  AGG1 & AGG2 --> CMP{"so từng (giờ, metric)"}
  CMP --> ST["status<br/>ok ≤ 2% · warn<br/>no_stream · partial · no_batch"]
  ST --> M[("gold.mart_reconciliation")] --> SUP["Superset:<br/>bảng + biểu đồ độ lệch"]
  class B,C,AGG1,AGG2,CMP,ST,M,SUP done
```

- Chỉ so các dòng đã đi qua Kafka. Dữ liệu bulk không bao giờ có mặt ở stream nên được loại.
- `no_stream`, `partial` và `no_batch` đánh dấu những giờ một phía không có dữ liệu, hoặc có dữ liệu không trọn giờ (ví dụ stream bắt đầu giữa giờ). Các giờ này bị loại khỏi phép tính độ lệch để không làm sai số liệu.
- `late_events` (đếm từ `arrived_late`) giải thích phần chênh lệch: đó là event batch có mà stream đã bỏ vì đến sau watermark.

---

## 6. Hai timeline dữ liệu

```mermaid
timeline
  title Dữ liệu nằm ở đâu trên trục thời gian
  2019-10 : bulk_backfill — CSV gốc, _source = bulk_csv
          : 01–03/10 đã có trong Gold
          : 04–07/10 mới tới Silver (Gold lỗi)
  2026-11-30 : replay qua Kafka + chaos, _source = kafka_connect
             : speed layer + reconciliation
```

Các chart kinh doanh trên Superset lọc `< 2021-01-01` (timeline lịch sử). Các chart speed layer và đối soát dùng timeline replay.

---

## 7. Luồng ⑤ ML & serving (có code, chưa chạy)

```mermaid
flowchart LR
  classDef todo fill:#f1f3f5,stroke:#868e96,color:#495057,stroke-dasharray:5 4
  S[("silver / gold features")] --> SEG["segmentation<br/>RFM + K-means"] --> DU["dim_user + segment"]
  S --> PI["purchase_intent<br/>HistGradientBoosting<br/>MLflow alias champion"]
  S --> ALS["als_recommender<br/>Spark ALS"] --> BS["batch_scoring"] --> UR[("ml.user_recs")] & RR[("Redis recs:{user}")]
  RR --> API["Recommend API<br/>FastAPI + reranker trending"]
  class SEG,DU,PI,ALS,BS,UR,RR,API todo
```

DAG `ml_weekly` chạy thứ Hai 04:00 UTC. Theo [ADR-0005](adr/) (đang review), phạm vi môn học chỉ giữ **RFM + ALS offline**; intent model và API real-time chuyển sang hướng phát triển.

---

## 8. Điều phối (Airflow 3)

| DAG | Lịch | Việc làm | Trạng thái |
|---|---|---|---|
| `medallion_daily` | 02:00 UTC hằng ngày | landing → bronze → silver → gold → maintenance → reconciliation | 🟩 chạy thành công: 01–03/10/2019, 30/11/2026 (replay) |
| `bulk_backfill` | thủ công, conf `input` | CSV → Bronze | 🟩 01–03/10 · 🟥 04–07/10 lỗi ở `dbt build` |
| `maintenance_weekly` | Chủ nhật 05:00 | VACUUM 168h (OPTIMIZE đã chạy hằng ngày) | ⬜ chưa tới lịch |
| `ml_weekly` | thứ Hai 04:00 | segmentation → intent → ALS → scoring | ⬜ chưa chạy |

Các task Spark dùng `SparkSubmitOperator` (client mode, driver nằm trong container Airflow, có venv riêng `/opt/spark-venv`). Gold phát ra Airflow **Asset** `s3a://lakehouse/gold`, dùng để kích hoạt các DAG phía sau.

---

## 9. Tiến độ & kết quả đã kiểm chứng

### 9.1 Bảng tiến độ

| Hạng mục | Trạng thái | Bằng chứng |
|---|---|---|
| Hạ tầng Docker (Kafka, SR, Connect, MinIO, Spark, ClickHouse, Redis, HMS, Trino, Airflow, Superset, Grafana) | 🟩 xong | Stack chạy ổn định; các lỗi hạ tầng đã sửa trong PR #2 |
| Producer replay + chaos | 🟩 xong | Chaos replay 30/11/2026 |
| Speed layer Q1–Q4 + revenue | 🟩 xong | Số Q3/Q4 và độ lệch reconciliation (§9.2) |
| Sessionization streaming | ⬜ có code | ADR-0005 đề xuất cắt |
| Batch Bronze → Silver → Gold | 🟩 xong | Gold 01–03/10 khớp CSV tuyệt đối; dbt 54/54 test pass; DQ 0 dòng lỗi |
| Backfill 04–07/10/2019 | 🟥 lỗi ở Gold | 5.266.439 dòng CSV đã vào Bronze và Silver; `fact_events` vượt giới hạn bộ nhớ Trino (`EXCEEDED_LOCAL_MEMORY_LIMIT`, 2,44 GB) |
| Reconciliation | 🟩 xong | `gold.mart_reconciliation` ngày 30/11/2026 |
| Dashboard Superset (4 trang: doanh thu · hành vi khách hàng · bỏ giỏ & bot · chất lượng & đối soát) | 🟩 xong | [scripts/superset_batch_dashboard.py](../scripts/superset_batch_dashboard.py) |
| Dashboard Grafana real-time | 🟦 đã provision | [realtime_overview.json](../infra/grafana/dashboards/realtime_overview.json) |
| ML (RFM, ALS) | ⬜ chưa chạy | |
| Recommend API | ⬜ chưa chạy | ADR-0005: hướng phát triển |
| Benchmark (2 bài) | ⬜ chưa làm | |
| Báo cáo / slide | ⬜ đang soạn | Có bản nháp nội dung batch flow |

### 9.2 Số liệu thật

**Batch: Gold khớp nguồn** (doanh thu theo `fact_orders`)

| Ngày | Doanh thu (USD) |
|---|---|
| 2019-10-01 | 6.275.579,06 |
| 2019-10-02 | 6.213.628,53 |
| 2019-10-03 | 6.233.782,98 |

**Speed layer: chaos replay 30/11/2026**

| Chỉ số | Kết quả |
|---|---|
| Q3: phiên bỏ giỏ hàng được cảnh báo | 2.018 |
| Q4: user bị gắn cờ bot | 268, **precision 99,3 %** (đối chiếu ground truth `user_id ≥ 2·10⁹`) |
| Độ trễ trung bình khi chạy tải chaos | ~215 s |

**Reconciliation 30/11/2026** (chỉ tính các giờ `ok`/`warn`)

| Metric | Batch | Stream | Lệch cả ngày | Giờ lệch nhất |
|---|---:|---:|---:|---:|
| views | 593.909 | 583.926 | 1,68 % | 2,22 % |
| revenue | 3.624.558 | 3.564.504 | 1,66 % | 1,66 % |
| purchases | 11.296 | 11.112 | 1,63 % | 1,63 % |
| carts | 9.389 | 9.244 | 1,54 % | 1,54 % |
| purchases_enriched | 11.296 | 11.260 | 0,32 % | 0,32 % |

11.152 event đến sau watermark giải thích phần chênh lệch: hot path bỏ có chủ đích, batch thu hồi đủ. Đây là bằng chứng định lượng cho đánh đổi **tốc độ ↔ độ chính xác** của kiến trúc Lambda.

### 9.3 Việc tiếp theo

1. Sửa lỗi bộ nhớ của `fact_events`, chạy lại Gold cho 04–07/10, rồi chạy lại `python -I scripts/superset_batch_dashboard.py` để dashboard hiển thị 7 ngày.
2. Merge PR #3 (ADR-0005) sau khi nhóm review.
3. Chạy ML tối thiểu: RFM + ALS offline trên 7 ngày lịch sử.
4. Làm 2 benchmark (đề xuất: throughput/độ trễ speed layer theo `REPLAY_SPEED`; thời gian medallion theo số ngày).
5. Hoàn thiện báo cáo/slide từ các số liệu ở mục 9.2.
