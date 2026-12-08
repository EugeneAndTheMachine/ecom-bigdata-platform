# Hướng dẫn viết report: CO4033 Big Data Analytics and Business Intelligence (HK 261)

> Nguồn đề bài: file `ASSESSMENT_details.xlsx`, các tab *Submission Requirements* và *Project Assessment Criteria*. Hai tab *Midterm* và *Final Exam* là kế hoạch thi, không ảnh hưởng đến report.
> Đề tài: **Xây dựng nền tảng dữ liệu lớn theo kiến trúc Lambda hỗ trợ ra quyết định thời gian thực và theo lô cho thương mại điện tử dựa trên dữ liệu hành vi REES46**.
> Cập nhật: 08/12/2026, còn 12 ngày đến hạn nộp.
> Report viết bằng tiếng Anh, dùng template LaTeX 7 chương.

## 0. Cách đọc trạng thái

Trạng thái kỹ thuật lấy từ tài liệu kiến trúc của dự án (§9, cập nhật 07/12/2026) và từ mã nguồn trong bản zip. Hệ thống không được chạy lại khi viết guide này.

| Nhãn | Nghĩa | Được viết trong report thế nào |
|---|---|---|
| **[Đã chạy]** | Đã chạy và có bằng chứng | Viết như kết quả, kèm số và cách đo |
| **[Chưa kiểm chứng]** | Có code, chưa chạy hoặc chưa có bằng chứng | Chỉ mô tả thiết kế, hoặc chạy trước rồi viết |
| **[Chưa làm]** | Chưa có | Đưa vào Limitations hoặc Future Work |
| **[Lỗi]** | Đã chạy và thất bại | Nêu trong Limitations, kèm nguyên nhân |

### Phạm vi đã chốt

- Lớp ML (RFM/K-means, purchase intent, ALS, MLflow) và Recommend API **không triển khai kịp**. Mã trong `pipelines/ml/` và `services/recommend-api/` chỉ được nhắc ở Future Work.
- Câu hỏi nghiệp vụ giữ nguyên số thứ tự: report trả lời **Q1–Q5 và Q8**; Q6 (phân khúc RFM) và Q7 (gợi ý sản phẩm) chuyển sang Future Work.
- Chỉ dùng REES46. CDC và API ngoài đã loại (ADR-0001).

### Trạng thái dự án

| Hạng mục | Trạng thái | Bằng chứng hoặc ghi chú |
|---|---|---|
| Hạ tầng Docker Compose (Kafka, Schema Registry, Connect, MinIO, Spark, ClickHouse, Redis, HMS, Trino, Airflow, Superset, Grafana) | [Đã chạy] | Stack chạy ổn định |
| Replay producer và chaos injection | [Đã chạy] | Chaos replay 30/11/2026 |
| Speed layer: Q1–Q4 và revenue | [Đã chạy] | Số Q3, Q4 và bảng đối soát (mục 7) |
| Streaming sessionization (`sessions_closed`) | [Chưa kiểm chứng] | Tài liệu đề xuất cắt; code vẫn bật khi `STREAMING_JOBS=all` |
| Batch Bronze → Silver → Gold | [Đã chạy] | Doanh thu Gold 01–03/10/2019 khớp CSV; dbt 54/54 test pass; DQ 0 dòng lỗi |
| Backfill 04–07/10/2019 | [Lỗi] ở Gold | 5.266.439 dòng đã vào Bronze và Silver; `fact_events` vượt giới hạn bộ nhớ Trino (`EXCEEDED_LOCAL_MEMORY_LIMIT`, 2,44 GB) |
| Reconciliation | [Đã chạy] | `gold.mart_reconciliation`, ngày 30/11/2026 |
| Dashboard Superset (14 chart) | [Đã chạy] | `scripts/superset_batch_dashboard.py` |
| Dashboard Grafana (9 panel) | [Chưa kiểm chứng] | Mới provision từ `infra/grafana/dashboards/realtime_overview.json` |
| Bộ lọc trên dashboard | [Chưa làm] trong code | Script Superset không tạo filter, dashboard Grafana không có biến |
| EDA (`notebooks/01_eda_rees46.ipynb`) | [Chưa kiểm chứng] | Notebook trong zip không có output |
| Benchmark hiệu năng | [Chưa làm] | |
| So sánh định lượng với giải pháp thay thế | [Chưa làm] | |

**Quy mô dữ liệu.** 285 triệu event là kích thước của cả bộ REES46 (10/2019 – 04/2020). Phần đã xử lý theo bằng chứng hiện có là các ngày đầu tháng 10/2019 (batch) và đợt replay ngày 30/11/2026 (stream). Report phải tách rõ hai con số này, không viết như thể đã xử lý 285 triệu event.

---

## 1. Đề bài yêu cầu gì

### 1.1 Nộp bài

| Mục | Yêu cầu |
|---|---|
| Nơi nộp | LMS |
| Hạn | **23:00, 20/12/2026** |
| Bộ nộp cuối | (1) Report **PDF**, (2) Slide **PDF**, (3) Video demo ứng dụng **MP4, 20–30 phút** |
| Mọi file | Phải ghi **số nhóm** và **MSSV từng thành viên** |
| Slide báo cáo giữa kỳ | PDF, nộp trước 1 ngày (sáng thứ Hai), cho bài thuyết trình 20 phút. Không thuộc report. |

Thông tin nhóm trên bìa hiện tại: Group 1, lớp CC01; Nguyễn Trường An (2352012), Phan Trần Đình Khôi (2352621), Nguyễn Gia Hoàng (2352479), Hoàng Gia Bảo (2353187).

### 1.2 Report được chấm thế nào (1.5/10, chia 3 tiêu chí × 0.5)

| Tiêu chí | Điểm | Mức cao nhất (8.5–10) yêu cầu |
|---|---|---|
| **Structure** | 0.5 | Có *đủ các mục phù hợp* **và** các phần phụ trợ: **mục lục (TOC), danh mục hình/bảng, tài liệu tham khảo, phụ lục** |
| **Content** | 0.5 | Trên **85% chi tiết** cho đủ 4 nội dung bắt buộc (mục 1.3) |
| **Presentation** | 0.5 | Chữ, hình, biểu đồ, bảng **đọc rõ**; chỉ **1–3 lỗi** về viết, vẽ hình, trích dẫn |

### 1.3 Bốn nội dung bắt buộc của Content

1. Trình bày các khái niệm cơ bản về big data, big data analytics, business intelligence **thông qua bối cảnh của dự án**.
2. Trình bày các vấn đề về **tiền xử lý dữ liệu, kiến trúc lưu trữ và xử lý dữ liệu lớn, phân tích dữ liệu, business intelligence** của dự án.
3. Trình bày **các công nghệ đã dùng**.
4. Trình bày **đánh giá (evaluation)** của dự án.

Điểm cộng (cột NOTE for BONUS): **so sánh với các giải pháp thay thế**.

### 1.4 Các phần khác của điểm dự án mà report phải đưa bằng chứng

| Hạng mục | Điểm | Mức cao nhất yêu cầu | Điểm cộng |
|---|---|---|---|
| Preprocessing | 1.5 | Thực thi thành công | – |
| Storage | 1.5 | Lựa chọn *phù hợp* và *hiệu quả* | Kiến trúc dữ liệu xuất sắc |
| Processing | 1.5 | Thực thi thành công | Kiến trúc xử lý xuất sắc |
| BI – Dashboard | 3.0 | **Hơn 6 tính năng**, dashboard phù hợp, giao diện đẹp và hiện đại | – |

Các mức thấp hơn của Storage dựa trên việc "có giải pháp tốt hơn hay không" và "nhanh hay chậm", nên report cần so sánh và số đo để bảo vệ lựa chọn.

---

## 2. Câu hỏi còn mở, nên hỏi giảng viên

1. **Giới hạn số trang.** Đề bài không nêu. `main.pdf` hiện đã 41 trang khi chương 4, 5, 7 còn trống; viết đủ theo độ dài gợi ý ở mục 3 sẽ vào khoảng 65–75 trang.
2. **Trọng số cộng lại bằng 11.5**, không phải 10 (1.5 + 1.0 + 1.5 + 4.5 + 3.0). Nên hỏi để biết mức ưu tiên.
3. **"Tính năng" của dashboard được đếm thế nào** (mỗi biểu đồ, mỗi trang, hay mỗi chức năng như lọc, drill-down, cảnh báo).
4. **Preprocessing, Storage, Processing, BI được chấm từ đâu.** Cách an toàn là report có bằng chứng cho từng mục.
5. **Thu hẹp phạm vi.** Báo giảng viên việc chỉ dùng REES46 và bỏ ML.

---

## 3. Cấu trúc report (theo template LaTeX hiện tại)

### 3.1 Phần đầu

| Mục | Hiện trạng trong `main.tex` | Việc cần làm |
|---|---|---|
| Trang bìa | Có | Kiểm tra số nhóm và MSSV |
| Team Member Contributions | Còn nội dung của môn DBMS (patient ID mapping, indexing, MRI) | **Viết lại toàn bộ** |
| Abstract | Chưa có | 150–250 từ, viết sau cùng |
| Mục lục | Có | |
| Danh mục hình, danh mục bảng | Chưa có | Thêm `\listoffigures`, `\listoftables` |
| Danh mục viết tắt | Chưa có | Thêm |

### 3.2 Phần thân

| Chương | File | Nội dung bắt buộc | Độ dài gợi ý | Hiện trạng |
|---|---|---|---|---|
| 1. Introduction | `01_introduction.tex` | | 3–4 trang | Đã viết, còn nói về ML |
| 2. Theory in the project context | `02_theory.tex` | 1 | 6–8 trang | Đã viết, còn nói về ML |
| 3. Dataset and preprocessing | `03_dataset.tex` | 2 (tiền xử lý) | 6–8 trang | Đã viết, thiếu số liệu EDA |
| 4. Data Processing Architecture | `04_architecture.tex` | 2 (lưu trữ, xử lý) | 10–14 trang | Chỉ có đề mục |
| 5. Data Analysis and Business Intelligence | `05_bi.tex` | 2 (phân tích, BI) | 8–10 trang | Chỉ có đề mục |
| 6. Technologies | `06_tech.tex` | 3 | 3–4 trang | Đã viết, còn nói về ML |
| 7. Conclusion and Evaluation | `07_conclusion.tex` | 4 và điểm cộng | 8–10 trang | Chỉ có đề mục |

### 3.3 Phần cuối

| Mục | Hiện trạng | Nội dung đề xuất |
|---|---|---|
| References | Có (`style/ref.bib`) | Một kiểu trích dẫn xuyên suốt |
| Appendix A: Setup and Execution Guide | Chỉ có đề mục | Các lệnh `make` theo thứ tự: `init`, `download`, `sample`, `up-core`, `up-stream`, `replay`, `up-batch`, `up-bi`, `medallion` |
| Appendix B: Dashboard Details and Benchmark | Chỉ có đề mục | Ảnh dashboard đầy đủ; kết quả benchmark nếu đo được |
| Appendix tùy chọn | Chưa có | Data dictionary, schema Avro, DDL ClickHouse |

---

## 4. Hướng dẫn từng chương

### Chương 1: Introduction

Giữ cấu trúc đã viết: bối cảnh, bài toán, mục tiêu, phạm vi, bảng câu hỏi nghiệp vụ, đóng góp, bố cục report.

Những chỗ phải sửa vì bỏ ML (số dòng theo bản `.tex` trong zip):

| Dòng | Nội dung hiện tại | Sửa |
|---|---|---|
| 21, 25 | Gợi ý sản phẩm, purchase intent trong bối cảnh | Bỏ, hoặc nói là ngoài phạm vi |
| 55–56 | Mục tiêu "Machine learning" và API gợi ý | Xóa |
| 87 | Lịch sử dài "BI and machine learning need" | Chỉ còn BI |
| 112–113 | Q6, Q7 trong bảng | Giữ số, đánh dấu *future work* |
| 143 | Đối tượng "End customer" dùng Recommend API | Xóa dòng |
| 157–158, 163–164 | Recommend API và ba mô hình trong mô tả DSS | Bỏ; thành phần *interface* còn Grafana và Superset |
| 175 | Đóng góp 1 kể cả ML, MLflow, recommendation API | Bỏ |
| 179 | "the feature list" trong thư viện dùng chung | Bỏ |
| 184–185 | Đóng góp "Three machine learning models" | Xóa cả mục |

### Chương 2: Theory in the project context

Mỗi khái niệm đi kèm một ví dụ lấy từ dự án. Ví dụ phải đổi:

| Khái niệm | Ví dụ dùng được |
|---|---|
| 5V | Volume: kích thước bộ REES46. Velocity: replay theo giây. Variety: CSV, Avro, JSON, Parquet. Veracity: thiếu `category_code`, bot, trùng. Value: Q1–Q5, Q8 |
| Bốn loại analytics | Descriptive: funnel, doanh thu. Diagnostic: đối soát, tác động giá. Predictive và prescriptive: **ghi rõ là chưa triển khai** |
| Business intelligence | Star schema Gold, mart, Superset, Grafana |
| DSS | Dữ liệu, luật (bot z-score, bỏ giỏ), giao diện |

Những chỗ phải sửa: dòng 48, 80, 136–137, 185–186 và 200 (hình Lambda còn "ML outputs", "Recommend API"), 225, 290, 342.

Đoạn ở dòng 234 nêu ba lý do chọn Lambda, lý do đầu tiên là "ML models need months of history". Viết lại: BI cần lịch sử nhiều tháng (doanh thu, tác động giá), và bulk job nạp thẳng vào Bronze nhanh hơn replay qua Kafka. Dòng 242 bỏ "list of model features".

### Chương 3: Dataset and preprocessing (1.5 điểm)

Bảng vấn đề và cách xử lý, để đối chiếu với bài đã viết:

| Vấn đề | Cách xử lý | Nơi trong code |
|---|---|---|
| `event_time` có hậu tố UTC | `parse_event_time` | `producer/reader.py` |
| `category_code` thiếu | `unknown`, tách l1/l2/l3 | `libs/ecom_common/transforms.py` |
| `brand` hoa thường lẫn lộn, null | `normalize_brand` | `libs/ecom_common/transforms.py` |
| Giá thay đổi theo thời gian | SCD Type 2 | `pipelines/batch/silver_products_scd2.py` |
| Event trùng | Stream: `event_id` trong watermark. Batch: natural key, MERGE chỉ insert | `pipelines/streaming/common.py`, `silver_events.py` |
| Event đến trễ | Stream: watermark 2 phút. Batch: giữ lại, gắn `arrived_late` | |
| Bot | Z-score online hợp với luật offline (hơn 60 event/phút), cờ `is_bot` | `bot_detection.py`, `silver_events.py` |
| Bản ghi sai | DLQ (stream); quarantine và DQ gate 5% (batch) | `pipelines/quality/checks.py` |
| Không có `order_id` | Order = session × ngày | ADR-0003 |

Tám kiểm tra của DQ gate: `event_id_not_null`, `event_time_not_null`, `event_time_in_range`, `event_type_accepted`, `product_id_positive`, `user_id_positive`, `user_session_not_null`, `price_in_range`.

Còn thiếu để đạt "đủ chi tiết":

1. **Chạy EDA** và đưa vào phân phối `event_type`, null rate, độ dài phiên (2 biểu đồ). Mục EDA hiện không có số; tỷ lệ thiếu `category_code` "~30%" phải đo lại.
2. **Số dòng vào và ra mỗi bước**, tỷ lệ bị loại theo từng rule (lấy từ `silver.dq_results`).

Dòng 68, 139–141, 259 và 277 còn nói về feature cho ML: bỏ.

### Chương 4: Data Processing Architecture (storage 1.5, processing 1.5)

Giữ 5 đề mục của template và lồng nội dung vào. Mỗi quyết định viết theo thứ tự: quyết định, lý do, so sánh, bằng chứng.

**4.1 Architecture Design Overview**
- Một sơ đồ tổng thể ghi rõ source, ingestion, speed layer, batch layer, serving, BI. Vẽ bản riêng cho khổ A4 (sơ đồ draw.io đầy đủ quá rộng, chữ sẽ không đọc được khi thu nhỏ).

**4.2 Ingestion Layer**
- Replay producer, Kafka 3.9.1 (KRaft), Schema Registry (Avro, BACKWARD), Kafka Connect S3 sink ghi Parquet vào landing zone.
- Message key là `user_session`: event cùng phiên vào cùng partition và giữ thứ tự; thao tác gộp theo user phải shuffle.
- Topic chính `ecom.clickstream.v1` có 12 partition, giữ 7 ngày; DLQ 3 partition, giữ 14 ngày.

**4.3 Processing and Storage Layer** (template đang gõ sai "Strorage")

| Tầng | Công nghệ | Dùng cho | Vì sao phù hợp |
|---|---|---|---|
| Object store | MinIO (S3 API) | Landing, Bronze, Silver, Gold, checkpoint | Tách compute và storage, tương thích S3 |
| Table format | Delta Lake 3.3.2 | Bronze, Silver, Gold | ACID, MERGE, time travel |
| Metastore, query engine | Hive Metastore 4.0.0, Trino 476 | SQL cho dbt và Superset | Spark ghi theo path, Trino đọc qua metastore (ADR-0002) |
| Serving real-time | ClickHouse 25.3 | Dashboard real-time, đối soát | Aggregate nhanh, `ReplacingMergeTree` chịu được ghi lại |
| Online state | Redis 7.4 | `session:{id}`, `trending:{cat}`, `bots:active` | Đọc độ trễ thấp |

Redis hiện chỉ được thiết kế cho Recommend API đọc. Khi bỏ API, không còn thành phần nào đọc, nên mô tả nó là kho trạng thái online dành cho bước phát triển tiếp theo và nói rõ điều đó.

Tối ưu bảng (theo `pipelines/batch/maintenance.py`):

| Bảng | Phạm vi OPTIMIZE | Z-ORDER |
|---|---|---|
| `bronze.clickstream` | partition `ingest_date` | `user_id` |
| `silver.events` | partition `event_date` | `user_id`, `product_id` |
| `silver.sessions` | partition `session_date` | `user_id` |
| `silver.products_scd2` | cả bảng | `product_id` |

VACUUM chạy hằng tuần, giữ 168 giờ (7 ngày time travel). Chưa có số đo trước và sau, nên chỉ nêu lý do thiết kế.

Mô hình Gold cần một sơ đồ star schema kèm grain: `fact_events`, `fact_order_items`, `fact_orders`, `fact_sessions`, `dim_date`, `dim_product` (SCD2), `dim_category`, `dim_user`; mart: `mart_daily_sales`, `mart_funnel_daily`, `mart_category_trends`, `mart_price_changes`. Không đưa các bảng feature và `mart_customer_segments` vào.

**4.4 Serving and Consumption Layer**
- ClickHouse (bảng `rt_*`, view), Trino trên Gold, Grafana, Superset. Chi tiết biểu đồ để ở chương 5.

**4.5 Processing Threads Details**

Stream (Spark 3.5.5, một ứng dụng, trigger 10 giây, dedup theo `event_id` trong watermark 2 phút):

| Query | Câu hỏi | Kỹ thuật | Sink | Trạng thái |
|---|---|---|---|---|
| `funnel_1m` | Q1 | Tumbling window 1 phút theo `category_l1` | ClickHouse | [Đã chạy] |
| `trending_10m` | Q2 | Sliding 10 phút, trượt 1 phút; trọng số view 1, cart 3, purchase 5 | ClickHouse, Redis | [Đã chạy] |
| `session_state` | Q3 | `applyInPandasWithState`, timeout 30 phút theo event time | Redis, Kafka, ClickHouse | [Đã chạy] |
| `bot_detection` | Q4 | Cửa sổ 10 giây theo user, z > 3 và ít nhất 20 event | ClickHouse, Redis, Kafka | [Đã chạy] |
| `revenue_enriched` | Doanh thu real-time | Stream-static join với `silver.products_scd2` | ClickHouse | [Đã chạy] |
| `sessions_closed` | Phiên đã đóng | Session window 30 phút | ClickHouse, Kafka | [Chưa kiểm chứng] |

Ngoài ra có query `dlq` ghi bản ghi không giải mã hoặc không hợp lệ.

Batch: `bronze_load` → `silver_events` → `silver_sessions` và `silver_products_scd2` → dbt (staging, core, marts). Airflow DAG `medallion_daily` chạy 02:00 UTC cho ngày D-1; đối soát chạy ngay sau Silver; maintenance chạy sau Gold. Cần **ảnh DAG chụp từ Airflow UI**.

Tính đúng đắn: checkpoint của Spark, sink idempotent, MERGE, `replaceWhere` khi nạp lại một ngày. Chỉ nói "exactly-once" trong phạm vi nội bộ và nêu sink nào dựa vào idempotency.

**Hai bài toán thiết kế đáng viết riêng**
1. Event đến trễ và trùng: speed layer bỏ event quá watermark để giữ độ trễ thấp, batch layer giữ lại và gắn cờ.
2. Vì sao speed layer lệch batch và đo thế nào: đối soát theo giờ, ngưỡng cảnh báo 2% và ngưỡng fail 10%.

Bài toán training–serving skew của bản guide cũ đã bỏ cùng ML.

### Chương 5: Data Analysis and Business Intelligence (BI 3.0 điểm)

**5.1 Data Analytical Report**

| Phân tích | Phương pháp | Đầu ra | Câu hỏi | Trạng thái |
|---|---|---|---|---|
| Funnel và conversion | Windowed aggregation | `rt_funnel_1m`, `mart_funnel_daily` | Q1 | [Đã chạy] |
| Trending | Điểm có trọng số trên cửa sổ trượt | `rt_trending_10m` | Q2 | [Đã chạy] |
| Bỏ giỏ | Stateful theo phiên | `rt_cart_abandon` | Q3 | [Đã chạy] |
| Bot | Z-score online, luật offline | `rt_bot_alerts`, `silver.bot_users` | Q4 | [Đã chạy] |
| Doanh thu, AOV | Star schema và mart | `mart_daily_sales`, `fact_orders` | Q5 | [Đã chạy] |
| Giá và conversion | SCD2, so sánh 7 ngày trước và sau | `mart_price_changes` | Q8 | Có mart và chart, **chưa ghi lại số** |

Với mỗi phân tích nêu: dữ liệu vào, cách tính, kết quả bằng số, hạn chế. Q8 chỉ cho thấy tương quan. Với vài ngày dữ liệu, cửa sổ 7 ngày trước và sau có thể không đủ, cần kiểm tra trước khi kết luận.

**5.2 Business Intelligence and Dashboards**

Tính năng khác nhau về mục đích, lấy đúng từ code:

| # | Tính năng | Công cụ | Biểu đồ trong code | Người dùng |
|---|---|---|---|---|
| 1 | Funnel và conversion real-time | Grafana | Funnel 5 phút; conversion theo phút | Vận hành, Product |
| 2 | Doanh thu theo phút | Grafana | Revenue per minute | Vận hành |
| 3 | Trending top-10 | Grafana | Trending (cửa sổ 10 phút) | Merchandising |
| 4 | Cảnh báo bỏ giỏ | Grafana, Superset | Alerts theo phút; số phiên bỏ giỏ | Marketing, CRM |
| 5 | Phát hiện bot | Grafana, Superset | Bot alerts; số user bị gắn cờ; precision | Trust & Safety |
| 6 | Tổng quan kinh doanh | Superset | Doanh thu, số đơn, AOV, doanh thu theo ngày | Lãnh đạo, Tài chính |
| 7 | Xếp hạng danh mục và brand | Superset | Top 10 danh mục; top 10 brand | Merchandising |
| 8 | Chuyển đổi theo phiên | Superset | Phiên, % có mua, % bỏ giỏ theo danh mục | Product |
| 9 | Tác động thay đổi giá | Superset | Conversion trước và sau | Pricing |
| 10 | Chất lượng dữ liệu | Superset | Kết quả DQ gate | Data team |
| 11 | Đối soát batch và stream | Superset | Bảng đối soát; độ lệch % | Data team |
| 12 | Sức khỏe pipeline | Grafana | Kafka input rate, consumer lag (cần profile `obs`); chênh purchases | Data team |

Việc cần làm trước khi chụp ảnh:

1. **Kiểm chứng Grafana** trong lúc replay đang chạy.
2. **Đổi tên chart Superset sang tiếng Anh.** Tên trong `superset_batch_dashboard.py` đang là tiếng Việt, ảnh chụp sẽ lệch với report tiếng Anh.
3. **Thêm bộ lọc** (thời gian, danh mục, brand) nếu muốn tính "lọc" là một tính năng.

Với mỗi tính năng trong report: ảnh chụp, câu hỏi nó trả lời, người dùng, quyết định mà nó hỗ trợ.

### Chương 6: Technologies

Phiên bản theo `.env.example`:

| Vai trò | Công nghệ |
|---|---|
| Messaging | Apache Kafka 3.9.1 (KRaft), Schema Registry và Kafka Connect (Confluent Platform 7.9.1) |
| Xử lý | Spark 3.5.5, Python 3.11 |
| Lưu trữ | MinIO, Delta Lake 3.3.2, Hive Metastore 4.0.0, PostgreSQL 16 |
| Truy vấn | Trino 476 |
| Biến đổi (Gold) | dbt-trino 1.9.0 |
| Serving | ClickHouse 25.3, Redis 7.4 |
| Điều phối | Airflow 3.3.0 |
| BI | Grafana 11.6.0, Superset 4.1.2 |
| Giám sát | Prometheus 2.55.1, kafka-exporter 1.8.0 |
| Hạ tầng | Docker Compose |

S3 sink connector đang để `latest`: ghi phiên bản thực tế đã cài, hoặc ghim lại.

Những chỗ phải sửa trong `06_tech.tex`: hình stack (dòng 31, 34–35), dòng 76 và 80, bảng công nghệ (96–107), đoạn Redis (186–187), đoạn MLflow (195–198), bảng giao tiếp (237–241), dòng 257 và profile `ml` (273).

### Chương 7: Conclusion and Evaluation (nội dung 4 và điểm cộng)

| Đề mục của template | Viết gì |
|---|---|
| Fulfillment of Assignment Requirements | Bảng: yêu cầu → chương và bằng chứng |
| Summary of Experimental Findings | Thiết lập thí nghiệm, kết quả đúng đắn, đối soát, hiệu năng, so sánh giải pháp |
| Limitations | Xem danh sách bên dưới |
| Future Work | ML (Q6, Q7), Recommend API, sửa Gold backfill, Kubernetes |

**Thiết lập thí nghiệm:** CPU, RAM, tài nguyên cấp cho Docker, dữ liệu đã dùng, `REPLAY_SPEED`, tham số chaos (late 2% giữ 240 giây, duplicate 1%, bot burst), số lần lặp.

**Kết quả đã có**

Doanh thu Gold (`fact_orders`), khớp CSV nguồn:

| Ngày | Doanh thu (USD) |
|---|---|
| 2019-10-01 | 6,275,579.06 |
| 2019-10-02 | 6,213,628.53 |
| 2019-10-03 | 6,233,782.98 |

Chaos replay 30/11/2026: 2.018 phiên bỏ giỏ được cảnh báo; 268 user bị gắn cờ bot, precision 99,3% (ground truth `user_id ≥ 2·10⁹`). Recall chưa được tính.

Đối soát 30/11/2026 (chỉ các giờ `ok` hoặc `warn`):

| Metric | Batch | Stream | Lệch cả ngày | Giờ lệch nhất |
|---|---:|---:|---:|---:|
| views | 593,909 | 583,926 | 1.68% | 2.22% |
| carts | 9,389 | 9,244 | 1.54% | 1.54% |
| purchases | 11,296 | 11,112 | 1.63% | 1.63% |
| revenue | 3,624,558 | 3,564,504 | 1.66% | 1.66% |
| purchases_enriched | 11,296 | 11,260 | 0.32% | 0.32% |

Hai chỗ cần kiểm tra trong `gold.mart_reconciliation` trước khi đưa bảng này vào report:

- Cột "giờ lệch nhất" bằng đúng độ lệch cả ngày ở bốn metric nhưng khác ở `views`. Truy vấn lại theo từng giờ để xác nhận.
- Có 11.152 event mang cờ `arrived_late`, trong khi tổng chênh của views, carts và purchases là 10.312. Cờ này tính theo độ trễ so với thời điểm vào Kafka (hơn 2 phút) và đếm mọi loại event, nên chỉ xấp xỉ số event speed layer đã bỏ. Viết là nguyên nhân chính, không viết là khớp đúng bằng.

Độ trễ trung bình khi chạy tải chaos là khoảng 215 giây. Tài liệu không ghi cách đo, nên phải xác định lại (đo từ đâu đến đâu, có gồm event bị giữ lại cố ý không) trước khi báo cáo.

**Còn phải làm**

| Thử nghiệm | Cách làm | Trạng thái |
|---|---|---|
| Idempotency | Chạy lại cùng một ngày hai lần, so số dòng | [Chưa kiểm chứng] |
| Khởi động lại streaming | Kill rồi chạy lại, kiểm tra không nhân đôi | [Chưa kiểm chứng] |
| Throughput producer | events/s với `REPLAY_SPEED=0` | [Chưa làm] |
| Độ trễ end-to-end p50, p95 | `ingested_at − event_time`, tắt chaos | [Chưa làm] |
| Thời gian từng task batch | Lấy từ Airflow | [Chưa làm] |
| Một so sánh bằng số | Ví dụ cùng truy vấn Trino trước và sau Z-ORDER | [Chưa làm] |

**So sánh với giải pháp thay thế** (viết ngắn ở chương 4, chi tiết ở chương 7):

| Quyết định | Lựa chọn | Phương án thay thế | Tiêu chí |
|---|---|---|---|
| Table format | Delta Lake | Iceberg, Hudi | ACID, tích hợp Spark và Trino, vận hành |
| Stream engine | Spark Structured Streaming | Flink, Kafka Streams | Độ trễ, API, kỹ năng nhóm |
| Kiến trúc | Lambda | Kappa | Độ phức tạp, độ chính xác, chi phí |
| Serving OLAP | ClickHouse | Druid, Pinot | Hiệu năng, vận hành |
| Object storage | MinIO | HDFS, S3 | Chi phí, tương thích, chạy cục bộ |
| Điều phối | Airflow | Dagster, Prefect | Hệ sinh thái, vận hành |
| Biến đổi | dbt | Spark SQL thuần | Test, lineage, tách logic |

**Limitations nên nêu:** Kafka chạy một broker; dataset không có `order_id` và giá vốn nên order và AOV là xấp xỉ; Q8 chỉ là tương quan; Gold chưa build được cho backfill 04–07/10; chưa benchmark; chưa làm ML và API gợi ý; Redis chưa có thành phần đọc.

**Kết luận:** trả lời Q1–Q5 và Q8, mỗi câu một câu văn và một con số; nói rõ Q6, Q7 chưa trả lời.

---

## 5. Checklist theo rubric

### Structure (0.5)

- [ ] Trang bìa có số nhóm và đủ MSSV
- [ ] Trang đóng góp thành viên đã viết lại (không còn nội dung DBMS)
- [ ] Abstract
- [ ] Mục lục, danh mục hình, danh mục bảng, danh mục viết tắt
- [ ] Đủ 7 chương
- [ ] Tài liệu tham khảo, mỗi nguồn đều được trích dẫn
- [ ] Hai phụ lục có nội dung thật

### Content (0.5)

| Nội dung bắt buộc | Chương | Dấu hiệu đủ chi tiết |
|---|---|---|
| Khái niệm qua bối cảnh dự án | 2 | Mỗi khái niệm có ví dụ từ dự án |
| Tiền xử lý | 3 | Vấn đề → cách xử lý → số trước và sau |
| Lưu trữ, xử lý | 4 | Mỗi lựa chọn có lý do và so sánh |
| Phân tích, BI | 5 | Mỗi phân tích có số; mỗi tính năng có ảnh và mục đích |
| Công nghệ | 6 | Đủ phiên bản và vai trò |
| Đánh giá | 7 | Số đo thật và cách đo |

### Presentation (0.5)

- [ ] Chữ trong hình ≥ khoảng 80% cỡ chữ thân bài
- [ ] Ảnh dashboard độ phân giải cao, crop gọn, cùng ngôn ngữ với report
- [ ] Caption đặt dưới bảng và dưới hình
- [ ] Mọi hình và bảng đều được nhắc đến trong văn bản
- [ ] Một kiểu trích dẫn, không có trích dẫn mồ côi
- [ ] Số trong bảng và trong văn bản khớp nhau
- [ ] Không chỗ nào mô tả ML hay Recommend API như đã làm
- [ ] Một người ngoài nhóm đọc soát

---

## 6. Việc cần làm trên dự án

| # | Việc | Cho chương | Ưu tiên |
|---|---|---|---|
| 1 | Kiểm chứng Grafana khi replay; đổi tên chart Superset sang tiếng Anh; chụp ảnh | 5 | Cao nhất (BI 3 điểm) |
| 2 | Chụp DAG `medallion_daily`, Spark UI streaming, trang bảng đối soát | 4, 7 | Cao nhất |
| 3 | Chạy EDA, lấy phân phối, null rate, số dòng vào và ra | 3 | Cao |
| 4 | Xác nhận lại bảng đối soát và cách đo độ trễ 215 giây | 7 | Cao |
| 5 | Idempotency, kill rồi restart, độ trễ p50 và p95, thời gian task batch | 7 | Cao |
| 6 | Một so sánh định lượng (điểm cộng) | 7 | Trung bình |
| 7 | Sửa lỗi bộ nhớ Trino ở `fact_events` (hoặc giữ nguyên và ghi hạn chế) | 7 | Trung bình |
| 8 | Thêm bộ lọc dashboard | 5 | Trung bình |
| 9 | Quay video demo 20–30 phút | Nộp riêng | Cao |

Nếu một việc không kịp, chuyển hạng mục tương ứng sang Limitations thay vì viết như đã làm.

---

## 7. Lịch 08/12 → 20/12

| Ngày | Chạy hệ thống | Viết |
|---|---|---|
| 08–10/12 | Grafana, đổi tên chart, chụp ảnh; EDA | Chương 4; sửa phần ML ở chương 1, 2, 6 |
| 11–13/12 | Idempotency, restart, độ trễ, so sánh định lượng | Chương 5; bổ sung số liệu chương 3 |
| 14–16/12 | Chạy lại những phép đo còn thiếu | Chương 7; phụ lục; trang đóng góp |
| 17–18/12 | Quay video, làm slide | Abstract, danh mục, tài liệu tham khảo, đọc soát chéo |
| 19/12 | | Xuất PDF và nộp |
| 20/12 | | Dự phòng, hạn 23:00 |

Phân công theo hai cặp: **cặp A** làm ingestion và stream (chương 4.2, phần stream của 4.5, số đo stream ở chương 7); **cặp B** làm batch, Gold và BI (chương 3, 4.3, phần batch của 4.5, chương 5); chương 1, 2, 6, 7 chia cả nhóm; một người biên tập cuối để thống nhất thuật ngữ, trích dẫn và đánh số.

---

## 8. Nguyên tắc viết

1. Mỗi quyết định kỹ thuật đi theo thứ tự: vấn đề → lựa chọn → lý do → bằng chứng.
2. Số liệu luôn kèm cách đo.
3. Một hình một thông điệp; caption nói điều người đọc cần rút ra.
4. Không chép lý thuyết; khái niệm không dùng trong dự án thì bỏ.
5. Nêu hạn chế thẳng thắn. Chỉ viết "đã làm" cho hạng mục [Đã chạy].
6. Thống nhất thuật ngữ (ví dụ chỉ dùng "speed layer", không đổi sang "hot path").
7. LaTeX: mỗi hình, bảng có `\caption` và `\label`; trích dẫn bằng BibTeX; sơ đồ xuất độ phân giải cao.

---

## 9. Checklist nộp bài

- [ ] Report PDF, slide PDF, video MP4 (20–30 phút)
- [ ] Số nhóm và MSSV có trong cả ba file (bìa, slide đầu, đầu video)
- [ ] Tên file, ví dụ `G1_CO4033_Report.pdf`
- [ ] Nộp lên LMS trước 23:00 ngày 20/12/2026
- [ ] Mở lại PDF đã xuất: font không lỗi, hình không vỡ, mục lục đúng số trang
- [ ] Video có tiếng rõ, dài trong khoảng 20–30 phút
- [ ] Không còn secret hoặc dữ liệu nhạy cảm trong ảnh, phụ lục, video
