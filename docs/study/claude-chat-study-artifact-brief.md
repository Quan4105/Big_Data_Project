# BRIEF CHO CLAUDE CHAT — Xây Artifact ôn tập Big Data + bảo vệ project

> Dán toàn bộ file này vào Claude chat (claude.ai) cùng với các file đính kèm ở §2.
> Bạn (Claude chat) là người **thực hiện** artifact. Làm đúng theo brief, không hỏi lại những gì đã chốt ở §3. Chỉ hỏi khi một file bắt buộc ở §2 bị thiếu.

---

## 1. Bối cảnh

- **Người học:** một nhóm 3 sinh viên đại học (HUST, SOICT), môn **IT4931 / IT4043E — Big Data Storage and Processing**. Họ coi như **chưa biết gì về Big Data**. Còn **10 ngày** (hạn 2026-12-09) là phải **bảo vệ project trước giảng viên**. Điểm chấm dựa trên **chất lượng sản phẩm và mức độ hiểu sản phẩm**.
- **Project:** *Adaptive Session-Aware Product Recommendation System* — hệ thống gợi ý sản phẩm thương mại điện tử. Hệ kết hợp **sở thích dài hạn** (học từ dữ liệu tháng 10/2019 bằng Spark ALS) với **ý định trong phiên** (tính theo thời gian thực từ click qua Kafka + Spark Structured Streaming), rồi phục vụ qua FastAPI + Cassandra + React. Dataset: REES46 (Kaggle), khoảng 42 triệu sự kiện tháng 10 và khoảng 67 triệu sự kiện tháng 11, tổng khoảng 14,7 GB CSV.
- **Repo (trên máy chủ nhóm):** `D:\.bigdata\Codebase`
  **Repo GitHub:** `https://github.com/Iminluv/adaptive-session-recommender` (nhánh `main`). Lưu ý: GitHub **chưa có** các tài liệu mới nhất (Plan 2, decision log) vì nhóm chỉ commit khi xong dự án. **Nguồn sự thật là các file đính kèm ở §2**, không phải GitHub.
- **Slide môn học:** trong repo tại `D:\.bigdata\Codebase\Slides\2026-20261129T145322Z-1-001.zip` → giải nén thành `2026/L01_overview.pdf … L14_lakehouse_pipeline.pdf` (đính kèm ở §2).

## 2. File đính kèm (người dùng upload vào chat hoặc vào Project knowledge)

**Cách đọc file — chọn 1 trong 2:**
- **(A) Đọc thẳng từ ổ đĩa:** khi Claude Desktop đã bật extension **Filesystem** với thư mục cho phép `D:\.bigdata\Codebase`, hãy tự đọc các file theo đường dẫn tuyệt đối bên dưới, ví dụ `D:\.bigdata\Codebase\docs\implementation-plan-plan2.md`.
  - Slide có bản text tại `D:\.bigdata\Codebase\Slides\2026_text\L01_overview.txt … L14_lakehouse_pipeline.txt` (trích từ PDF bằng pdftotext). Dùng bản này để đọc nội dung.
  - Bản PDF gốc nằm ở `D:\.bigdata\Codebase\Slides\2026\`, chỉ mở khi cần xem hình hoặc bảng. Nếu không đọc được PDF thì nhờ người dùng upload đúng file PDF đó.
  - **Chỉ đọc, không ghi hay sửa** bất kỳ file nào trong repo.
- **(B) Upload thủ công:** người dùng kéo các file dưới đây vào chat hoặc Project.

Bắt buộc (nếu thiếu file nào thì dừng và hỏi):

| # | File | Đường dẫn trong repo | Dùng để |
|---|---|---|---|
| 1–14 | `L01_overview.pdf`, `L02_hadoop_ecosystem.pdf`, `L03_hdfs.pdf`, `L04_lakehouse.pdf`, `L05_nosql.pdf`, `L06_dynamodb.pdf`, `L07_presto_trino.pdf`, `L08_kafka.pdf`, `L09_architecture_lambda_kappa.pdf`, `L10_spark_batch.pdf`, `L11_spark_structured_streaming.pdf`, `L12_flink_internals.pdf`, `L13_spark_ml.pdf`, `L14_lakehouse_pipeline.pdf` | `Slides/…zip` → `2026/` | **Nguồn lý thuyết chính** — nội dung giảng và bài luận phải bám slide |
| 15 | `implementation-plan-plan2.md` | `docs/implementation-plan-plan2.md` | Kiến trúc mục tiêu, quyết định D-01…D-20, phase P0–P12, **bảng trạng thái §4** (cái gì xong/chưa) |
| 16 | `decision-log.md` | `docs/decision-log.md` | Lý do của từng quyết định (dùng cho câu "tại sao chọn X") |
| 17 | `PROJECT_CONTEXT_V2.md` | `docs/designs/PROJECT_CONTEXT_V2.md` | Ý tưởng cốt lõi, phân chia dữ liệu tháng 10/11, ngữ nghĩa sự kiện, benchmark |
| 18 | `README.md` | `README.md` | Tiến độ hiện tại |

Nên có (để trích đúng tên file/hàm khi nói "trong project dùng ở đâu"):

| File | Đường dẫn |
|---|---|
| `run_sample.py` | `src/adaptive_recommender/batch/run_sample.py` (Spark batch + ALS hiện tại) |
| `stream_events.py`, `session_intent.py`, `replay_producer.py` | `src/adaptive_recommender/streaming/` |
| `reranker.py`, `repositories.py` | `src/adaptive_recommender/serving/` |
| `main.py` | `api/main.py` |
| `docker-compose.yml` | `docker-compose.yml` |
| `init.cql` | `deploy/cassandra/init.cql` |
| Thư mục `evidence/` | `evidence/` — **chỉ khi có**: file JSON/MD kết quả đo thật (eval, benchmark, recovery) |

## 3. Yêu cầu đã chốt với người dùng (không thay đổi)

1. **Một artifact HTML duy nhất**, mục lục ở thanh bên trái, **mỗi chương là một trang riêng** (chỉ hiển thị một chương mỗi lúc; điều hướng bằng hash `#ch-3`, có nút Trước/Sau).
2. **Thứ tự chương đi từ dễ đến khó**, theo con đường phát triển của một người làm dữ liệu (§5). Bao phủ **cả 14 bài**. Phần project có dùng thì giảng **sâu**, phần project không dùng thì giảng **gọn** và có mục "Vì sao project không dùng".
3. Mỗi chương có **đúng 3 heading lớn** (§4): **Bài giảng**, **Bài luận mẫu**, **Ôn tập**. Ba heading này hiện trong mục lục dưới tên chương.
4. **Kết quả project:** chỉ ghi số liệu **đã đo thật** (có trong `evidence/` hoặc README/plan ghi rõ đã đo). Phần chưa có ghi rõ **"Chưa đo — dự kiến ở phase Px"** trong một ô có nhãn. **Tuyệt đối không bịa số.**
5. **Ngôn ngữ:** tiếng Việt, dễ hiểu, câu ngắn. Thuật ngữ tiếng Anh giữ trong ngoặc ở lần đầu, ví dụ "phân vùng (partition)".
6. **Hình minh họa bằng Excalidraw thật** (đã kiểm chứng, xem §6), phong cách vẽ tay.
7. **Ôn tập:** 10–15 thẻ (flashcard) mỗi chương, bấm vào mới hiện đáp án. Có nút "Đã thuộc / Chưa thuộc", lưu lại trên trình duyệt, kèm thanh tiến độ cho từng chương và toàn bộ.

## 4. Khuôn mẫu cho MỖI chương

### Heading 1 — "Bài giảng"

- Mở đầu bằng **1 đoạn "Câu chuyện mở màn"** (3–5 câu): một tình huống đời thường dẫn vào chủ đề. Ví dụ với HDFS: "Thư viện quá lớn để một thủ thư nhớ hết vị trí sách…".
- Chia thành **các ý (khái niệm)** theo slide. **Mỗi ý bắt buộc trả lời đủ 4 câu**, trình bày thành 4 dòng có nhãn rõ ràng:
  - **Là gì?** — định nghĩa bằng lời thường, một đến hai câu.
  - **Dùng thực tế thế nào?** — hệ thống hoặc công ty nào dùng, dùng để làm gì.
  - **Tại sao lại vậy?** — lý do kỹ thuật (đánh đổi, giới hạn phần cứng, chi phí…).
  - **Ví dụ đời sống:** — một ví dụ cụ thể, gần gũi (siêu thị, ngân hàng, Shopee, Grab, thư viện, bưu điện…).
- Mỗi chương có **ít nhất 2 hình Excalidraw** cho những ý khó hình dung (danh sách gợi ý ở §5).
- Cuối phần Bài giảng có hộp **"🔧 Trong project của mình"** gồm:
  - **Dùng ở đâu:** tên file/hàm/bảng/topic cụ thể, lấy từ file đính kèm.
  - **Vì sao chọn cách này:** trích ID quyết định trong decision log, ví dụ D-09.
  - **Trạng thái:** Đã làm / Đang làm / Theo kế hoạch (phase Px), lấy từ bảng §4 của `implementation-plan-plan2.md`.
  - **Kết quả:** số liệu thật kèm đường dẫn file evidence, **hoặc** ô "Chưa đo — dự kiến ở phase Px: <tên benchmark/metric>".
  - **Giới hạn cần nói thật khi bảo vệ:** ví dụ "HDFS chỉ chạy 1 node nên replication = 1".
- Có thêm hộp **"⚠️ Hay nhầm"** (2–3 dòng) nêu những hiểu lầm phổ biến.

### Heading 2 — "Bài luận mẫu"

- **2 câu hỏi** mỗi chương:
  - **(a)** câu lý thuyết thuần, kiểu giảng viên hỏi, ví dụ "Trình bày kiến trúc HDFS và cơ chế chịu lỗi".
  - **(b)** câu áp dụng, ví dụ "Trong project của em, HDFS được dùng thế nào và tại sao không lưu thẳng vào Cassandra?".
- Mỗi câu trả lời dài **150–300 từ**. Bố cục: **mở ý (1 câu định nghĩa) → 3–4 luận điểm theo slide → liên hệ project → kết luận một câu**. Văn trôi chảy, logic, nói to lên được. In đậm từ khóa.

### Heading 3 — "Ôn tập"

- 10–15 flashcard. Mặt trước là câu hỏi ngắn, mặt sau là đáp án **ngắn gọn, đủ ý** (1–4 dòng).
- Phân bổ:
  - khoảng 60% câu định nghĩa/cơ chế;
  - khoảng 25% câu "tại sao / so sánh";
  - khoảng 15% câu "trong project".
- Đánh dấu độ khó (●○○ / ●●○ / ●●●).

## 5. Danh sách chương (thứ tự đã duyệt) và nội dung bắt buộc

Ngoài 11 chương chính còn có **Chương 0** (mở đầu, ngắn) và **Phụ lục** (bảo vệ). Hai trang này không cần đủ 3 heading.

**Chương 0 — Bản đồ môn học & project** (ngắn):
- Bản đồ 4 tầng (Storage → Integration & processing → Analytics → Utilization; slide L01).
- Đường đi của 1 click trong project, dạng sơ đồ Excalidraw lớn: Browser → FastAPI → Kafka → Spark Streaming → Cassandra → FastAPI → React; nhánh batch: CSV → HDFS → Iceberg Bronze/Silver/Gold → ALS → Cassandra.
- Cách dùng artifact.

| Ch. | Tên | Slide | Ý bắt buộc phải giảng | Hình Excalidraw gợi ý | "Trong project" (nguồn: plan2) |
|---|---|---|---|---|---|
| 1 | Big Data là gì? 5V và kiến trúc 4 tầng | L01 | Định nghĩa của môn (cần lưu trữ/xử lý phân tán); 5V với ví dụ; yêu cầu lưu trữ SATA (Scalability, Accessibility, Transparency, Availability); scale-up vs scale-out; phân cấp I/O; batch vs stream; 4 tầng | Thang 5V áp lên REES46; scale-up (1 máy to) vs scale-out (nhiều máy nhỏ) | 5V của REES46: Volume khoảng 110 triệu sự kiện/14,7 GB; Velocity = replay + click live; Variety = CSV/JSON/Parquet; Veracity = khoảng 30% `category_code` null (P2 sẽ đo chính xác); Value = gợi ý sản phẩm |
| 2 | Hadoop & MapReduce | L02 | Vì sao vẫn học Hadoop; HDFS, MapReduce, YARN; Map → Shuffle → Reduce (word count từng bước); hệ sinh thái (Hive, Pig, HBase, Sqoop, Oozie, ZooKeeper); Hadoop trên cloud | Word count qua map/shuffle/reduce; YARN ResourceManager–NodeManager | Không dùng MapReduce. Spark thay thế (giảng vì sao: I/O đĩa giữa các bước). Spark chạy `local[N]` trong container `spark-runner` (D-03), không dùng YARN |
| 3 | HDFS & định dạng file | L03 | Vai trò HDFS; NameNode/DataNode/Secondary NN/HA; block 128 MB; replication 3 + rack awareness; đường đọc/ghi; lệnh `hdfs dfs`; CSV/JSON vs Avro vs Parquet/ORC; row vs columnar; splittable & nén; HDFS → object storage | NameNode + 3 DataNode, 1 file chia block và nhân bản; pipeline ghi; hàng vs cột | Raw CSV đặt ở `hdfs://namenode:8020/raw/rees46/` (P2-T2); 14,7 GB ÷ 128 MB ≈ 110+ block; replication = 1 vì 1 node (giới hạn). Silver/Gold là Parquet (zstd) bên trong Iceberg. Benchmark **B1** CSV vs Parquet vs Parquet phân vùng (P7) |
| 4 | NoSQL, CAP, BASE | L05 | Vì sao có NoSQL; 4 mô hình (KV, document, column-family, graph) và khi nào dùng; sharding & replication; CAP (thí nghiệm 2 node); 2PC và vì sao NoSQL tránh; phổ nhất quán; BASE vs ACID; eventual consistency; read-your-own-writes; vector DB; SQL trên nhiều kho | Bảng 4 mô hình; tam giác CAP; 2 replica lệch số dư (ví dụ ngân hàng trong slide) | Cassandra (column-family, AP) làm serving store; chấp nhận eventual consistency (PROJECT_CONTEXT §30). Bảng thiết kế theo truy vấn: `recommendation_candidates`, `product_stats`, `category_popularity`, `user_brand_affinity`, `session_intent_v2` (plan2 §3.4) |
| 5 | Bên trong kho phân tán: Dynamo → Cassandra | L06 | Mục tiêu Dynamo (luôn ghi được, ưu tiên A); consistent hashing + virtual node; N/R/W và R+W>N; sloppy quorum, hinted handoff; Merkle tree anti-entropy; vector clock; DynamoDB trên AWS hôm nay | Vòng băm (hash ring) với vnode; ví dụ N=3, R=2, W=2 | Cassandra kế thừa ring/quorum của Dynamo; project chạy 1 node RF=1 nên không minh họa được quorum (giới hạn, nói thật). Khóa partition `(user_key, user_session)` cho `session_intent_v2`; upsert idempotent; TTL 2 ngày |
| 6 | Spark xử lý batch | L10 | Nỗi đau của MapReduce (I/O lặp); driver/executor; RDD (phân vùng, lazy, transformation vs action); DAG → stage → task; narrow vs wide (shuffle); lineage chịu lỗi; cache/persist; DataFrame + Catalyst; Spark SQL. Thêm (từ yêu cầu project): broadcast join vs sort-merge join, AQE, partition pruning | DAG tách stage tại shuffle; broadcast vs sort-merge | Bronze → Silver → Gold bằng PySpark (P3). Bằng chứng: window function, pivot/unpivot, custom aggregation, explain plan (P3-T5). Benchmark **B2** join, **B3** cache (P7). Gold chỉ dùng tháng 10 (chống rò rỉ dữ liệu) |
| 7 | Spark ML & hệ gợi ý ALS | L13 | `spark.ml` vs `spark.mllib`; Transformer/Estimator/Pipeline/PipelineModel; featurization (StringIndexer…); họ thuật toán (có ALS cho collaborative filtering); evaluator; CrossValidator/TrainValidationSplit; lưu model; **rò rỉ dữ liệu (leakage)**. Thêm: ALS implicit feedback trực giác (ma trận user × sản phẩm → 2 ma trận nhỏ), NDCG@10/HitRate@10 | Ma trận user–sản phẩm phân rã thành 2 ma trận; chia thời gian train/validation/test | Trọng số implicit view=1, cart=3, purchase=5; tune ALS trên 25–31/10 bằng `RankingEvaluator`, refit trên cả tháng 10, lưu model (P3-T7). Đánh giá P6: Popularity vs ALS vs ALS+Session trên tháng 11 (NDCG@10, HitRate@10). Code hiện tại: `run_sample.py` (rank 4, fixture 11 dòng) |
| 8 | Kafka — đường ống sự kiện | L08 | Vì sao Kafka (tách producer/consumer); topic/partition/offset/broker; log chỉ ghi thêm; replication leader/ISR, HWM; KRaft vs ZooKeeper; producer: key, acks, batching; consumer group, rebalance; at-most/at-least/exactly-once; Connect, CDC, ksqlDB | Topic 3 partition với offset; consumer group chia partition; acks=all đi qua ISR | Topic `ecommerce.replay` (6 partition), `ecommerce.live` (3), `ecommerce.dlq` (1) — D-15; key = user nên giữ thứ tự theo người dùng; `acks=all`; DLQ cho sự kiện lỗi; producer replay viết lại bằng confluent-kafka (D-16). Benchmark **B5** throughput/lag (P7) |
| 9 | Xử lý luồng: Spark Structured Streaming & Flink | L11, L12 | Vì sao cần stream; DStream (nền tảng); luồng = bảng không giới hạn; trigger; output mode (complete/update/append); event time vs processing time; window (tumbling/sliding/session); watermark và dữ liệu đến muộn; state; checkpoint/WAL; exactly-once = nguồn replay được + sink idempotent; stream-static join. Flink (gọn): JobGraph, keyed state, RocksDB, checkpoint/savepoint, timer; so sánh với Spark | Watermark và sự kiện muộn trên trục thời gian; tumbling window 30 phút; vòng checkpoint → crash → khôi phục | `stream_events.py`: kiểm tra hợp lệ → DLQ; watermark 10 phút; `dropDuplicatesWithinWatermark(event_id)`; window 30 phút theo `(user_key, session, category_key)`; RocksDB state; sink Cassandra (D-09, P5). Benchmark **B7** watermark 2/5/10 phút; **P8** kill/restart từ checkpoint. Cách nói đúng: "at-least-once + upsert idempotent", **không** nói exactly-once nếu chưa có bằng chứng. Flink không dùng (D-11) — giải thích vì sao |
| 10 | Kiến trúc Lambda & Kappa | L09 | Hạn chế BI truyền thống; Lambda: batch/speed/serving; tính bất biến, tính lại; xử lý lỗi do người; eventual consistency giữa các view; nhược điểm (2 đường code); Kappa: một đường stream + replay log; so sánh và khi nào chọn | Lambda 3 tầng vs Kappa 1 đường + replay | Project chọn **Lambda** (D-01): batch = ALS tháng 10, speed = session intent, serving = FastAPI trộn hai bên. Giảm rủi ro "2 đường code" bằng **một module chấm điểm chung** `common/scoring.py` cho cả API lẫn đánh giá (D-10). Replay tháng 11 qua Kafka chính là ý tưởng Kappa |
| 11 | Lakehouse, Trino & pipeline đầu-cuối | L04, L07, L14 | Warehouse vs lake vs lakehouse; open table format (Iceberg/Delta/Hudi): ACID, snapshot, time travel, hidden partitioning, schema/partition evolution; medallion Bronze/Silver/Gold; Trino: coordinator/worker/connector, pushdown, "không phải database"; capstone: Kafka → Spark → Iceberg → dbt → Great Expectations → Airflow; quality gate fail-closed; orchestration | Medallion Bronze→Silver→Gold; snapshot/time travel; DAG Airflow (khái niệm) | Iceberg catalog `lake` trên HDFS (D-02); `bronze.rees46_events`, `silver.events` (phân vùng `days(event_time)`), Gold; quality gate Spark fail-closed (P3-T3); demo time travel (P3-T6). Trino/Airflow/dbt/GE **bị cắt** (D-18) — giải thích vì sao và nói được sẽ cắm vào đâu. Triển khai: Docker Compose + kind (D-17), dù K8s không có slide riêng |

**Phụ lục — Chuẩn bị bảo vệ** (1 trang):
- Kịch bản trình bày 8–10 phút.
- 15 câu giảng viên hay hỏi nhất, kèm câu trả lời ngắn và link tới chương liên quan.
- Bảng "Số liệu của nhóm": chỉ số thật hoặc "chưa đo".
- Câu chốt về giới hạn (một node, mẫu S10, at-least-once…).

## 6. Đặc tả kỹ thuật artifact

### 6.1 Excalidraw — cách nhúng (đã kiểm chứng ngày 2026-11-29)

Nhúng thư viện Excalidraw thật từ CDN, trong **artifact HTML** (không dùng React artifact):

```html
<script src="https://unpkg.com/react@18.2.0/umd/react.production.min.js"></script>
<script src="https://unpkg.com/react-dom@18.2.0/umd/react-dom.production.min.js"></script>
<script src="https://unpkg.com/@excalidraw/excalidraw@0.17.6/dist/excalidraw.production.min.js"></script>
```

- Vẽ hình bằng **API skeleton** rồi xuất SVG tĩnh (nhẹ, render nhanh, nét vẽ tay, font Virgil):

```js
const els = ExcalidrawLib.convertToExcalidrawElements([
  { type: "rectangle", id: "nn", x: 0, y: 0, width: 160, height: 70,
    backgroundColor: "#ffec99", fillStyle: "hachure", label: { text: "NameNode" } },
  { type: "rectangle", id: "dn", x: 260, y: 0, width: 160, height: 70, label: { text: "DataNode" } },
  { type: "arrow", x: 165, y: 35, width: 90, height: 0,
    start: { id: "nn" }, end: { id: "dn" }, label: { text: "heartbeat" } }
]);
const svg = await ExcalidrawLib.exportToSvg({ elements: els, appState: { exportBackground: false }, files: null });
container.appendChild(svg);
```

- Mỗi hình được khai báo là một object dữ liệu `{id, title, caption, elements:[…skeleton…]}`, đặt trong `DIAGRAMS`. Chỉ render khi mở chương đó (lazy).
- Dưới mỗi hình có nút **"Mở bản vẽ tương tác"**. Nút này mở modal, mount `React.createElement(ExcalidrawLib.Excalidraw, {initialData:{elements: els}, viewModeEnabled: true})` trong div cao 500 px. Chỉ mount **một** editor tại một thời điểm và unmount khi đóng modal.
- **Bước kiểm tra đầu tiên (bắt buộc):** trước khi viết nội dung, tạo một artifact thử nhỏ với 1 hình. Nếu `window.ExcalidrawLib` là `undefined` (môi trường chat chặn unpkg), lần lượt thử `https://cdn.jsdelivr.net/npm/...` với cùng phiên bản. Nếu vẫn bị chặn, **báo người dùng ngay**, rồi dùng phương án dự phòng: SVG viết tay theo phong cách Excalidraw (nét rung bằng `feTurbulence` + `feDisplacementMap`, font viết tay từ Google Fonts như "Patrick Hand" hoặc "Kalam", tô gạch chéo). Có thể đề nghị người dùng bật **connector Excalidraw chính thức** của claude.ai để vẽ các sơ đồ lớn.

### 6.2 Bố cục & giao diện

- Sidebar trái gồm:
  - mục lục: Chương 0, Chương 1–11, Phụ lục; mỗi chương mở ra 3 mục con (Bài giảng / Bài luận mẫu / Ôn tập);
  - thanh tiến độ "đã thuộc" theo chương;
  - ô tìm kiếm lọc theo tiêu đề.
- Vùng chính hiển thị **một chương mỗi lúc**. Đầu chương ghi slide nguồn (ví dụ "Nguồn: L03 HDFS") và thời gian đọc ước tính.
- Thẻ "4 câu hỏi" của mỗi ý dùng 4 nhãn màu cố định:
  - Là gì? = xanh dương;
  - Dùng thực tế = xanh lá;
  - Tại sao = cam;
  - Ví dụ đời sống = tím.
- Hộp "Trong project" có viền đậm. Hộp "Chưa đo" có kiểu gạch chéo nhạt, chữ "Chưa đo — phase Px".
- Có chế độ sáng/tối (`prefers-color-scheme` + nút chuyển). Hiển thị tốt trên điện thoại (sidebar thu gọn thành menu).
- `localStorage` dùng cho: trạng thái thuộc/chưa thuộc của flashcard, chương đang đọc, giao diện sáng/tối. **Mọi lần đọc/ghi phải bọc `try/catch`**; nếu storage bị chặn thì trang vẫn chạy bình thường.
- Nút **"Chế độ tự kiểm tra"** trong mục Ôn tập: xáo trộn thẻ, hiện từng thẻ một, phím Space để lật, phím 1 = thuộc, phím 2 = chưa thuộc.
- Nút **"Chỉ ôn thẻ chưa thuộc"** cho toàn bộ artifact.

### 6.3 Cấu trúc dữ liệu (để dễ thêm/sửa chương)

```js
const CHAPTERS = [{
  id: "ch3", order: 3, title: "HDFS & định dạng file", slides: ["L03"],
  hook: "…",
  concepts: [{ name: "Block", what: "…", use: "…", why: "…", example: "…", diagram: "hdfs-blocks" }],
  pitfalls: ["…"],
  project: { where: "…", why: "D-02 …", status: "Theo kế hoạch (P2-T2)",
             results: [{ label: "B1 CSV vs Parquet", value: null, phase: "P7" }], limits: "…" },
  essays: [{ q: "…", a: "…(150–300 từ)…" }, { q: "…", a: "…" }],
  quiz: [{ q: "…", a: "…", level: 2 }]
}];
```

Hàm render đọc `CHAPTERS` và `DIAGRAMS`; `results[].value === null` thì hiển thị ô "Chưa đo".

## 7. Quy trình thực hiện (theo từng lượt vì nội dung dài)

1. **Lượt 1:** đọc §2 (slide + plan2 + decision log), rồi tạo **artifact thử Excalidraw** (§6.1). Báo kết quả.
2. **Lượt 2:** dựng **khung artifact hoàn chỉnh** (layout, điều hướng, flashcard, storage, chế độ tối, renderer Excalidraw) và nội dung **Chương 0 + Chương 1**.
3. **Lượt 3 trở đi:** mỗi lượt thêm 2 chương bằng cách **cập nhật cùng một artifact** (không tạo artifact mới). Đến **Chương 11**, sau đó là **Phụ lục**.
4. Nếu artifact quá dài, không cập nhật được nữa: tách thành **Phần A (Ch. 0–5)** và **Phần B (Ch. 6–11 + Phụ lục)**, giữ nguyên thiết kế và dữ liệu, đồng thời báo người dùng.
5. Sau mỗi lượt, liệt kê: chương đã xong, số hình, số flashcard, những chỗ đang ghi "Chưa đo".

## 8. Quy tắc nội dung (bắt buộc)

- **Bám slide.** Mỗi khái niệm phải có trong slide tương ứng. Phần nào thêm ngoài slide (broadcast join, AQE, NDCG, Kubernetes…) thì gắn nhãn "Bổ sung cho project".
- **Không bịa số liệu của project.** Số nào không có trong file đính kèm thì ghi "Chưa đo". Số liệu chung về thế giới (ví dụ CERN khoảng 15 PB/năm) được dùng nếu slide có.
- **Không nói quá:** project dùng dữ liệu lịch sử được **phát lại (replay)** để mô phỏng luồng, chỉ có click trên web demo là live thật. Không khẳng định exactly-once, không khẳng định quy mô production.
- Ví dụ đời sống ưu tiên bối cảnh Việt Nam (Shopee, Tiki, Grab, ngân hàng, siêu thị, thư viện trường, bưu điện).
- Mỗi chương có ít nhất **2 hình Excalidraw**, **2 bài luận**, **10 flashcard**. Mỗi ý trong Bài giảng có đủ **4 câu trả lời** (Là gì / Dùng thực tế / Tại sao / Ví dụ đời sống).

## 9. Checklist nghiệm thu (tự kiểm trước khi báo xong)

- [ ] Có đủ Chương 0, Chương 1–11 và Phụ lục; mỗi chương là một trang riêng; mục lục có 3 heading con.
- [ ] Bao phủ đủ 14 slide (bảng §5).
- [ ] Mọi ý trong Bài giảng có đủ 4 nhãn; mỗi chương có ≥ 2 hình Excalidraw render được và nút mở bản vẽ tương tác hoạt động.
- [ ] Mỗi chương có 2 bài luận 150–300 từ và 10–15 flashcard có độ khó.
- [ ] Hộp "Trong project" trích đúng tên file / ID quyết định / phase; không có số liệu bịa; ô "Chưa đo" hiển thị đúng.
- [ ] Flashcard lật được; thuộc/chưa thuộc được lưu lại; chế độ tự kiểm tra và lọc "chưa thuộc" hoạt động; trang vẫn chạy khi storage bị chặn.
- [ ] Hiển thị tốt trên điện thoại; chế độ sáng/tối đều dễ đọc.

## 10. Cập nhật sau này (prompt mẫu cho người dùng)

Khi nhóm có kết quả thật (sau P3–P9), người dùng upload các file trong `evidence/` (ví dụ `evidence/eval/EVAL_SUMMARY.md`, `evidence/benchmarks/SUMMARY.md`, `evidence/recovery/*.md`, `evidence/deploy/*.txt`) cùng bảng §4 mới của `implementation-plan-plan2.md`, rồi nói:

> "Cập nhật artifact ôn tập: thay các ô 'Chưa đo' bằng số liệu thật từ các file evidence đính kèm (ghi rõ đường dẫn file nguồn bên cạnh mỗi số), cập nhật trạng thái từng chương theo bảng §4, và thêm vào Phụ lục 3 câu hỏi bảo vệ dựa trên các kết quả mới. Không thay đổi phần lý thuyết."
