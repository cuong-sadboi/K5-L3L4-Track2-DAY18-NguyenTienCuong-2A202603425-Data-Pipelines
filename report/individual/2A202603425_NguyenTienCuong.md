# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Nguyễn Tiến Cường
- **MSSV:** `2A202603425`
- **Lớp:** K5 · L3/L4 · Track 2
- **Repo bài nộp:** [https://github.com/cuong-sadboi/K5-L3L4-Track2-DAY18-NguyenTienCuong-2A202603425-Data-Pipelines](https://github.com/cuong-sadboi/K5-L3L4-Track2-DAY18-NguyenTienCuong-2A202603425-Data-Pipelines)
- **Commit code và bằng chứng kiểm thử:** `791d896` (chuỗi commit theo milestone: M1 `ce21abb`, M2 `646971c`, M3 `a626d58`, M4 `e82e166`, M5 `ce6508e`; báo cáo cá nhân hoàn thiện tại commit kế tiếp)
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Python: `3.11.9` (môi trường ảo `.venv`)
  - Hệ điều hành: `Windows-10-10.0.26300-SP0` (64-bit)
  - Dependency: `pytest==8.4.2` (`pluggy==1.7.0`, `iniconfig==2.3.1`, `packaging==26.4`, `pygments==2.21.0`, `colorama==0.4.6`)

## 2. Tóm tắt cách làm

Bài thực hành hoàn thiện toàn bộ 7 hàm TODO (từ M1 đến M5) trong [`../../lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN (`logix_shipments_seed.json`, `logix_cod_events.jsonl`, `schema_versions.json`) kết hợp engine mô phỏng cục bộ [`../../lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py). Mạch xử lý gồm:

1. **Nguồn OLTP & Log-based CDC (M1):** Ghi nhận sự khác biệt giữa snapshot batch polling và đọc trực tiếp lịch sử thay đổi từ WAL (`wal_log`) qua replication slot, giữ đủ các trạng thái trung gian, sự kiện xóa `op='d'` và bản ghi `tombstone` (`value=None`).
2. **Transactional Outbox & Keyed Routing (M2):** Đóng gói thao tác ghi nghiệp vụ (`cod_shipments`) và sự kiện (`outbox_events`) vào cùng một SQLite transaction (`with db.transaction():`) để loại bỏ lỗi Dual Write, sau đó định tuyến qua `route_outbox_event` vào topic `logix.outbox.event.Shipment` với khóa partition là `aggregateid`.
3. **Consumer At-Least-Once & 4 lượt đối chứng Crash/Replay (M3):** Cài đặt consumer `consume_batch_with_sink` ghi sink trước khi commit offset (`msg.offset + 1`) và thực hiện 4 lượt chạy độc lập trên cùng dữ liệu sự kiện:
   - Merge không crash (Golden)
   - Merge có crash sau 4 thông điệp và replay
   - Append không crash (Baseline đối chứng)
   - Append có crash sau 4 thông điệp và replay
4. **Replication Slot Hygiene (M4):** Diễn tập tình huống connector tạm dừng nhưng WAL vẫn tăng do tải ghi ngoài publication (`audit_noise`), sau đó kiểm chứng 2 cơ chế phục hồi là `emit_heartbeat` và `drop_replication_slot` + `reclaim_wal`.
5. **Schema Evolution `BACKWARD` (M5):** Cài đặt kiểm tra tương thích ngược trước khi đăng ký phiên bản schema mới vào `LocalSchemaRegistry`.

**Giới hạn của engine mô phỏng cục bộ:**
- `SourceDatabase` dùng SQLite `:memory:` với bảng `wal_log` để giả lập WAL và replication slot, chưa tái hiện định dạng binary WAL segment, giao thức streaming `pgoutput`, hay cơ chế khóa/checkpoint thực tế của PostgreSQL.
- `LocalKafkaBroker` chạy đơn tiến trình trong RAM, dùng `poll_ordered_by_lsn` sắp xếp thông điệp toàn cục theo LSN thay vì cơ chế consumer group rebalance phân tán và log retention trên đĩa của Kafka broker thật.
- `CodSinkTable` lưu watermark xóa (`_delete_lsn`) trong bộ nhớ Python của đối tượng sink, khác với bảng staging/lakehouse bền vững trên đĩa.
- `LocalSchemaRegistry` chỉ áp dụng tập quy tắc `BACKWARD` rút gọn trên cấu trúc JSON (`fields`, `required`, `default`, `type`), chưa bao gồm đầy đủ ngữ nghĩa tiến hóa của Avro/Protobuf/JSON Schema trên Schema Registry production.

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Log kiểm thử Core (`10 passed in 0.05s`):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Log kiểm thử Edge Cases & FROZEN (`18 passed in 3.84s`):** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
- **Kiểm tra file khóa (`FROZEN OK: 17/17 protected files match.`):** chạy qua `python lab/tools/check_frozen.py` và bộ test toàn repo (`33 passed in 5.17s`).

### M1 — Delete Visibility

- **Commit:** `ce21abb` (`feat(m1): implement delete visibility drill`)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m1 -v` → **2/2 PASSED**
- **Log đối chiếu:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Hành vi quan sát được và giải thích:**
  - Tạo replication slot `logix_m1_slot` ở `start_lsn=0` trước khi nạp 10 vận đơn seed, cập nhật `LX-HOP-001` tuần tự qua `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`, và xóa cứng `LX-DEL-001`.
  - Luồng **Nightly Batch** (`extract_nightly_batch(since_ts_ms=0)`) chỉ đọc trạng thái hiện tại trong bảng `cod_shipments`: trả về `9` vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), hoàn toàn không thấy `LX-DEL-001` (`batch_saw_delete = False`) và chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001` nên `batch_saw_intermediate_failed = False`.
  - Luồng **Log-based CDC** (`read_cdc_events("logix_m1_slot", include_tombstones=True)`) thu được:
    - `1` sự kiện xóa `op='d'` tại `lsn=14` cho `LX-DEL-001` với `after=None` và `before={"shipment_id": "LX-DEL-001", "cod_amount_vnd": 1500000, ...}`.
    - `1` bản ghi tombstone `{"key": "LX-DEL-001", "value": None}` đi kèm ngay sau sự kiện delete (phải kiểm tra `isinstance(e["value"], dict)` trước khi truy cập `e["value"]["op"]` hay `after` để tránh `TypeError`).
    - Đầy đủ `4` trạng thái theo đúng thứ tự LSN của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox

- **Commit:** `646971c` (`feat(m2): implement atomic outbox transaction and event router`)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m2 -v` → **3/3 PASSED**
- **Log đối chiếu:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Hành vi quan sát được và giải thích:**
  - Khi `fail_after_order=False`: `write_order_and_outbox_atomic` thực thi `insert_shipment` và `insert_outbox_event` trong cùng `with db.transaction():`, commit thành công trả về `True`; kiểm tra bảng `cod_shipments` có 1 bản ghi (`LX-OBX-01`, `620,000` VND) và `outbox_events` có 1 bản ghi `aggregateid="LX-OBX-01"`.
  - Khi `fail_after_order=True`: `RuntimeError` được ném ra ngay sau `insert_shipment` và trước `insert_outbox_event`; transaction tự động rollback toàn bộ, cả `get_all_orders()` và `get_all_outbox_events()` đều trả về `0` bản ghi, triệt tiêu tình trạng dữ liệu mồ côi của lỗi Dual Write.
  - Hàm `route_outbox_event` parse JSON từ `payload`, gửi tới topic `logix.outbox.event.Shipment`, giữ `key = outbox_record["aggregateid"]` nên 3 sự kiện liên tiếp (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) của cùng vận đơn `LX-KEY-99` rơi vào cùng 1 partition theo đúng thứ tự FIFO, kèm đủ headers `event_id` và `event_type`.

### M3 — Crash-and-Replay Proof

- **Commit:** `a626d58` (`feat(m3): implement at-least-once consumer and crash-replay proof`)
- **Lệnh kiểm tra:**
  - Core: `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m3 -v` → **2/2 PASSED** ([`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
  - Edge cases: `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` → **5/5 PASSED** ([`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt))
- **Kết quả 4 lượt đối chứng thực tế (`crash_after_n=4` trên 14 bản ghi của `logix_cod_events.jsonl`):**

| Lượt đối chứng | Chế độ Sink | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 Checksum |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | `merge` | Có (`n=4`) | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | `append` | Có (`n=4`) | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tích tách bạch nguyên nhân sai số:**
  - **Merge Sink bảo toàn 100% dữ liệu (`merge_matches_golden = True`):** Dù crash xảy ra ở thông điệp thứ 4 trước khi `commit_offset` được gọi và toàn bộ 4 thông điệp đầu được replay lại từ offset `0`, cơ chế `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` cùng `_delete_lsn` watermark đảm bảo không ghi đè dữ liệu mới hơn, không nhân đôi dòng trùng (`LX-2002`, `lsn=109`) và không làm sống lại dòng đã xóa (`LX-2003`). Các kiểm thử biên với `crash_after_n=2`, `crash_after_n=8` và batch chỉ gồm tombstone đều đạt.
  - **Sai số do bản chất Append (`12` dòng / `7,850,000` VND so với Golden `5` dòng / `2,650,000` VND):** Ngay cả khi **không crash** (`Append Baseline`), `CodSinkTable(mode="append")` vẫn dư 7 dòng vì lưu toàn bộ lịch sử update thành các dòng riêng biệt, không thể xóa bản ghi `LX-2003` đã bị delete (`op='d'`) và chèn lặp bản ghi retry `LX-2002` (`lsn=109`).
  - **Sai số tăng thêm thuần túy do Replay (`replay_extra_rows = 4`, từ `12` lên `16` dòng):** Khi crash sau 4 thông điệp trước lúc commit offset, 4 thông điệp đầu được nạp lại lần thứ 2 vào bảng append, làm phát sinh đúng `+4` dòng và tổng COD vọt từ `7,850,000` lên `10,900,000` VND (`append_corrupted = True`).

### M4 — Replication Slot Hygiene

- **Commit:** `e82e166` (`feat(m4): implement replication slot hygiene drill`)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m4 -v` → **1/1 PASSED**
- **Log đối chiếu:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Hành vi quan sát được và giải thích:**
  - Sau khi `pause_connector("logix_cod_slot")` và ghi 12 sự kiện nhiễu (`4096` bytes extra mỗi sự kiện) vào bảng `audit_noise` không thuộc publication, `confirmed_flush_lsn` bị ghim tại `0`, khiến `lag_while_paused_bytes` đạt **`50,918` bytes** (vượt ngưỡng cảnh báo `32,768` bytes → `alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** Gọi `resume_connector` và `emit_heartbeat` tạo giao dịch ghi vào `debezium_heartbeat` (thuộc publication), đẩy `confirmed_flush_lsn` vượt qua các LSN của bảng nhiễu → `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop Slot dài hạn):** Khi connector ngừng hẳn, gọi `drop_replication_slot("logix_cod_slot")` và `reclaim_wal()` giải phóng toàn bộ WAL bị giữ → `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Commit:** `ce6508e` (`feat(m5): implement BACKWARD schema compatibility check`)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m5 -v` → **2/2 PASSED**
- **Log đối chiếu:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Hành vi quan sát được và giải thích:**
  - `v1_baseline`: Chưa có schema trước đó cho subject `logix.public.cod_shipments-value` → chấp nhận, đăng ký `registered_version = 1`.
  - `v2_additive_with_default`: Thêm trường `cod_fee_vnd` (`type="int"`, `required=False`, `default=0`) → tương thích `BACKWARD` (consumer mới đọc bản ghi cũ dùng giá trị default `0`), chấp nhận và tăng lên `registered_version = 2`.
  - `v3_breaking_required_no_default`: Thêm trường bắt buộc `customs_clearance_code` (`required=True`) nhưng không có `"default"` → bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["customs_clearance_code"]`, lý do: `"New required field 'customs_clearance_code' has no default value"`.
  - `v4_breaking_type_change`: Đối chiếu với schema mới nhất hợp lệ (`v2`), trường `cod_amount_vnd` đổi kiểu từ `int` sang `string` → bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["cod_amount_vnd"]`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string'"`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc đối chiếu bộ cấu hình tham khảo trong `docs/references/docker/` với engine mô phỏng (không chạy cụm Docker hay nộp log pytest stretch):
- [`../../docs/references/docker/docker-compose.yml`](../../docs/references/docker/docker-compose.yml): PostgreSQL 18 bật `wal_level=logical` và `max_slot_wal_keep_size=2GB` (tương ứng phần giữ/cảnh báo WAL ở M4), kết hợp Apache Kafka `4.3.0` chạy chế độ **KRaft** không cần ZooKeeper và Debezium Connect `3.7.0.Final`.
- [`../../docs/references/docker/debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json): Cấu hình `plugin.name: pgoutput`, `publication.name: logix_pub` với `table.include.list` chỉ gồm `cod_shipments`, `outbox_events`, `debezium_heartbeat` (tương ứng `SourceDatabase.PUBLICATION_TABLES`), `tombstones.on.delete: true` (M1), `heartbeat.action.query` (M4) và SMT `io.debezium.transforms.outbox.EventRouter` lọc theo `logix.public.outbox_events` rồi route theo `aggregatetype` + khóa `aggregateid` (M2).
- [`../../docs/references/docker/dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql): Dùng `incremental_strategy='merge'` với `unique_key='shipment_id'`, `on_schema_change='append_new_columns'` (khớp logic chấp nhận cột mới có default ở M5), lọc `where op is not null` để bỏ qua tombstone (như `consume_batch_with_sink` ở M3) và dùng `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` để giữ bản ghi mới nhất theo LSN.

## 4. Quyết định kỹ thuật

- **Quyết định chọn thực thi At-Least-Once kết hợp Idempotent Merge Sink + theo dõi offset cho cả Tombstone (`TODO 4`):**
  - **Đầu vào / Đầu ra:** Nhận luồng `KafkaMessage` chưa commit đã sắp theo thứ tự LSN từ `broker.poll_ordered_by_lsn(topic, group_id)`; đầu ra là trạng thái bảng `cod_settlement` trong `CodSinkTable` và danh sách offset `(partition -> max_offset + 1)` được commit sau khi xử lý trọn vẹn batch.
  - **Lý do và đánh đổi:** Commit offset *sau* khi ghi sink đảm bảo không mất dữ liệu khi consumer crash giữa chừng (đánh đổi việc thông điệp sẽ được giao lặp lại khi replay, khác với At-Most-Once commit trước khi ghi dễ mất sự kiện vĩnh viễn). Để chịu được replay, sink phải có khóa idempotent theo `shipment_id` kết hợp kiểm tra `last_lsn` tăng đơn điệu và `_delete_lsn` watermark. Ngoài ra, vòng lặp cập nhật `max_offset_by_partition` ngay cả với bản ghi tombstone (`msg.value is None`) thay vì `continue` sớm, giúp batch chỉ gồm tombstone vẫn commit được offset và không kẹt lặp vô hạn.
  - **Khác biệt với production:** Trên production, việc ghi DB đích và lưu offset thường cần cơ chế idempotency trên storage bền vững (như `MERGE` trong BigQuery/Snowflake/dbt hoặc bảng offset chung transaction với sink) và xử lý thêm trường hợp rebalancing giữa nhiều partition consumer song song, trong khi mô phỏng chỉ chạy đơn luồng trong RAM.

## 5. Khó khăn và cách xử lý

1. **Xung đột lệnh `python` trên Windows:** Lệnh `python` mặc định trỏ vào stub `WindowsApps\python.exe` gây lỗi truy cập khi chạy trực tiếp từ terminal. **Cách xử lý:** Khởi tạo `.venv` bằng đường dẫn tuyệt đối tới bản cài Python `3.11.9` (`C:\Users\Admin\AppData\Local\Python\bin\python3.11.exe -m venv .venv`), cài `pytest==8.4.2` và chạy mọi lệnh kiểm thử qua `.\.venv\Scripts\python.exe`.
2. **Nguy cơ bỏ sót commit offset cho tombstone trong M3:** Khi đọc quy tắc "bỏ qua tombstone", nếu đặt `if msg.value is None: continue` ngay đầu vòng lặp thì `max_offset_by_partition` không được cập nhật cho partition chỉ có tombstone. **Cách xử lý:** Luôn cập nhật `max_offset_by_partition`, tăng `processed` và kiểm tra ngưỡng `crash_after_n` cho mọi bản ghi poll về, chỉ bỏ qua bước ghi xuống `CodSinkTable` khi `msg.value is None`; kiểm chứng đạt với `test_tombstone_only_batch_does_not_crash_consumer`.
3. **Encoding file log trên PowerShell Windows:** Xuất log bằng `Tee-Object` mặc định có thể ghi UTF-16LE khiến Git nhận diện nhầm là file nhị phân. **Cách xử lý:** Lưu trực tiếp stdout/stderr nguyên bản từ pytest dưới dạng UTF-8 không BOM (LF) vào `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt` mà không chỉnh sửa nội dung kiểm thử.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá đối chiếu [`../../docs/RUBRIC.md`](../../docs/RUBRIC.md):**
  - **CP1 / M1 (15/15):** Đạt đầy đủ hành vi Batch vs. CDC, 2/2 tests passed, có log và giải thích.
  - **CP2 / M2 (20/20):** Đạt atomic commit/rollback trong cùng transaction và routing theo `aggregateid`, 3/3 tests passed.
  - **CP3 / M3 (35/35 — bắt buộc):** Đạt đủ cả 2 tiêu chí Golden vs. Merge Crash/Replay (`5` dòng, `2,650,000` VND, trùng SHA-256) và Append Baseline vs. Append Crash/Replay (`12` lên `16` dòng, `replay_extra_rows = 4`), qua 2/2 core tests và 5/5 edge tests.
  - **CP4 / M4 (15/15):** Đạt cảnh báo lag `50,918 > 32,768` bytes, heartbeat đưa lag về `0`, drop + reclaim đưa retained WAL về `0`, 1/1 test passed.
  - **CP5 / M5 (15/15):** Đạt kiểm tra `v1`–`v4` theo quy tắc `BACKWARD` với tên trường và lý do từ chối cụ thể, 2/2 tests passed.
  - **Tính toàn vẹn `FROZEN`:** `17/17` file khóa khớp SHA-256 (`FROZEN OK`), toàn bộ `33/33` test trong `lab/tests` đạt. Tổng tự đánh giá: **100/100 điểm** phần kỹ thuật và bằng chứng; không có mục core nào chưa đạt.
- **Sử dụng AI và tự kiểm chứng:**
  - **Công cụ AI:** Antigravity.
  - **Mục đích sử dụng:** Phân tích yêu cầu các milestone M1–M5, gợi ý và hoàn thiện code cho `TODO 1–7` trong `lab/src/template.py`, hỗ trợ chạy lệnh kiểm thử, xuất log và tổng hợp số liệu/soạn thảo cấu trúc báo cáo.
  - **Cách tự kiểm chứng:** Đọc đối chiếu từng hàm trong `template.py` với `pipeline_engine.py` và `test_lab.py`; tự kiểm tra kết quả chạy thật của `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), smoke run `template.py`, cùng toàn bộ `33` bài test `pytest` (`10` core, `5` edge cases, `13` frozen, `5` content scope) không có bất kỳ sửa đổi nào trên bộ test hoặc file khóa.

## 7. Tài liệu tham khảo

- Tài liệu đề bài và hướng dẫn nội bộ Lab 18: [`../../README.md`](../../README.md), [`../../docs/student_guide.md`](../../docs/student_guide.md), [`../../docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`../../docs/RUBRIC.md`](../../docs/RUBRIC.md), [`../../docs/RULES.md`](../../docs/RULES.md), [`../../docs/SUBMISSION.md`](../../docs/SUBMISSION.md).
- Cấu hình tham khảo Docker & dbt của bài: [`../../docs/references/docker/docker-compose.yml`](../../docs/references/docker/docker-compose.yml), [`../../docs/references/docker/debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json), [`../../docs/references/docker/dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql).
- Tài liệu khái niệm chuẩn của PostgreSQL Logical Replication (`wal_level=logical`, replication slots), Debezium Outbox Event Router SMT và Confluent Schema Registry `BACKWARD` compatibility.
