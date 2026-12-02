# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Dương Thanh Bình
- **MSSV:** 2A202603531
- **Lớp:** K5 · L3/L4 · Track2 *H201*
- **Repo bài nộp:** https://github.com/BinhThanh313/K5-L3L4-Track2-DAY18-DuongThanhBinh-2A202603531-Data-Pipelines
- **Commit được nộp:** `6b55ba3` (code M1–M5 và log kiểm thử; cập nhật mã commit vào báo cáo ở commit tiếp theo)
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Python: `3.12.8`
  - Hệ điều hành: `Windows-11-10.0.26300-SP0`
  - Dependency: `pytest 8.4.2` (cùng thư viện chuẩn Python: `sqlite3`, `json`, `hashlib`)

---

## 2. Tóm tắt cách làm

Trong Lab 18, toàn bộ 5 milestone cốt lõi (M1–M5) được triển khai trong [template.py](../../lab/src/template.py) trên bộ dữ liệu vận đơn tổng hợp LogiX-VN:

1. **Luồng CDC → Outbox → Sink:**
   - **M1 (Delete Visibility):** Khởi tạo `SourceDatabase`, tạo replication slot ở `start_lsn=0` trước khi nạp seed, thực hiện chuyển trạng thái trung gian (`IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`) và xóa cứng (`hard_delete_shipment`), sau đó so sánh kết quả đọc batch với luồng CDC (gồm sự kiện delete `op="d"` và tombstone `value=None`).
   - **M2 (Transactional Outbox):** Đặt thao tác ghi vào `cod_shipments` và `outbox_events` trong cùng một transaction (`with db.transaction():`) để tránh dual write khi lỗi xảy ra giữa chừng; mô phỏng Outbox Event Router định tuyến vào topic `{prefix}.outbox.event.{aggregatetype}` với Kafka key là `aggregateid` để giữ thứ tự theo partition.
   - **M3 (Crash-and-Replay Proof):** Cài đặt consumer at-least-once (`consume_batch_with_sink`) xử lý an toàn tombstone, ghi sink trước rồi mới commit offset sau khi xử lý xong batch; chạy 4 lượt đối chứng (*Merge Golden*, *Merge Crash & Replay*, *Append Baseline không crash*, *Append Crash & Replay*) để tách biệt sai số do bản chất sink append với sai số tăng thêm do replay.
   - **M4 (Replication Slot Hygiene):** Tạm dừng connector, ghi dữ liệu nhiễu để WAL lag vượt ngưỡng cảnh báo `32.768` byte, rồi kiểm chứng 2 hướng phục hồi: bật lại connector + phát heartbeat để kéo lag về `0`, và drop slot + reclaim WAL để giải phóng toàn bộ retained WAL về `0`.
   - **M5 (Schema Evolution BACKWARD):** Kiểm tra tương thích ngược giữa schema ứng viên với phiên bản mới nhất trên `LocalSchemaRegistry`; chấp nhận thêm trường mới có `default`, từ chối trường mới bắt buộc (`required=True`) thiếu `default` và từ chối đổi kiểu dữ liệu (`type`).

2. **Giới hạn của mô phỏng cục bộ:**
   - Engine sử dụng SQLite `:memory:` để mô phỏng WAL, publication, replication slot, Kafka broker phân vùng và Schema Registry cục bộ.
   - Mô phỏng này giúp kiểm chứng logic một cách tất định (deterministic) trên laptop nhưng không thay thế vận hành thực tế trên cụm PostgreSQL/Debezium/Kafka (chưa có mạng phân tán, rebalance consumer group thật, disk I/O thật hay đầy đủ chuẩn Avro/Protobuf của Schema Registry production).

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [lab/src/template.py](../../lab/src/template.py)
- **Kiểm tra file khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log kiểm thử core (10/10 passed):** [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt)
- **Log kiểm thử edge cases & frozen (18/18 passed):** [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (2/2 passed; toàn bộ trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế:**
  - Nightly batch trả về `9` vận đơn (`batch_saw_delete = False`, `LX-DEL-001` không còn trong bảng; `batch_saw_intermediate_failed = False` vì batch chỉ thấy trạng thái cuối `COD_COLLECTED`).
  - Luồng CDC từ WAL ghi nhận đủ `1` sự kiện delete (`op = "d"`, `before.shipment_id = "LX-DEL-001"`, `after = None`), `1` bản ghi tombstone (`value = None`), và đầy đủ chuỗi trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` (3/3 passed; toàn bộ trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế:**
  - Khi `fail_after_order=False`, `write_order_and_outbox_atomic` trả về `True`, cả hai bảng `cod_shipments` và `outbox_events` đều có đúng 1 bản ghi với `aggregateid = "LX-OBX-01"`.
  - Khi `fail_after_order=True`, hàm ném `RuntimeError` trước khi ghi outbox; nhờ `with db.transaction():`, SQLite rollback toàn bộ nên cả hai bảng đều có `0` bản ghi, triệt tiêu lỗi dual write.
  - `route_outbox_event` gửi đúng topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, kèm headers `event_id` và `event_type`, đảm bảo cả 3 sự kiện của cùng vận đơn vào chung 1 partition và giữ đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`.

### M3 — Crash-and-Replay Proof
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (2/2 passed) và edge tests trong [pytest-edge.txt](../../lab/results/pytest-edge.txt) (kể cả tombstone-only batch, crash ở vị trí 2 và 8, đối chứng append baseline).
- **Bảng đối chứng 4 lượt chạy thực tế (`crash_after_n = 4`):**

| Lượt chạy | Chế độ Sink | Crash/Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | `merge` | Crash sau 4 msg → Replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | `append` | Crash sau 4 msg → Replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tích sai số:**
  - **Merge Sink:** Khớp tuyệt đối Golden Run (`merge_matches_golden = True`, cùng 5 dòng, 2.650.000 VND và cùng mã SHA-256) nhờ upsert theo khóa chính `shipment_id` kết hợp kiểm tra LSN đơn điệu và delete watermark.
  - **Tách biệt sai số Append vs Replay:** Ngay cả khi **không crash**, Append Sink đã có **12 dòng** và tổng **7.850.000 VND** (lệch so với 5 dòng / 2.650.000 VND của Merge) vì append ghi chồng tất cả các bản ghi cập nhật (`op="u"`), sự kiện trùng retry có sẵn trong log (`lsn=109`), và không thể xóa bản ghi đã hard-delete (`LX-2003`). Khi xảy ra **crash sau 4 thông điệp trước lúc commit offset và replay**, Append Sink bị ghi lặp thêm đúng **4 dòng** (`replay_extra_rows = 16 - 12 = 4`), đẩy tổng số dòng lên **16** và tổng COD lên **10.900.000 VND** (`append_corrupted = True`).

### M4 — Replication Slot Hygiene
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` (1/1 passed; toàn bộ trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế (`wal_alert_threshold_bytes = 32768`, `noise_writes = 12`):**
  - Khi connector bị pause và bảng ngoài publication phát sinh tải ghi: `lag_while_paused_bytes = 50918` byte (> `32768` byte) → `alert_triggered = True`.
  - Phục hồi A (resume + heartbeat): `lag_after_heartbeat_bytes = 0`.
  - Phục hồi B (drop slot + reclaim WAL): `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` (2/2 passed; toàn bộ trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế trên `subject = "logix.public.cod_shipments-value"`:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd` có `default: 0`): `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`, lý do: `New required field 'customs_clearance_code' is missing a default value`.
  - `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`, lý do: `Field 'cod_amount_vnd' changed type from 'int' to 'string'`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)
- Đã bỏ qua việc chạy cụm Docker thật theo phạm vi core của bài.

---

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong `consume_batch_with_sink`, thực hiện ghi toàn bộ thay đổi xuống sink và xử lý kiểm tra `msg.value is None` (tombstone) **trước**, sau đó mới gọi `broker.commit_offset(...)` khi vòng lặp hoàn tất không lỗi (không commit trong `finally`).
- **Đánh đổi & tác động:**
  - Đảm bảo ngữ nghĩa **at-least-once** (không mất dữ liệu khi consumer chết giữa batch), nhưng chấp nhận dữ liệu có thể bị gửi lặp khi replay.
  - Vì vậy sink bắt buộc phải có tính **idempotent** (như `CodSinkTable(mode="merge")` dùng `ON CONFLICT ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` và delete watermark) để kết quả cuối cùng không bị sai lệch.
  - **Khác biệt với production:** Trong hệ thống thật (Kafka + Postgres/ClickHouse/Iceberg), cần cân nhắc kích thước batch, chiến lược commit theo partition, dead-letter queue (DLQ) cho bản ghi lỗi schema và cơ chế compaction/tombstone retention trên broker.

---

## 5. Khó khăn và cách xử lý

- **Xử lý bản ghi tombstone (`value = None`):** Nếu truy cập trực tiếp `msg.value["op"]` hoặc `e["value"]["op"]` mà chưa kiểm tra `None` sẽ gây `TypeError`. Đã xử lý bằng cách kiểm tra `isinstance(e["value"], dict)` ở M1 và nhánh riêng `if msg.value is None: processed += 1` ở M3, đồng thời xác minh qua edge test `test_tombstone_only_batch_does_not_crash_consumer`.
- **Phân biệt sai số của Append Sink và sai số do Replay ở M3:** Ban đầu dễ nhầm toàn bộ chênh lệch giữa 16 dòng (append crash/replay) và 5 dòng (merge golden) là do replay. Sau khi bổ sung lượt đối chứng `append_baseline` (không crash = 12 dòng), đã tách rõ +7 dòng do cơ chế append và +4 dòng tăng thêm đúng bằng `crash_after_n` do replay.

---

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo [docs/RUBRIC.md](../../docs/RUBRIC.md):**
  - CP1 / M1 (15/15): Đạt — đủ hành vi batch vs CDC, 2/2 test pass.
  - CP2 / M2 (20/20): Đạt — atomic commit/rollback và outbox routing đúng, 3/3 test pass.
  - CP3 / M3 (35/35): Đạt — đủ cả hai tiêu chí bắt buộc (merge khớp golden SHA-256; append tăng từ 12 lên 16 dòng khi replay 4 thông điệp), 2/2 core + edge tests pass.
  - CP4 / M4 (15/15): Đạt — lag vượt 32.768 byte, heartbeat về 0, drop + reclaim về 0, 1/1 test pass.
  - CP5 / M5 (15/15): Đạt — chấp nhận v1/v2, từ chối v3/v4 đúng tên trường và lý do, 2/2 test pass.
  - **Tổng tự đánh giá:** 100/100 (chưa có phần nào bị thiếu trong core).
- **Khai báo sử dụng AI:**
  - **Công cụ:** Antigravity (trợ lý AI trong IDE).
  - **Mục đích sử dụng:** Tóm tắt yêu cầu đề bài, giải thích ý nghĩa output `pytest` (`passed`/`deselected`), gợi ý cài đặt các hàm TODO 1–7 trong `lab/src/template.py` và trích xuất số liệu chạy thực tế để đối chiếu khi hoàn thiện báo cáo.
  - **Tự kiểm chứng:** Đã tự chạy lại toàn bộ lệnh `check_frozen.py`, smoke test `template.py`, từng milestone `m1`–`m5`, và lưu 2 file log thật `pytest-core.txt` (`10 passed`), `pytest-edge.txt` (`18 passed`) trên máy cá nhân; rà soát lại logic từng hàm để sẵn sàng giải thích khi kiểm tra tại lớp.

---

## 7. Tài liệu tham khảo

- Tài liệu đề bài và hướng dẫn trong repo: [README.md](../../README.md), [docs/student_guide.md](../../docs/student_guide.md), [docs/exercises.md](../../docs/exercises.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md).
