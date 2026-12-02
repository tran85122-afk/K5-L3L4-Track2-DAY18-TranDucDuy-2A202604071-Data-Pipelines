# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Đức Duy
- MSSV: 2A202604071
- Lớp: K5 - L3/L4 - Track 2
- Repo bài nộp: https://github.com/tran85122-afk/K5-L3L4-Track2-DAY18-TranDucDuy-2A202604071-Data-Pipelines
- Commit được nộp: 688d953 (code và log kiểm thử; cập nhật mã commit trong báo cáo ở commit cuối trên main)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows 11 Home (10.0.26300), pytest 8.4.2 trong `.venv`

## 2. Tóm tắt cách làm

Luồng tổng thể: Dữ liệu vận đơn đi từ SourceDatabase → định tuyến qua LocalKafkaBroker → ghi xuống CodSinkTable, kèm kiểm duyệt schema BACKWARD ở LocalSchemaRegistry.

Phạm vi đã làm: Hoàn thiện đủ 5 checkpoint trong lab/src/template.py, trọng tâm là chứng minh 4 lượt đối chứng crash/replay ở M3.

Giới hạn mô phỏng: Bài dùng SQLite trong RAM để mô phỏng WAL, slot, Kafka và registry trong 1 tiến trình cục bộ — không thay thế cụm Postgres/Debezium/Kafka/Schema Registry production thật (không có mạng phân tán, disk I/O thật, Kafka compaction hay toàn bộ luật Avro).

## 3. Kết quả và bằng chứng

- Code: [lab/src/template.py](../../lab/src/template.py) (commit ghi ở mục 1)
- Log: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) — `10 passed`; [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) — `18 passed`
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → `2 passed, 8 deselected`
- Quan sát:
  - Batch (`extract_nightly_batch`) trả về 9 vận đơn: `LX-1001`…`LX-1008`, `LX-HOP-001`; không có `LX-DEL-001`; `LX-HOP-001` chỉ còn `COD_COLLECTED`.
  - CDC (`read_cdc_events`): trạng thái `LX-HOP-001` theo LSN = `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
  - CDC delete: `op="d"`, `lsn=14`, `before.shipment_id="LX-DEL-001"` (1.500.000đ), `after=null`.
  - Tombstone: `{"key": "LX-DEL-001", "value": None}`.

- Nightly batch chỉ truy vấn trạng thái cuối cùng (hiện tại) của bảng `cod_shipments` tại thời điểm chạy, nên bỏ sót hoàn toàn các đơn đã bị xóa cứng (hard delete) trước khi batch quét và làm mất mọi trạng thái trung gian đã bị ghi đè qua các lệnh `UPDATE` trong ngày.
- Ngược lại, log-based CDC đọc tuần tự từ Write-Ahead Log (WAL) bắt đầu từ LSN 1 (sau mốc khởi tạo `0`), nên giữ đủ toàn bộ các lần chuyển trạng thái và cả sự kiện xóa `op="d"` kèm dữ liệu cũ trong trường `before`.
- Bản ghi tombstone (`value=None`) dùng để báo hiệu cho cơ chế Log Compaction của Kafka xóa bỏ hoàn toàn key tương ứng khỏi topic ở chu kỳ nén tiếp theo; khi xử lý trong code cần kiểm tra `value is None` trước khi đọc `op` để tránh lỗi `TypeError`.

### M2 — Transactional Outbox

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → `3 passed, 7 deselected`
- Quan sát:
  - Ghi thành công: `cod_shipments` 1 dòng, `outbox_events` 1 dòng; WAL có `(1, cod_shipments, c)` và `(2, outbox_events, c)`.
  - `fail_after_order=True`: ném `RuntimeError("Simulated mid-tx failure")`; sau rollback `cod_shipments` 0 dòng, `outbox_events` 0 dòng, WAL 0 dòng.
  - Routing: topic `logix.outbox.event.Shipment`; 3 sự kiện key LX-KEY-99 cùng partition 4 (offset 0, 1, 2); headers `event_id`, `event_type`.

- Lỗi dual write xảy ra khi ứng dụng ghi tách biệt vào hai hệ thống độc lập là Database (`cod_shipments`) và Kafka; nếu tiến trình sập giữa chừng thì DB đã có đơn nhưng Kafka không có sự kiện, gây lệch pha dữ liệu.
- Transactional outbox gom lệnh ghi hai bảng `cod_shipments` và `outbox_events` vào chung một ACID transaction (`with db.transaction():` với cơ chế `BEGIN` / `COMMIT` / `ROLLBACK`) nên khi gặp lỗi giữa chừng (`fail_after_order=True`), SQLite thực hiện rollback hủy ngược cả hai lệnh ghi, đưa cả hai bảng và WAL về `0` dòng.
- Router đặt Kafka key bằng `aggregateid` (`shipment_id`) vì Kafka chỉ đảm bảo thứ tự FIFO trong cùng 1 partition; đặt `key = aggregateid` (`LX-KEY-99`) giúp cả 3 sự kiện (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) của cùng đơn đi vào cùng `partition 4` (`offset 0, 1, 2`).

### M3 — Crash-and-Replay Proof

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → `2 passed, 8 deselected`; edge `test_multiple_crashes_still_match_golden_checksum` (crash n=2 và n=8) và `test_append_control_isolates_replayed_rows` pass.
- Bốn lượt đối chứng (`run_crash_and_replay_proof(crash_after_n=4)`):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash sau 4 msg + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` (khớp golden) |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash sau 4 msg + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` (append_corrupted=True) |

- `replay_extra_rows = 16 − 12 = 4`.
- Khi crash: offset đã commit của cả 6 partition = 0; merge sink có 3 dòng, append sink có 4 dòng; lần replay đọc lại 14 message.
- Merge cuối: `LX-2001` COD_COLLECTED (lsn 107), `LX-2002` COD_COLLECTED (109), `LX-2004` IN_TRANSIT (112), `LX-2005` COD_COLLECTED (111), `LX-2006` PREPAID_DELIVERED (110); `LX-2003` đã bị xóa.
- Append cuối: `LX-2001` 5 dòng, `LX-2002` 4 dòng, `LX-2003` 2 dòng (dù đã xóa ở nguồn), `LX-2004` 2, `LX-2005` 2, `LX-2006` 1.

- So sánh 4 lượt đối chứng giúp tách hai nguồn sai số: bản chất append đã làm bảng tăng từ `5 → 12` dòng (`2.650.000 → 7.850.000` VND) ngay cả khi không crash vì chế độ này chèn thêm dòng mới cho mọi sự kiện `c`/`u` (`6 c + 6 u = 12`), bỏ qua lệnh xóa `op="d"` của `LX-2003` và không gộp bản duplicate retry `LX-2002 (lsn=109)`; còn crash sau 4 tin rồi replay chỉ làm tăng thêm đúng `+4` dòng (`12 → 16`, `replay_extra_rows = 4`) và `+3.050.000` VND (`7.850.000 → 10.900.000` VND).
- Merge sink giữ nguyên `5` dòng, `2.650.000` VND và trùng SHA-256 sau replay nhờ 3 cơ chế: upsert theo khóa chính `shipment_id` (`ON CONFLICT DO UPDATE`), LSN guard (`WHERE excluded.last_lsn >= cod_settlement.last_lsn`) chặn dữ liệu cũ ghi đè dữ liệu mới, và delete watermark (`_delete_lsn`) chặn đơn `LX-2003` đã xóa ở `lsn=108` bị hồi sinh.
- Trong `consume_batch_with_sink`, không được đặt `commit_offset` trong khối `finally` vì nếu xảy ra crash mà offset vẫn bị commit thì lần chạy lại sẽ bỏ qua các tin đang xử lý dở thay vì replay, làm hỏng cơ chế at-least-once.

### M4 — Replication Slot Hygiene

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → `1 passed, 9 deselected`
- Quan sát: `lag_while_paused_bytes = 50918` (> 32768 → `alert_triggered=True`); `lag_after_heartbeat_bytes = 0`; `retained_wal_after_drop_bytes = 0`.

- Khi connector bị pause nhưng chưa xóa slot, `confirmed_flush_lsn` đứng yên tại `0` nên dù `audit_noise` nằm ngoài publication, mọi bảng trong cùng cụm DB vẫn dùng chung một WAL khiến Postgres không được dọn các trang WAL sau mốc đó (`12` bản ghi `audit_noise` × ~4.243 byte = `50.918` byte, vượt ngưỡng `32.768` byte).
- Dùng **heartbeat** (`lag → 0`) khi vẫn muốn duy trì pipeline CDC (connector bật lại hoặc bảng nghiệp vụ ít ghi) bằng cách ghi vào bảng `debezium_heartbeat` (thuộc publication) để đẩy `confirmed_flush_lsn` tiến lên; còn dùng **drop slot + reclaim WAL** (`retained → 0`) khi ngừng CDC dài hạn hoặc tắt hẳn connector để thu hồi toàn bộ WAL, với đánh đổi là mất mốc LSN cũ và phải chạy snapshot lại từ đầu nếu bật lại CDC sau này.

### M5 — Schema Evolution BACKWARD

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → `2 passed, 8 deselected`

| Schema | compatible | registered_version | Lý do |
|---|---|---|---|
| v1_baseline | True | 1 | schema đầu tiên của subject |
| v2_additive_with_default | True | 2 | thêm `cod_fee_vnd` có default 0 |
| v3_breaking_required_no_default | False | None | `New required field 'customs_clearance_code' has no default` |
| v4_breaking_type_change | False | None | `Field 'cod_amount_vnd' type changed int -> string` |

BACKWARD = Consumer schema mới vẫn đọc được tin nhắn schema cũ → thêm cột có default (v2) được duyệt (ver 2); thêm cột required thiếu default (v3) hoặc đổi type (v4) bị từ chối, không tăng version. Bộ kiểm tra BACKWARD này là bản giản lược cho học tập, không thay thế toàn bộ quy tắc Avro hoặc Schema Registry production.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo Docker/dbt.

## 4. Quyết định kỹ thuật

- **Quyết định chọn:** Áp dụng ngữ nghĩa at-least-once (ghi sink trước, commit offset sau) kết hợp `CodSinkTable(mode="merge")` thay vì commit offset trước khi ghi sink (nguy cơ mất dữ liệu nếu crash) hoặc dùng `CodSinkTable(mode="append")` (lệch thành `16` dòng / `10.900.000` VND khi replay).
- **Đầu vào/đầu ra & đánh đổi:** Với đầu vào `logix_cod_events.jsonl` (`14` thông điệp gồm 6 `c`, 6 `u` có 1 retry, 1 `d`, 1 tombstone; crash sau 4 tin), đầu ra giữ chính xác `5` dòng, `2.650.000` VND và trùng `golden_sha256` (`f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56`); đánh đổi là phải duy trì khóa chính `shipment_id`, cột `last_lsn`, bộ nhớ `_delete_lsn` watermark và chấp nhận chi phí xử lý lặp khi crash để đổi lấy độ chính xác tuyệt đối cho số tiền COD.
- **Mô phỏng vs Production:** Trong lab mọi thứ chạy trên 1 tiến trình SQLite trong RAM và đọc tuần tự qua `poll_ordered_by_lsn`, còn thực tế production có Postgres WAL trên đĩa thật, Kafka/Debezium phân tán nhiều consumer song song, rebalance partition, lỗi mạng và hệ thống Data Warehouse/Lakehouse quy mô lớn.

## 5. Khó khăn và cách xử lý

- Vướng mắc: Ban đầu làm xong code nhưng chưa nắm rõ vì sao Append đã lệch lên 12 dòng trước khi crash và cơ chế tombstone (value=None) / delete watermark hoạt động thế nào.
- Cách xử lý: Đọc lại code, chạy từng milestone M1–M5 bằng lệnh Python in JSON chi tiết, đọc đối chiếu pipeline_engine.py, sau đó chạy lại toàn bộ check_frozen.py, autograder (10/10) và edge + frozen (18/18) để kiểm chứng.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Test | Ghi chú |
|---|---:|---|---|
| CP1 / M1 | 15 | 2/2 pass | Đạt 15/15 — đã tự chạy đối chiếu JSON batch vs CDC |
| CP2 / M2 | 20 | 3/3 pass | Đạt 20/20 — đã kiểm chứng rollback và partition |
| CP3 / M3 | 35 | 2/2 pass + 2 edge pass | Đạt 35/35 — đủ 4 lượt đối chứng và SHA-256 |
| CP4 / M4 | 15 | 1/1 pass | Đạt 15/15 — đã đo lag, heartbeat và drop slot |
| CP5 / M5 | 15 | 2/2 pass | Đạt 15/15 — đã kiểm v1–v4 |

Sử dụng AI:
- Công cụ: Claude Code (model Claude Opus 5.5).
- Mục đích: giải thích đề/engine; gợi ý và viết code TODO 1–7 trong `lab/src/template.py`; điền sẵn khung bằng chứng (lệnh, bảng số liệu đã tự chạy) ở mục 1, 3, 6, 7.
- Không dùng AI để sửa engine, test, dữ liệu hay nội dung log.
- Tự đọc lại từng hàm TODO 1–7 trong lab/src/template.py và đối chiếu API trong lab/src/pipeline_engine.py.
- Tự chạy check_frozen.py (17/17 OK), template.py, từng milestone m1–m5, test_edge_cases.py, và in output JSON thật (đối chiếu 4 SHA-256 ở M3, lag 50.918 byte ở M4, lý do từ chối v3/v4 ở M5).
- Tự chạy lại pytest ra pytest-core.txt (10 passed) và pytest-edge.txt (18 passed) và tự viết toàn bộ phần giải thích báo cáo.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `README.md`, `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`, `lab/src/pipeline_engine.py`.
- Không dùng nguồn ngoài; công cụ AI đã khai ở mục 6.