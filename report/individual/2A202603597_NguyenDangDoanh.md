# Báo cáo cá nhân — Lab 18

> Các mục đánh dấu **[TỰ VIẾT]** là phần giải thích bạn phải tự viết bằng lời của mình (theo docs/RULES.md). Xóa dòng ghi chú này trước khi nộp.

## 1. Thông tin

- Họ và tên: Nguyễn Đăng Doanh
- MSSV: 2A202603597
- Lớp: **[TỰ ĐIỀN]**
- Repo bài nộp: https://github.com/doanhnguyen28/K5-L3L4-Track2-DAY18-NguyenDangDoanh-2A202603597-Data-Pipelines
- Commit được nộp: **[ĐIỀN hash commit cuối sau khi push]**
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.15.2 (.venv), pytest 8.4.2, Windows 11 (Git Bash / MINGW64)

## 2. Tóm tắt cách làm

**[TỰ VIẾT]** Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay. Nêu giới hạn mô phỏng: engine SQLite mô phỏng WAL, replication slot, Kafka và registry, không thay thế Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

- Code: [lab/src/template.py](../../lab/src/template.py)
- Log: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) — `10 passed`; [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) — `18 passed`
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2/2 passed.

| Quan sát | Kết quả chạy |
|---|---|
| Số vận đơn trong nightly batch | 9 (seed 10, xóa LX-DEL-001) |
| `batch_saw_delete` | False |
| `batch_saw_intermediate_failed` | False (batch chỉ thấy COD_COLLECTED) |
| CDC delete event (op=d) cho LX-DEL-001 | 1 (`after = None`, `before.shipment_id = LX-DEL-001`) |
| Tombstone (`value = None`) | 1 |
| `cdc_hop_statuses` của LX-HOP-001 | CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED |

**[TỰ VIẾT]** Giải thích vì sao batch mù trước DELETE/trạng thái trung gian còn CDC thì không.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → 3/3 passed.

- Ghi thành công: `cod_shipments` 1 dòng, `outbox_events` 1 dòng, `aggregateid = LX-OBX-01`.
- `fail_after_order=True`: RuntimeError, cả hai bảng 0 dòng (rollback).
- Routing: topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, 3 sự kiện cùng 1 partition, thứ tự CREATED → IN_TRANSIT → COD_COLLECTED, headers `event_id`/`event_type`.

**[TỰ VIẾT]** Giải thích dual write và vì sao key theo aggregateid giữ thứ tự.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → 2/2 passed. `crash_after_n = 4`.

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| 2. Merge có crash + replay | 5 | 2.650.000 | `f5f29671…98fa56` (khớp golden) |
| 3. Append không crash (baseline) | 12 | 7.850.000 | `36500a95…b17a9` |
| 4. Append có crash + replay | 16 | 10.900.000 | `dee53df5…4b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 16 − 12 = 4`.
- Sai số do bản chất append (so với merge): 12 − 5 = 7 dòng, 7.850.000 − 2.650.000 = 5.200.000 đồng — có cả khi không crash.
- Sai số tăng thêm do replay: 4 dòng, 10.900.000 − 7.850.000 = 3.050.000 đồng.
- Edge test: crash sau 2 và sau 8 thông điệp đều cho merge khớp golden với cùng SHA-256.

**[TỰ VIẾT]** Giải thích at-least-once, vì sao commit offset sau khi ghi sink, vì sao upsert + LSN guard idempotent còn append thì không.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → 1/1 passed.

| Đo | Kết quả |
|---|---:|
| Lag khi connector tạm dừng (12 noise × 4096 B) | 50.918 byte (> 32.768 → alert) |
| Lag sau resume + heartbeat | 0 |
| Retained WAL sau drop slot + reclaim | 0 |

**[TỰ VIẾT]** Giải thích vì sao slot bị dừng giữ WAL, khi nào dùng heartbeat và khi nào drop slot.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → 2/2 passed.

| Schema | compatible | version | breaking_fields |
|---|---|---|---|
| v1 baseline | True | 1 | — |
| v2 thêm `cod_fee_vnd` có default | True | 2 | — |
| v3 thêm `customs_clearance_code` bắt buộc, không default | False | None | `customs_clearance_code` |
| v4 đổi `cod_amount_vnd` int → string | False | None | `cod_amount_vnd` |

**[TỰ VIẾT]** Giải thích quy tắc BACKWARD (consumer mới đọc dữ liệu cũ) và giới hạn của bộ kiểm giản lược.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

**[TỰ VIẾT hoặc ghi "Không làm phần tham khảo".]**

## 4. Quyết định kỹ thuật

**[TỰ VIẾT]** Gợi ý: đặt `commit_offset` sau vòng lặp (không trong `finally`) để crash không làm mất thông điệp; đánh đổi là nhận trùng → sink phải idempotent.

## 5. Khó khăn và cách xử lý

**[TỰ VIẾT]**

## 6. Tự đánh giá và sử dụng AI

**[TỰ VIẾT]** Đối chiếu từng CP với docs/RUBRIC.md. Khai báo: dùng Claude Code (AI) hỗ trợ viết code cho `lab/src/template.py`; tự kiểm chứng bằng `check_frozen.py`, smoke run và pytest (log trong lab/results). Ghi phần bạn đã tự đọc hiểu/kiểm tra.

## 7. Tài liệu tham khảo

**[TỰ VIẾT]** Ví dụ: docs/student_guide.md, docs/references/README.md của repo.
