# Báo cáo cá nhân — Lab 18

> **Khai báo sử dụng AI:** code trong `lab/src/template.py` và nội dung báo cáo này được viết với sự hỗ trợ của Claude Code (AI), theo cho phép của giảng viên với điều kiện ghi rõ. Mọi số liệu trong báo cáo lấy từ lần chạy thật trên máy của tôi (log trong `lab/results`), không phải số mẫu của đề. Chi tiết ở mục 6.

## 1. Thông tin

- Họ và tên: Nguyễn Đăng Doanh
- MSSV: 2A202603597
- Lớp: K5 · L3/L4 · Track2
- Repo bài nộp: https://github.com/doanhnguyen28/K5-L3L4-Track2-DAY18-NguyenDangDoanh-2A202603597-Data-Pipelines
- Commit được nộp: commit cuối trên nhánh `main`. Code M1–M5 hoàn tất ở commit `c035744`; log test thêm ở `8cef6c9`.
- Môi trường: Python 3.15.2 trong `.venv` của repo, pytest 8.4.2, Windows 11 (Git Bash / MINGW64).

## 2. Tóm tắt cách làm

Bài mô phỏng một pipeline dữ liệu COD của LogiX-VN đi qua bốn bước:

1. **Nguồn (OLTP):** `SourceDatabase` ghi vào bảng `cod_shipments` và đồng thời ghi một dòng vào `wal_log`, tương tự WAL của Postgres với `wal_level=logical`. Replication slot nhớ vị trí `confirmed_flush_lsn` mà connector đã xác nhận.
2. **CDC / Outbox:** `read_cdc_events` đọc WAL thành envelope kiểu Debezium (`op`, `before`, `after`, `lsn`) và thêm tombstone sau mỗi delete. Với outbox, đơn hàng và sự kiện được ghi trong cùng một transaction, sau đó router đưa sự kiện vào topic theo `aggregatetype` và đặt key bằng `aggregateid`.
3. **Kafka:** `LocalKafkaBroker` chia partition theo hash MD5 của key và lưu offset theo consumer group.
4. **Sink:** `CodSinkTable` có hai chế độ: `merge` (upsert theo `shipment_id`, có chặn LSN cũ) và `append` (chỉ INSERT).

Phần trọng tâm M3 chạy **bốn lượt đối chứng** trên cùng file `logix_cod_events.jsonl` (14 thông điệp, gồm 1 delete, 1 tombstone và 1 bản ghi trùng `lsn=109`): merge không crash, merge có crash + replay, append không crash và append có crash + replay. Mỗi lượt dùng broker và sink mới để không ảnh hưởng lẫn nhau.

Đã hoàn thành CP0–CP5. Phần tham khảo Docker/dbt chỉ đọc cấu hình, không chạy.

**Giới hạn mô phỏng:** engine dùng SQLite trong RAM. WAL, slot, Kafka và Schema Registry chỉ là mô hình giảng dạy. Không có connector Debezium, không có mạng, không có rebalance consumer group. Lag WAL được tính bằng tổng `payload_bytes` giả lập chứ không phải byte WAL thật. Kết quả chứng minh đúng logic, không chứng minh vận hành trên Postgres/Kafka thật.

## 3. Kết quả và bằng chứng

- Code: [lab/src/template.py](../../lab/src/template.py)
- Log: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) — `10 passed`; [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) — `18 passed`
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- Smoke `python lab/src/template.py`: chạy hết, không crash.

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2/2 passed. Commit `7a45470`.

| Quan sát | Kết quả chạy |
|---|---|
| Số vận đơn trong nightly batch | 9 (seed có 10, đã xóa LX-DEL-001) |
| `batch_saw_delete` | False |
| `batch_saw_intermediate_failed` | False (batch chỉ thấy COD_COLLECTED) |
| CDC delete event (op=d) cho LX-DEL-001 | 1 (`after = None`, `before.shipment_id = LX-DEL-001`) |
| Tombstone (`value = None`) | 1 |
| `cdc_hop_statuses` của LX-HOP-001 | CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED |

Nightly batch thực chất là `SELECT * FROM cod_shipments WHERE updated_at_ms >= watermark`. Nó chỉ chụp **trạng thái hiện tại** tại thời điểm chạy, nên:
- dòng đã bị xóa cứng không còn trong bảng để SELECT ra, và downstream không bao giờ biết LX-DEL-001 đã bị xóa;
- ba lần cập nhật trong cùng một khoảng giữa hai lần batch bị gộp lại thành trạng thái cuối, nên `DELIVERY_FAILED` mất hẳn.

Log-based CDC đọc **lịch sử thay đổi** từ WAL theo thứ tự LSN, nên giữ được mọi lần chuyển trạng thái và có sự kiện `op="d"` mang ảnh `before`. Tombstone (key giữ nguyên, `value=None`) là để Kafka log compaction xóa key đó. Vì vậy code phải kiểm `isinstance(e["value"], dict)` trước khi đọc `op`, nếu không sẽ lỗi `TypeError` ở tombstone. Slot được tạo **trước** khi insert seed để các insert đầu tiên cũng nằm sau `confirmed_flush_lsn=0`.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → 3/3 passed. Commit `4ad0ad7`.

- Ghi thành công: `cod_shipments` có 1 dòng, `outbox_events` có 1 dòng, `aggregateid = LX-OBX-01`.
- Khi `fail_after_order=True`: hàm ném RuntimeError, sau đó cả hai bảng đều 0 dòng (rollback).
- Routing: topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, 3 sự kiện cùng vào 1 partition theo đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED, headers có `event_id`/`event_type`.

**Dual write** là khi ứng dụng ghi DB rồi publish Kafka bằng hai thao tác riêng. Nếu chết ở giữa, đơn đã tồn tại nhưng sự kiện không bao giờ được gửi (hoặc ngược lại). Outbox giải quyết bằng cách ghi sự kiện vào bảng `outbox_events` **trong cùng transaction** với đơn hàng: cả hai cùng commit hoặc cùng rollback. Sau đó CDC đọc bảng outbox và đẩy lên Kafka. Trong code, lỗi được ném **bên trong** `with db.transaction():`, nên context manager chạy `ROLLBACK`. Các `insert_*` bên trong nhận ra đang có transaction (`_in_tx`) và không tự commit riêng.

Đặt key bằng `aggregateid` (= `shipment_id`) làm mọi sự kiện của cùng một vận đơn hash vào cùng một partition. Kafka chỉ đảm bảo thứ tự trong một partition, nên đây là điều kiện để consumer thấy CREATED trước COD_COLLECTED.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → 2/2 passed. Commit `f9a001e`. `crash_after_n = 4`.

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Kết quả: `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4`.

**Tách hai nguồn sai số:**
- *Sai số do kiểu sink append* (lượt 3 so với lượt 1): 12 − 5 = 7 dòng thừa, lệch 7.850.000 − 2.650.000 = 5.200.000 đồng. Sai số này có cả khi **không crash**, vì append lưu mọi lần update như dòng mới, không xóa được LX-2003 và ghi cả bản ghi trùng `lsn=109`.
- *Sai số tăng thêm do replay* (lượt 4 so với lượt 3): 16 − 12 = 4 dòng, thêm 10.900.000 − 7.850.000 = 3.050.000 đồng. Đây đúng là 4 thông điệp đã ghi vào sink trước crash (LSN 101–104: 500k + 850k + 1.200k + 500k = 3.050.000) và bị gửi lại khi replay.

Nếu chỉ so append-có-replay với golden (16 so với 5) thì sẽ quy nhầm toàn bộ 11 dòng cho replay. Lượt baseline cho thấy replay chỉ gây ra 4 dòng.

**Vì sao merge khớp golden:** consumer ghi sink **trước**, commit offset **sau**, và chỉ commit khi cả batch chạy xong (không đặt trong `finally`). Crash sau thông điệp thứ 4 nên chưa có offset nào được commit. Lần chạy lại bắt đầu từ offset 0 và xử lý lại cả 4 thông điệp: đây là ngữ nghĩa at-least-once (không mất, có thể trùng). Merge sink chịu được trùng vì:
- upsert theo `shipment_id` thì ghi lại cùng giá trị không thêm dòng;
- điều kiện `excluded.last_lsn >= cod_settlement.last_lsn` chặn sự kiện cũ ghi đè sự kiện mới;
- watermark xóa `_delete_lsn` chặn replay `create` của LX-2003 (lsn 103 ≤ 108) làm sống lại dòng đã xóa.

Test biên `test_multiple_crashes_still_match_golden_checksum` (crash sau 2 và sau 8) cũng cho cùng SHA-256 golden, và `test_tombstone_only_batch_does_not_crash_consumer` xác nhận tombstone được tính là đã xử lý và vẫn được commit offset.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → 1/1 passed. Commit `c64cca6`.

| Đo | Kết quả |
|---|---:|
| Lag khi connector tạm dừng (12 noise × 4096 B) | 50.918 byte (> 32.768 → bật cảnh báo) |
| Lag sau resume + heartbeat | 0 |
| WAL còn giữ sau drop slot + reclaim | 0 |

Replication slot đảm bảo Postgres **không xóa WAL** sau `confirmed_flush_lsn`, để connector quay lại đọc tiếp không bị mất. Khi connector dừng mà slot vẫn còn, mọi WAL mới bị giữ lại, kể cả WAL của bảng ngoài publication (`audit_noise`). Lag vì vậy tăng lên 50.918 byte (12 × (4096 + 128 overhead + JSON nhỏ)). Trên production, nếu không có `max_slot_wal_keep_size`, tình trạng này có thể làm đầy đĩa.

- **Heartbeat** dùng khi connector vẫn cần chạy nhưng bảng được theo dõi ít thay đổi. Heartbeat ghi vào bảng `debezium_heartbeat` trong publication, tạo một sự kiện mới để connector xác nhận LSN vượt qua phần WAL nhiễu. Lag về 0.
- **Drop slot + reclaim** dùng khi ngừng hẳn luồng CDC đó. Khi không còn slot nào giữ, WAL được giải phóng hết và về 0. Đánh đổi: nếu bật lại connector thì phải snapshot lại từ đầu.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → 2/2 passed. Commit `c035744`.

| Schema | compatible | version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1 baseline | True | 1 | — | Chưa có schema trước đó |
| v2 thêm `cod_fee_vnd` có default 0 | True | 2 | — | Trường mới có default |
| v3 thêm `customs_clearance_code` bắt buộc, không default | False | None | `customs_clearance_code` | Trường bắt buộc mới, không có default |
| v4 đổi `cod_amount_vnd` int → string | False | None | `cod_amount_vnd` | Đổi kiểu dữ liệu |

BACKWARD nghĩa là **consumer dùng schema mới phải đọc được dữ liệu ghi bằng schema cũ**. Bản ghi cũ không có `cod_fee_vnd`, nhưng reader điền default 0 nên vẫn đọc được. Bản ghi cũ không có `customs_clearance_code` mà trường này bắt buộc, không có default, nên reader không biết điền gì và phải từ chối. Đổi `int` thành `string` làm reader đọc sai kiểu. Version chỉ tăng khi schema được chấp nhận: v3 và v4 bị từ chối nên registry vẫn ở version 2.

Giới hạn: đây là bộ kiểm **giản lược**. Nó chỉ so với version mới nhất (không phải BACKWARD_TRANSITIVE) và không xét type promotion của Avro (int → long hợp lệ), union/nullable, xóa trường hay alias. Không nên coi đây là quy tắc đầy đủ của Confluent Schema Registry.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Chỉ đọc cấu hình, không chạy Docker, nên không có log stretch.

- **docker-compose.yml:** Postgres 18 với `wal_level=logical` (cần cho logical decoding/pgoutput) và `max_slot_wal_keep_size=2GB`, tức là giới hạn WAL mà slot được giữ. Đây là "phanh an toàn" cho đúng tình huống ở M4. Kafka `apache/kafka:4.3.0` chạy chế độ KRaft, không cần ZooKeeper.
- **debezium-postgres-connector.json:**
  - `topic.prefix: logix`, nên topic có dạng `logix.public.cod_shipments`, khớp với topic dùng ở M3.
  - `plugin.name: pgoutput`, `slot.name: logix_cod_slot`, `publication.name: logix_pub`: tương ứng slot và publication trong engine.
  - `tombstones.on.delete: true`: tạo tombstone như M1.
  - `heartbeat.action.query`: ghi vào `debezium_heartbeat`, giống `emit_heartbeat` ở M4.
  - `signal.data.collection`: bảng signal để kích hoạt incremental snapshot kiểu DBLog.
  - SMT `EventRouter` với `table.field.event.key = aggregateid` và `route.topic.replacement = logix.outbox.event.${routedByValue}`: đúng quy tắc của `route_outbox_event` ở M2.
- **dbt_fct_cod_settlement.sql:**
  - `on_schema_change='append_new_columns'` cho phép model tự thêm cột mới khi nguồn tiến hóa kiểu cộng thêm (như v2), không làm hỏng các lần chạy incremental.
  - `where op is not null` loại tombstone trước khi xếp hạng, nếu không dòng rỗng có thể được chọn là "bản mới nhất".
  - `row_number() over (partition by shipment_id order by lsn desc)` giữ bản mới nhất theo LSN. Kết hợp với `unique_key='shipment_id'` + merge, model idempotent khi chạy lại, cùng ý tưởng với merge sink ở M3.

## 4. Quyết định kỹ thuật

**Vị trí commit offset trong `consume_batch_with_sink`.**

- Đầu vào: danh sách thông điệp chưa commit (sắp theo LSN), sink, và `crash_after_n`.
- Đầu ra: số thông điệp đã xử lý; offset `max_offset + 1` của từng partition chỉ được commit khi vòng lặp chạy hết.
- Lựa chọn: ghi sink trước, commit offset sau, không đặt commit trong `finally`.

Có hai phương án:
- *Commit trước khi ghi sink* (hoặc commit trong `finally`): đây là at-most-once. Nếu crash, các thông điệp đã commit nhưng chưa ghi sẽ **mất vĩnh viễn**. Với dữ liệu tiền COD thì không chấp nhận được.
- *Commit sau khi ghi sink* (đã chọn): đây là at-least-once. Không mất dữ liệu, nhưng có thể **ghi trùng** khi replay. Đánh đổi là sink phải idempotent, và M3 cho thấy merge sink đáp ứng được còn append thì không.

Ngoài ra, việc tiêm crash được kiểm **sau** khi ghi sink và tăng `processed`, để mô phỏng đúng tình huống nguy hiểm nhất: dữ liệu đã nằm trong sink nhưng offset chưa được xác nhận.

**Production và engine mô phỏng:** trên Kafka thật, offset được commit theo partition, có thể commit định kỳ (`enable.auto.commit`) và có rebalance. Exactly-once cần thêm transaction của Kafka hoặc sink idempotent theo khóa + LSN. Engine ở đây đơn giản hóa thành một consumer, một batch và commit thủ công.

## 5. Khó khăn và cách xử lý

1. **Log pytest bị lẫn warning của project khác.** Lệnh `python` mặc định trỏ vào virtualenv của một project khác có cài `pytest-asyncio`, nên log in ra `PytestDeprecationWarning` kèm đường dẫn lạ. Cách sửa: tạo `.venv` riêng trong repo theo README, cài `lab/config/requirements.txt`, rồi chạy lại toàn bộ bằng `.venv/Scripts/python.exe`. Log hiện tại sạch: 10 passed và 18 passed. `.venv/` đã nằm trong `.gitignore`.
2. **Bẫy tombstone trong consumer.** Thông điệp thứ 9 của `logix_cod_events.jsonl` có `value = null`, nên truy cập `msg.value["op"]` sẽ lỗi. Đã xử lý bằng nhánh `if msg.value is None` (tính là đã xử lý, vẫn cập nhật offset, không gọi sink). Kiểm lại bằng `test_tombstone_only_batch_does_not_crash_consumer`.
3. **Đếm thông điệp cho điểm crash.** Ban đầu cần quyết định tombstone có tính vào `processed` không. Đề yêu cầu có tính, nên crash sau 4 tương ứng LSN 101–104 và cho đúng `replay_extra_rows = 4`, khớp `test_append_control_isolates_replayed_rows`.
4. **Tách commit theo milestone.** Toàn bộ code nằm trong một file nên phải tách diff theo từng hàm để có các commit M1→M5 riêng. Khi áp patch trên Windows bị lỗi vì xuống dòng CRLF; đã sửa bằng cách truyền patch ở dạng byte (LF).

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---|---|
| M1 — Delete Visibility | 15 | Đạt | 2/2 test M1, bảng mục 3 |
| M2 — Transactional Outbox | 20 | Đạt | 3/3 test M2 |
| M3 — Crash-and-Replay | 35 | Đạt cả hai tiêu chí bắt buộc | 2/2 test M3 + edge, bảng bốn lượt |
| M4 — Slot Hygiene | 15 | Đạt | 1/1 test M4 |
| M5 — Schema BACKWARD | 15 | Đạt | 2/2 test M5 |
| **Tổng** | **100** | Dự kiến 100/100 (còn chờ TA kiểm code và vấn đáp) | |

Chưa đạt / giới hạn: phần Docker/dbt chỉ đọc, không chạy stack thật; mọi kết luận chỉ đúng trong engine mô phỏng.

**Sử dụng AI (Claude Code, Anthropic):**
- **Phần AI làm:** viết code 7 TODO trong `lab/src/template.py`; tạo `.venv` và chạy test, lưu log; tách commit theo milestone; viết nội dung báo cáo này (mục 2–7), theo cho phép của giảng viên với điều kiện khai báo rõ.
- **Phần không dùng AI để làm giả:** log trong `lab/results` là output thật từ `test_lab.py`, không sửa tay. Mọi số liệu trong báo cáo lấy từ lần chạy thật. Không sửa engine, test, raw-data hay manifest FROZEN.
- **Kiểm chứng:** `check_frozen.py` báo FROZEN OK 17/17; smoke run không crash; autograder 10/10; edge + frozen 18/18; toàn bộ `lab/tests` 33/33. Tôi đã đọc lại code và đối chiếu số liệu M3 (3.050.000 đồng tăng thêm = tổng COD của LSN 101–104) để có thể tự giải thích khi vấn đáp.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: [docs/student_guide.md](../../docs/student_guide.md), [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/references/README.md](../../docs/references/README.md) và các file trong [docs/references/docker](../../docs/references/docker).
- PostgreSQL — Logical Decoding Concepts: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium — Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
- Công cụ AI: Claude Code (Anthropic), xem mục 6.
