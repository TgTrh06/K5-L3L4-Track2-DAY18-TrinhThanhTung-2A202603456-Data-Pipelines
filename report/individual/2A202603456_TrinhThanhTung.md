# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Trịnh Thanh Tùng
- **MSSV:** 2A202603456
- **Email:** 26ai.tungtt2@vinuni.edu.vn
- **Lớp:** K5 - L3/L4 - Track2
- **Repo bài nộp:** https://github.com/TgTrh06/K5-L3L4-Track2-DAY18-TrinhThanhTung-2A202603456-Data-Pipelines
- **Commit được nộp:** *(cập nhật mã commit sau khi commit và push)*
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python 3.12.6, Windows, `pytest` 8.4.2

---

## 2. Tóm tắt cách làm

Bài Lab 18 mô phỏng một **đường ống dữ liệu thu hộ tiền mặt (COD)** cho hệ thống giao vận LogiX-VN. Thay vì chỉ "chụp ảnh" dữ liệu vào cuối ngày (dễ bỏ sót các đơn bị xóa hoặc các bước chuyển trạng thái ở giữa), hệ thống ghi lại **mọi thay đổi từng bước** theo luồng:

1. **Nguồn dữ liệu (CDC — Change Data Capture):** Ghi lại toàn bộ lịch sử tạo, sửa, xóa vào nhật ký hệ thống (WAL — giống như cuốn sổ ghi chép mọi thao tác không thể tẩy xóa).
2. **Bảng trung gian an toàn (Outbox):** Khi có đơn hàng mới, hệ thống ghi đơn hàng và ghi "thông báo sự kiện" trong **cùng một giao dịch** (hoặc cả hai cùng thành công, hoặc cả hai cùng hủy nếu gặp lỗi), sau đó chuyển thông báo vào hàng đợi (Kafka) theo mã đơn để giữ đúng thứ tự.
3. **Đích lưu trữ (Sink) và kiểm chứng sự cố (Crash & Replay):** Thử nghiệm tắt đột ngột chương trình đọc dữ liệu giữa chừng rồi chạy lại, so sánh hai cách lưu:
   - **Merge (Gộp/Cập nhật theo mã đơn):** Dù chạy lại dữ liệu cũ nhiều lần, kết quả cuối cùng vẫn chính xác tuyệt đối.
   - **Append (Chỉ nối thêm dòng mới):** Khi chạy lại, các dòng cũ bị ghi trùng lặp làm sai lệch số đơn và tổng tiền.
4. **Dọn dẹp nhật ký (Slot Hygiene) & Kiểm soát cấu trúc dữ liệu (Schema Evolution):** Đảm bảo nhật ký không phình to gây đầy bộ nhớ khi bộ đọc tạm dừng, và chặn các thay đổi cấu trúc bảng làm hỏng hệ thống cũ.

**Tiến độ hoàn thành:** Đã hoàn thành toàn bộ **CP0 và CP1–CP5** trong [`../../lab/src/template.py`](../../lab/src/template.py), vượt qua **10/10** test chính và **18/18** test biên & file khóa.

**Giới hạn mô phỏng:** Bài lab chạy hoàn toàn trên máy cá nhân bằng SQLite trong bộ nhớ (`:memory:`) để mô phỏng Postgres WAL, Replication Slot, Kafka và Schema Registry; không thay thế hoàn toàn việc vận hành cụm Postgres/Debezium/Kafka phân tán thực tế trên production.

---

## 3. Kết quả và bằng chứng

- **Code bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Log kiểm thử chính (autograder):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed in 0.04s`)
- **Log kiểm thử biên & file khóa:** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`18 passed in 2.85s`)
- **Kiểm tra file khóa (`FROZEN`):** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- **Ý nghĩa dễ hiểu:** Hãy tưởng tượng cuối ngày bạn mới nhìn vào danh sách đơn hàng hiện có (**Batch**). Nếu một đơn hàng đã bị xóa lúc trưa (`LX-DEL-001`), hoặc một đơn (`LX-HOP-001`) lúc sáng giao thất bại (`DELIVERY_FAILED`) nhưng chiều giao lại thành công (`COD_COLLECTED`), thì bản chụp cuối ngày sẽ **không hề biết** đơn kia từng tồn tại hay từng giao thất bại. Ngược lại, **CDC** đọc trực tiếp từ sổ nhật ký nên thấy đầy đủ mọi bước.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`
- **Kết quả quan sát được:**
  - Chế độ **Batch**: chỉ thấy `9` đơn còn lại (`batch_saw_delete = False`, `batch_saw_intermediate_failed = False`).
  - Chế độ **CDC**: ghi nhận đủ `1` sự kiện xóa (`op='d'` cho `LX-DEL-001`), `1` tín hiệu xóa hẳn (`tombstone` với `value=None`), và đầy đủ chuỗi 4 trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.
- **Bằng chứng log:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)

### M2 — Transactional Outbox

- **Ý nghĩa dễ hiểu:** Nếu bạn lưu đơn hàng xong rồi mới gửi thông báo sang hệ thống khác, lỡ giữa chừng bị mất điện thì đơn hàng đã lưu nhưng thông báo lại mất (gọi là lỗi *dual write*). Giải pháp **Transactional Outbox** giống như việc bỏ cả "hóa đơn" và "phiếu gửi hàng" vào chung một phong bì: hoặc cả hai cùng được lưu, hoặc nếu có lỗi thì cả hai cùng bị hủy. Khi gửi đi, mỗi thông báo được gắn nhãn khóa là mã đơn (`aggregateid`) để đảm bảo mọi cập nhật của cùng một đơn hàng luôn đi vào đúng một hàng chờ (partition) theo đúng thứ tự trước-sau.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`
- **Kết quả quan sát được:**
  - Khi không có lỗi (`fail_after_order=False`): `write_order_and_outbox_atomic` trả về `True`, cả bảng `cod_shipments` và `outbox_events` đều có dữ liệu.
  - Khi giả lập lỗi giữa chừng (`fail_after_order=True`): hàm ném `RuntimeError` và **cả hai bảng đều rỗng** (rollback hoàn toàn).
  - Hàm `route_outbox_event` gửi đúng topic `logix.outbox.event.Shipment`, key `aggregateid` và headers (`event_id`, `event_type`).
- **Bằng chứng log:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)

### M3 — Crash-and-Replay Proof

- **Ý nghĩa dễ hiểu:** Khi bộ đọc dữ liệu xử lý được 4 tin nhắn rồi bất ngờ bị sập trước khi kịp "đánh dấu đã đọc xong" (commit offset), lúc khởi động lại nó sẽ đọc lại toàn bộ tin nhắn từ đầu (gọi là **replay**). Ta chạy **4 lượt đối chứng** trên tệp `logix_cod_events.jsonl` để tách riêng lỗi do cách lưu (Append) và lỗi do chạy lại (Replay):

| Lượt chạy | Cách lưu | Có sự cố & chạy lại? | Số dòng | Tổng tiền COD (VNĐ) | Mã kiểm tra (SHA-256) | Nhận xét |
|---|---|---|---:|---:|---|---|
| 1. Golden Run | Merge | Không | `5` | `2.650.000` | `f5f29671...98fa56` | Chuẩn đối chiếu (6 tạo - 1 xóa = 5) |
| 2. Merge Replay | Merge | Có (sập sau 4 tin) | `5` | `2.650.000` | `f5f29671...98fa56` | **Khớp 100% Golden Run** |
| 3. Append Baseline | Append | Không | `12` | `7.850.000` | `36500a95...9b17a9` | Sai lệch tự nhiên do chỉ nối thêm (không gộp/không xóa) |
| 4. Append Replay | Append | Có (sập sau 4 tin) | `16` | `10.900.000` | `dee53df5...94b65b` | **Tăng thêm 4 dòng trùng** (`16 - 12 = 4`) do replay 4 tin trước khi sập |

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`
- **Bằng chứng log:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

### M4 — Replication Slot Hygiene

- **Ý nghĩa dễ hiểu:** Replication slot giống như "kẹp đánh dấu trang" giữ lại nhật ký WAL để bộ đọc không bị mất dữ liệu khi tạm nghỉ. Nhưng nếu bộ đọc dừng quá lâu trong khi hệ thống vẫn ghi dữ liệu khác (nhiễu), cuốn sổ nhật ký sẽ phình to mãi không dọn được.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`
- **Kết quả quan sát được:**
  - Khi tạm dừng connector và ghi thêm 12 sự kiện nhiễu: độ trễ tăng lên **`50.918` bytes** (vượt ngưỡng cảnh báo `32.768` bytes → `alert_triggered = True`).
  - **Cách phục hồi A (Heartbeat):** Bật lại connector và gửi tín hiệu nhịp tim (`emit_heartbeat`) → hệ thống cập nhật lại vị trí đã đọc, đưa `lag_after_heartbeat_bytes` về **`0`**.
  - **Cách phục hồi B (Drop slot & Reclaim):** Nếu không dùng luồng CDC đó nữa, xóa slot và thu hồi WAL → `retained_wal_after_drop_bytes` về **`0`**.
- **Bằng chứng log:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

- **Ý nghĩa dễ hiểu:** Khi hệ thống nâng cấp thêm/sửa cột dữ liệu, nguyên tắc **BACKWARD** đảm bảo phần mềm phiên bản mới vẫn đọc được dữ liệu cũ mà không bị lỗi.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`
- **Kết quả quan sát được:**
  - `v1_baseline`: **Chấp nhận** (`compatible=True`, `registered_version=1`).
  - `v2_additive_with_default` (thêm cột `cod_fee_vnd` có giá trị mặc định `0`): **Chấp nhận** (`compatible=True`, `registered_version=2`).
  - `v3_breaking_required_no_default` (thêm cột bắt buộc `customs_clearance_code` nhưng không có giá trị mặc định): **Từ chối** (`compatible=False`, `registered_version=None`, `breaking_fields=['customs_clearance_code']`).
  - `v4_breaking_type_change` (đổi kiểu dữ liệu `cod_amount_vnd` từ `int` sang `string`): **Từ chối** (`compatible=False`, `registered_version=None`, `breaking_fields=['cod_amount_vnd']`).
- **Bằng chứng log:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua phần chạy thử Docker/dbt; tập trung hoàn thành và kiểm chứng đầy đủ 5 milestone cốt lõi M1–M5.

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn:** Sử dụng cơ chế **Merge (Upsert) kết hợp kiểm tra số thứ tự nhật ký (LSN) tăng dần** và lưu dấu vết xóa (`_delete_lsn`) ở bảng đích (`CodSinkTable(mode="merge")`) thay vì **Append** (chỉ chèn thêm dòng mới).
- **Đầu vào / Đầu ra:**
  - *Đầu vào:* Chuỗi sự kiện CDC từ Kafka (có thể chứa bản ghi trùng lặp khi replay, bản ghi cũ đến trễ, hoặc sự kiện xóa `op='d'` kèm tombstone `value=None`).
  - *Đầu ra:* Bảng tổng hợp COD cuối cùng luôn có đúng `5` đơn hàng hiện hữu với tổng tiền `2.650.000` VNĐ, không bị nhân đôi tiền hay "hồi sinh" đơn đã xóa.
- **Đánh đổi (Trade-off):**
  - *Ưu điểm:* Đảm bảo tính nhất quán tuyệt đối (**idempotent** — chạy lại bao nhiêu lần kết quả vẫn y nguyên) ngay cả khi consumer sập giữa chừng trước lúc commit offset.
  - *Nhược điểm:* Tốn thêm chi phí kiểm tra khóa chính và so sánh LSN khi ghi, đồng thời không giữ lại toàn bộ lịch sử trung gian trong bảng đích như bảng Append (nếu cần lưu lịch sử để kiểm toán, phải tách riêng một bảng log sự kiện có khử trùng theo `(shipment_id, lsn)`).
- **Khác biệt giữa mô phỏng và Production:** Trong bài lab, `CodSinkTable` dùng SQLite `:memory:` với một consumer đơn luồng nên LSN tăng tuần tự rất gọn. Ở môi trường production (Postgres + Debezium + Kafka + ClickHouse/Snowflake/dbt), dữ liệu chạy song song nhiều partition và có thể mất thứ tự toàn cục, nên cần quản lý khóa theo từng phân vùng (`aggregateid`), cấu hình compaction/watermark và xử lý dead-letter queue khi có sự cố schema.

---

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi Tombstone (`value=None`) khi đọc CDC và khi consume Kafka:**
   - *Vấn đề:* Trong Debezium, ngay sau sự kiện xóa (`op='d'`) sẽ có một bản ghi tombstone có `value=None` để Kafka dọn dẹp key. Nếu code truy cập thẳng `msg.value["op"]` hoặc `ev["value"]["after"]` mà không kiểm tra `is not None`, chương trình sẽ báo lỗi `TypeError: 'NoneType' object is not subscriptable`.
   - *Cách xử lý:* Luôn kiểm tra `if msg.value is not None:` trước khi đọc payload trong `consume_batch_with_sink` và trong `run_delete_visibility_drill`, đồng thời vẫn tăng bộ đếm xử lý và commit offset cho tombstone để batch chỉ chứa tombstone không bị đọc lặp vô tận.
2. **Truyền `created_at_ms` trong `write_order_and_outbox_atomic`:**
   - *Vấn đề:* Một số bản ghi `order` (như trong smoke test của `template.py`) không có trường `updated_at_ms`. Nếu truyền `order.get("updated_at_ms")` (trả về `None`) vào `insert_outbox_event`, hàm `int(None)` sẽ gây lỗi `TypeError`.
   - *Cách xử lý:* Chỉ gán khóa `"created_at_ms"` vào từ điển `outbox_event` khi `"updated_at_ms"` có mặt trong `order`, để `insert_outbox_event` tự dùng thời gian mặc định khi thiếu.

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo [`../../docs/RUBRIC.md`](../../docs/RUBRIC.md)

| Checkpoint / Milestone | Điểm tối đa | Tự đánh giá | Trạng thái kiểm thử |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | Đạt 15/15 | Pass 2/2 test M1 (`pytest-core.txt`) |
| CP2 / M2 — Transactional Outbox | 20 | Đạt 20/20 | Pass 3/3 test M2 (`pytest-core.txt`) |
| CP3 / M3 — Crash-and-Replay Proof | 35 | Đạt 35/35 | Pass 2/2 test M3 + 5/5 test edge (`pytest-core.txt`, `pytest-edge.txt`) |
| CP4 / M4 — Replication Slot Hygiene | 15 | Đạt 15/15 | Pass 1/1 test M4 (`pytest-core.txt`) |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | Đạt 15/15 | Pass 2/2 test M5 (`pytest-core.txt`) |
| **Tổng điểm dự kiến** | **100** | **100/100** | **10/10 core, 18/18 edge & frozen, FROZEN OK 17/17** |

### Sử dụng AI và tự kiểm chứng

- **Công cụ AI sử dụng:** Trợ lý lập trình AI (Antigravity / Gemini).
- **Mục đích sử dụng:** Giải thích các khái niệm CDC, Outbox, Crash/Replay, Replication Slot, BACKWARD schema; hỗ trợ rà soát và hoàn thiện khung code cho 7 hàm TODO trong `lab/src/template.py` và cấu trúc trình bày báo cáo.
- **Cách tự kiểm chứng:** Trực tiếp cài đặt môi trường ảo `.venv`, chạy kiểm tra tính toàn vẹn `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), chạy smoke test `python lab/src/template.py`, và chạy toàn bộ bộ test `pytest` (`autograder`, `test_edge_cases.py`, `test_frozen.py`) để đối chiếu từng con số thực tế trước khi ghi vào báo cáo.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy định của Lab 18 trong thư mục `docs/` (`student_guide.md`, `exercises.md`, `CHECKPOINTS.md`, `RUBRIC.md`, `RULES.md`, `SUBMISSION.md`).
- Mã nguồn engine mô phỏng cung cấp sẵn tại [`../../lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py).
