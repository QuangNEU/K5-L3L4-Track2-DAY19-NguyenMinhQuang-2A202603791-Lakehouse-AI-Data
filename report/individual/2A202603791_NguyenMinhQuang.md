# Báo cáo cá nhân — Lab 19: Lakehouse và quản lý dữ liệu AI có phiên bản

## 1. Thông tin

- **Họ và tên:** Nguyễn Minh Quang
- **MSSV:** 2A202603791
- **Lớp:** K5 · L3/L4 · Track2 · Day19
- **Repo bài nộp:** `K5-L3L4-Track2-DAY19-NguyenMinhQuang-2A202603791-Lakehouse-AI-Data`
- **Commit được nộp:** `f3894f6`
- **Môi trường thực tế:** Windows · Python `3.15.2` · `pytest==8.4.2` · `numpy==2.5.5` (cài trong `.venv`)

---

## 2. Tóm tắt cách làm

Trong Lab 19, mình hoàn thiện 7 hàm TODO trong [`lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN (`logix_corpus_v1.json`, `logix_corpus_v2_update.json`, `logix_recalled_chunk.json`) và `lakehouse_engine.py`:

1. **Ghim Run Manifest & Time Travel (M1):** Tạo cấu trúc JSON `run_manifest.json` ghim `snapshot_id` cùng `model_id`, `dimension`, `prompt_version`, `index_version`. Sau khi cập nhật corpus lên v2 (`replace_rows_by_key`), đọc ngược manifest từ đĩa và truy vấn `table.read_rows(snapshot_id=...)` để khôi phục chính xác dữ liệu v1 mà không làm thay đổi `current_snapshot_id`.
2. **Phân tách Direct Path và Catalog (M2):** Dùng `DirectPathTableReader` đọc trực tiếp từ `metadata.json` (chỉ đọc, chặn ghi bằng `PermissionError`) và dùng `LocalIcebergCatalog` để ghi atomic qua cơ chế khóa writer + `os.replace` + kiểm tra phiên bản CAS.
3. **Xóa logic và xóa vật lý theo 3 pha (M3):** Tách chunk thu hồi `CHUNK-RECALL-01` thành commit riêng; quan sát sự khác biệt giữa `logical_delete`, `expire_snapshots(keep_last=1)` và `remove_orphan_files()`.
4. **Cập nhật embedding gia tăng theo khóa tổ hợp (M4):** Dùng khóa `(chunk_hash, model_id, dimension)` để chỉ gọi embedder cho chunk mới/đổi nội dung hoặc khi đổi chiều vector (`64d` → `128d`), đồng thời giữ lại toàn bộ hàng vector cũ.
5. **Partition Pruning (M5):** Phân nhóm dữ liệu theo `depot_id` với `partition_spec={"depot_buckets": 4, "region_truncate": 2}` để bỏ qua file không liên quan ở tầng Manifest.
6. **Nâng cấp v2 → v3 (Stretch S1):** Nâng `format-version` từ `2` lên `3`, bật `_row_id` và quan sát file sidecar JSON mô phỏng Puffin Deletion Vector khi xóa logic.

**Giới hạn mô phỏng:** Engine sử dụng JSON/JSONL trên filesystem cục bộ để mô phỏng khái niệm Iceberg v2/v3 (không tạo file Parquet/Puffin nhị phân chuẩn cho Spark/DuckDB mở trực tiếp). `DeterministicMrlEmbedder` là test double tạo vector xác định từ hash token bằng NumPy, không tải model Qwen3 thật và không mang ngữ nghĩa.

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [`lab/src/template.py`](../../lab/src/template.py)
- **Kiểm tra file khóa FROZEN:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log kiểm thử:**
  - Core: [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`8 passed, 2 deselected`)
  - Edge & FROZEN: [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`20 passed`)
  - Stretch S1: [`lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt) (`2 passed, 8 deselected`)
  - Run Manifest: [`lab/results/run_manifest.json`](../../lab/results/run_manifest.json)


### M1 — Time Travel và Run Manifest

- **Hành vi quan sát được:**
  - Nạp `logix_corpus_v1.json` (8 chunks) tạo `snap_v1` (`1001`), ghi `run_manifest.json` ghim `snapshot_id=1001`.
  - Cập nhật `logix_corpus_v2_update.json` tạo `snap_v2` (`1002`).
  - Đọc `run_manifest.json` từ đĩa và gọi `table.read_rows(snapshot_id=1001)` trả về text cũ chứa `1.5%`, trong khi `table.read_rows()` trả về `2.0%` và `table.current_snapshot_id` vẫn là `snap_v2` (`read_did_not_rollback=True`).
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k "m1" -v
  ```
- **Kết quả:** `2 passed` (trong `pytest-core.txt`), `run_manifest.json` đã lưu tại `lab/results/run_manifest.json`.

### M2 — Direct Path và Catalog

- **Hành vi quan sát được:**
  - `DirectPathTableReader(table.metadata_path)` đọc được `8` dòng và ném `PermissionError` khi gọi `write_rows(...)` (`direct_write_blocked=True`).
  - Ghi thêm `CHUNK-EXTRA-01` qua `catalog.load_table("logix.policy_chunks")` thành công: tổng số dòng tăng lên `9` và `snap_after > snap_before` (`catalog_snapshot_advanced=True`).
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k "m2" -v
  ```
- **Kết quả:** `1 passed` (trong `pytest-core.txt`).

### M3 — Delete-But-Still-There

- **Hành vi quan sát được:**
  - Sau `logical_delete(["CHUNK-RECALL-01"])`: `present_in_latest=False`, `present_in_prior_snapshot=True`, `physical_file_exists_after_delete=True`.
  - Sau `expire_snapshots(keep_last=1)`: đọc `snap_before_delete` ném `KeyError` (`prior_snapshot_readable_after_expire=False`), nhưng file vật lý vẫn còn (`physical_file_exists_after_expire_before_orphan=True`).
  - Sau `remove_orphan_files()`: file thu hồi bị xóa khỏi đĩa (`physical_file_exists_after_orphan_cleanup=False`).
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k "m3" -v
  ```
- **Kết quả:** `2 passed` (trong `pytest-core.txt`).

### M4 — Hash-Keyed Incremental Re-Embed

- **Hành vi quan sát được:**
  - Lượt 1 (v1, `64d`): nhúng `8` chunks → `initial_embed_calls = 8`.
  - Lượt 2 (v2, `64d`): 6 chunks giữ nguyên `chunk_hash` được tái sử dụng từ `existing_embeddings`, chỉ nhúng `2` chunks thay đổi (`CHUNK-COD-01A`, `CHUNK-COD-01B`) → `incremental_embed_calls = 2`.
  - Lượt 3 (v2, `128d`): khóa `(chunk_hash, model_id, 128)` chưa tồn tại nên gọi embedder `8` lần → `cutover_dim128_calls = 8`. Tổng số dòng vector là `18` (`8 + 2 + 8`), tồn tại song song cả `64d` và `128d`.
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k "m4" -v
  ```
- **Kết quả:** `2 passed` (trong `pytest-core.txt`).

### M5 — Partition Pruning

- **Hành vi quan sát được:**
  - Chia 8 chunks của `logix_corpus_v1.json` theo 4 `depot_id` (`HN-CG`, `HN-DD`, `SG-Q1`, `DN-HC`), ghi thành 4 data files riêng biệt.
  - Khi gọi `explain_pruning(region_prefix="HN", depot_id="HN-CG")`: plan có `total_files=4`, bỏ qua `files_pruned=3` file (chỉ quét `files_scanned=1` file) và trả về đúng `["CHUNK-COD-01A", "CHUNK-COD-01B"]`.
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k "m5" -v
  ```
- **Kết quả:** `1 passed` (trong `pytest-core.txt`).

### Stretch S1: v2 → v3 (Tùy chọn, +5)

- **Hành vi quan sát được:**
  - Tạo bảng ở `format_version=2`, nạp 8 chunks được `snap_v2`.
  - Gọi `upgrade_to_v3()` nâng lên `format-version=3` và bật `_row_id`.
  - Gọi `logical_delete(["CHUNK-SLA-04B"])` tạo `snap_v3` và sinh tệp sidecar `puffin/dv-*.json`.
  - Time travel đọc `snap_v2` được `8` dòng, đọc `snap_v3` được `7` dòng (tất cả đều có `_row_id`).
- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -m "stretch" -v
  ```
- **Kết quả:** `2 passed` (trong `pytest-stretch.txt`).

---

## 4. Quyết định kỹ thuật

- **Giữ nguyên toàn bộ hàng vector cũ trong `reembed_incremental` (`output = list(existing_embeddings)`):**
  - *Đầu vào / Đầu ra:* Nhận `chunks`, `existing_embeddings`, `model_id`, `dimension`; trả về danh sách gộp cả vector cũ lẫn vector mới không trùng khóa `(chunk_hash, model_id, dimension)`.
  - *Đánh đổi:* Tốn thêm dung lượng lưu trữ vector cũ trong giai đoạn chuyển tiếp (cutover), nhưng đổi lại đảm bảo **zero-downtime** (các truy vấn đang dùng index `64d` vẫn hoạt động bình thường trong khi xây dựng index `128d`, đồng thời dễ rollback nếu chất lượng `128d` không đạt).
- **Khác biệt giữa mô phỏng và Production:**
  - Trong production (Apache Iceberg trên S3/GCS + DuckDB/Spark), Catalog là dịch vụ REST/HMS/Nessie dùng giao thức mạng và file dữ liệu là Parquet/Avro kèm Puffin binary deletion vectors. Trong lab, engine mô phỏng toàn bộ vòng đời này bằng JSON/JSONL + khóa file cục bộ + `os.replace` để chạy offline không cần cloud.

---

## 5. Khó khăn và cách xử lý

- **Lỗi cài đặt `numpy==2.0.2` trên Python 3.15.2 (Windows):**
  - *Triệu chứng:* Chạy `pip install -r lab/config/requirements.txt` bị lỗi `metadata-generation-failed` do `numpy==2.0.2` chưa có binary wheel cho Python 3.15 và máy không có trình biên dịch C (`cl`/`gcc`) để build từ source.
  - *Cách xử lý:* Không sửa `lab/config/requirements.txt` (vì file này nằm trong danh sách khóa `FROZEN.sha256`), mà cài đặt trực tiếp `pytest==8.4.2` và `numpy==2.5.5` bằng cờ `--only-binary=:all:` vào `.venv`. Sau đó chạy `check_frozen.py` xác nhận `FROZEN OK: 17/17` và toàn bộ 30 test cases (Core + Edge + Stretch) đều chạy xanh.

---

## 6. Tự đánh giá và sử dụng AI

- **Đối chiếu `docs/RUBRIC.md`:**
  - CP1 / M1 (25/25): Đạt đủ tiêu chí (`1.5%` ở `snap_v1`, `2.0%` ở `latest`, không rollback, có `run_manifest.json`).
  - CP2 / M2 (10/10): Đạt đủ tiêu chí (direct path đọc 8 dòng & chặn ghi, catalog ghi dòng thứ 9).
  - CP3 / M3 (25/25): Đạt đủ tiêu chí (quan sát đủ 3 pha delete → expire → orphan cleanup).
  - CP4 / M4 (25/25): Đạt đủ tiêu chí (số lần gọi 8, 2, 8; tổng 18 hàng vector, có cả `64d` và `128d`).
  - CP5 / M5 (15/15): Đạt đủ tiêu chí (4 file, prune 3 file, trả đúng `CHUNK-COD-01A`, `CHUNK-COD-01B`).
  - Stretch S1 (+5/5): Đạt đủ 2/2 test stretch (v2→v3, 8/7 dòng, `_row_id`, sidecar `puffin/dv-*.json`).
  - **Tổng tự đánh giá:** **100/100 điểm Core + 5/5 điểm Bonus Stretch**.
- **Sử dụng AI & Tự kiểm chứng:**
  - *Công cụ AI sử dụng:* Antigravity (Gemini) hỗ trợ đọc tài liệu hướng dẫn, gợi ý triển khai các hàm TODO trong `lab/src/template.py`, giải thích cơ chế Lakehouse và soạn khung báo cáo.
  - *Cách tự kiểm chứng:* Tự chạy kiểm tra `python lab/tools/check_frozen.py`, chạy smoke test `template.py`, chạy toàn bộ bộ test `autograder`, `test_edge_cases.py`, `test_frozen.py`, đối chiếu trực tiếp output trong `lab/results/` và đọc hiểu từng bước để sẵn sàng giải thích khi vấn đáp.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn nội bộ trong repo: `README.md`, `docs/exercises.md`, `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`, `docs/references/duckdb/iceberg_duckdb_reference.sql`.
- Không sử dụng nguồn dữ liệu bên ngoài repo.
