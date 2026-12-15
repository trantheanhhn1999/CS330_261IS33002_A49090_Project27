# Giai đoạn 4 – Ingestion và F01–F03

## Phạm vi và cách chạy

Chạy tại thư mục project trên Ubuntu, đã kích hoạt `.venv`, HDFS NameNode và DataNode đang chạy. Không cần sinh lại S/M/L nếu đã có manifest. Không format HDFS.

```bash
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
set -o pipefail
mkdir -p results/logs results/test_results
python -m pytest -v tests/test_clean.py tests/test_analytics.py tests/test_alert.py | tee results/test_results/stage4_tests.txt
bash scripts/run_pipeline.sh --scale DEV 2>&1 | tee results/logs/stage4_DEV.log
```

Sau DEV thành công, chạy `--scale L` để chuẩn bị F04, F05. S và M đã sinh dữ liệu, sẽ sử dụng khi benchmark; có thể chạy Giai đoạn 4 cho từng mức bằng cách đổi tham số `--scale`. Pipeline tái sử dụng Raw nếu manifest không đổi và ghi đè các kết quả dẫn xuất, không append. Không chạy hai pipeline đồng thời trên cùng quy mô.

Từng module cũng chạy độc lập: `python -m src.ingest_data --scale DEV`, `python -m src.clean_data --scale DEV`, `python -m src.analytics --scale DEV`, `python -m src.alert --scale DEV`. Không bỏ qua bước phụ thuộc trước đó.

## Các module

| File | Input | Output | Logic, hàm chính |
|---|---|---|---|
| src/spark_session.py | config.json, manifest | Spark session, URI HDFS | UTC, local[4], shuffle theo config |
| src/schemas.py | CSV gốc | DataFrame kiểu rõ ràng | read.schema, trim, cast, kiểm tra parse |
| src/ingest_data.py | data/<scale> | HDFS Raw, manifest, ground truth riêng | SHA-256 local, hdfs dfs -put, staging và rename; Raw bất biến |
| src/clean_data.py | HDFS Raw | Clean, Quarantine, quality metrics, đối chiếu ground truth | when, join, window, row_number, groupBy, persist DISK_ONLY |
| src/analytics.py | Clean | weekly_student_metrics, weekly_section_metrics | crossJoin lịch, left join, countDistinct, sum, groupBy |
| src/alert.py | weekly_student_metrics | weekly_alert_status, student_alerts | lag theo student_id/section_id, NA riêng |
| src/pipeline.py | scale, config | Toàn bộ pipeline F01–F03 | chạy tuần tự trong một Spark Session |

F01 đọc năm bảng từ HDFS, không xử lý bằng Pandas. Thứ tự làm sạch: enrollment, assignment, submission, outcome, LMS. Cột kỹ thuật `_row_id` xác định bản gốc có số nhỏ nhất trong nhóm bản sao LMS hợp lệ. Trùng khóa nhưng khác payload hợp lệ được cách ly toàn nhóm vào invalid (duplicate_conflict); bản sao dư giống nhau vào duplicate. Nếu nhiều lỗi, lấy lý do ưu tiên đầu tiên. Timestamp lỗi ở trường bắt buộc có thể được phân loại missing_required_field sau cast. Dữ liệu Raw giữ nguyên; quarantine giữ chuỗi JSON gốc để đối chiếu. Late >= ngưỡng manifest, không phải lỗi nếu dữ liệu hợp lệ. Ground truth chỉ đọc sau khi Clean và Quarantine đã ghi xong. Mỗi bảng kiểm tra số dòng thực đọc khớp manifest và Raw = Clean + Invalid + Duplicate. Bảng đối chiếu kiểm tra từng `_row_id`, `event_id`, `issue_type`.

F02 tạo spine từ enrollment giao với từng khoảng tuần [start, end). Mọi sinh viên có enrollment giao với tuần được tính vào mẫu số tham gia. Ngày tính theo Asia/Ho_Chi_Minh, tuần theo lịch Generator. Bài đến hạn trong thời gian enrollment được tính kể cả không nộp. Nộp đúng hạn nếu submitted_time <= due_time; xét lần nộp hợp lệ sớm nhất nếu đầu vào có nhiều lần (Generator hiện chỉ sinh một lần; F01 cách ly xung đột khóa). Tỷ lệ lưu 0–1, không có bài đến hạn là null. `student_resource_total` là tổng số tài nguyên riêng biệt tính theo từng sinh viên, không phải số resource duy nhất của cả lớp. `as_of=True` hỗ trợ tính lại KPI tại cutoff ML, loại log ingest sau cutoff; không dùng trực tiếp bảng full kỳ cho F04.

F03 trạng thái NA khi chưa có bài đến hạn, LOW khi một tuần ít tương tác, ALERT khi tuần hiện tại và tuần trước thực sự liên tiếp cùng thỏa hai ngưỡng, NORMAL các trường hợp còn lại. Mỗi tuần từ tuần thứ hai trong chuỗi được ghi một cảnh báo. Các ngưỡng giữ nguyên đề bài.

## Minh chứng

- `results/quality/<scale>/data_quality_metrics.csv`: thống kê cả 5 bảng.
- `results/quality/<scale>/ground_truth_comparison.csv`: expected, detected, matched, false_positive, false_negative theo loại lỗi.
- HDFS `.../<scale>/clean/`, `quarantine/`, `serving/`: các bảng Parquet.
- `results/logs/stage4_<scale>.log`, `results/test_results/stage4_tests.txt`: kết quả thực thi.
- Spark UI `http://localhost:4040` khi job đang chạy và HDFS UI `http://localhost:9870`.

Kỳ vọng với LMS theo manifest đã sinh: DEV 10000 = 9700 + 200 + 100; S 1000000 = 970000 + 20000 + 10000; M 5000000 = 4850000 + 100000 + 50000; L 10000000 = 9700000 + 200000 + 100000. Late hợp lệ là 2% Raw. Không hardcode số cảnh báo hay KPI.

## Lỗi thường gặp

- Connection refused: kiểm tra `jps` và `hdfs dfsadmin -report`, khởi động lại daemon nếu cần; không format.
- ModuleNotFoundError: chạy từ thư mục gốc bằng `python -m src...`, kích hoạt venv.
- Thư mục `<scale>_ingesting` tồn tại: ingestion trước bị gián đoạn; kiểm tra staging trên HDFS và chỉ xóa staging nếu chắc chắn không có job đang chạy. Không xóa Raw đã hoàn tất.
- Nếu có lỗi bộ nhớ, giữ N, kiểm tra Spark UI và dung lượng WSL, chạy từng scale tuần tự. Không tự giảm quy mô chính thức.
- PASS F01–F03 trong log chỉ xác nhận các bước thực sự chạy xong và kiểm tra nội bộ; vẫn cần chạy test tự động. F04, F05, benchmark chưa có trong bản cập nhật này.

## Trạng thái kiểm chứng bản cập nhật

Mã đã kiểm tra cú pháp Python; chưa chạy được Spark tại môi trường tạo file vì thiếu PySpark và không cài được qua pip. Cần chạy 7 test Spark trên WSL và pipeline DEV trước khi dùng cho L. Không có số liệu thực nghiệm F01–F03 được tạo sẵn.
