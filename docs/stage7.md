# Giai đoạn 7 – Dashboard Streamlit (F05)

## Chạy và cập nhật

Từ thư mục gốc dự án trên Ubuntu WSL2, sử dụng `.venv` hiện có. HDFS cần hoạt động khi xuất dữ liệu; Streamlit có thể chạy từ bộ đã xuất.

```bash
set -o pipefail
.venv/bin/python -m src.export_dashboard 2>&1 | tee results/logs/stage7_export_L.log
bash scripts/run_dashboard.sh
```

Mở http://localhost:8501 từ trình duyệt Windows. Nhấn Ctrl+C ở terminal để dừng. Chạy lại script để mở Dashboard từ dữ liệu đã có. Để cập nhật, chạy lại lệnh Export rồi tải lại trang hoặc đổi bộ lọc. Export sử dụng mức L; trang Benchmark lấy kết quả S/M/L có sẵn. Chạy Export sau khi các nguồn Serving và CSV thực nghiệm đã ghi xong.

## Kiến trúc

```mermaid
flowchart LR
    Raw[HDFS Raw] --> Spark[PySpark F01–F04]
    Spark --> Clean[HDFS Clean]
    Clean --> Serving[HDFS Serving L]
    Serving --> Export[PySpark Export L]
    CSV[CSV thực nghiệm F01, F04, Benchmark] --> Export
    Export --> Local[Parquet, CSV và manifest cục bộ]
    Local --> Dashboard[Streamlit và Plotly]
```

Export đọc HDFS từ `/lms_project27/L/serving`, đối chiếu manifest với local và kiểm tra trước khi công bố. Spark tính KPI toàn bộ phạm vi từ Serving và chỉ ghi bảng tổng hợp cùng các cột cần dùng của danh sách F03/F04. Streamlit đọc Parquet/CSV bằng Pandas, lọc danh sách và hiển thị tối đa 30 dòng/trang. Đổi bộ lọc dùng lại dữ liệu trong `st.cache_data`.

Export ghi vào thư mục tạm trong `results/dashboard_data`. Sau khi đối chiếu schema, số dòng và các KPI, Export công bố một thư mục đầy đủ rồi thay file `current` bằng thao tác đổi tên nguyên tử. Export lỗi giữ nguyên con trỏ đã công bố. Streamlit đọc một con trỏ mỗi lần chạy, kiểm tra danh sách file, dung lượng, cột và số dòng, rồi dùng mã phiên cùng dấu thời gian file làm khóa cache. Các thư mục xuất trước được giữ để lần đọc đang diễn ra có thể hoàn tất. Toàn bộ thư mục xuất được Git bỏ qua, trừ `.gitkeep`.

## Trang và công thức

| Trang | Nguồn và phạm vi | Chỉ số và cách đọc |
| --- | --- | --- |
| Tổng quan | `weekly_student_metrics`, `student_alerts`, `data_quality_metrics` (Serving và CSV đối chiếu), toàn kỳ, mọi lớp | `countDistinct(student_id)`, `countDistinct(section_id)` trên spine F02. Raw vật lý của LMS bằng Clean + Invalid + Duplicate theo F01; sự kiện đến muộn hợp lệ thuộc Clean. Đường xu hướng lấy tổng `total_events` Clean theo tuần. Thẻ cảnh báo phân biệt số dòng và số mã duy nhất. |
| Hoạt động học tập | `weekly_student_metrics`, đối chiếu `weekly_section_metrics`. Chọn một lớp hoặc tất cả, một tuần hoặc toàn kỳ | Sinh viên đăng ký là mã duy nhất trong spine F02; sinh viên hoạt động là mã duy nhất có `active_days > 0`. Spine gồm đăng ký giao với tuần. Tỷ lệ tham gia = số dòng sinh viên–lớp–tuần có hoạt động / số dòng sinh viên–lớp–tuần đăng ký. Ngày hoạt động trung bình = tổng `active_days` / số dòng đăng ký, kể cả dòng có 0 ngày. Ngày hoạt động đếm theo ngày địa phương. Sự kiện là tổng `total_events`, thời lượng là tổng `total_duration` (giây), giao diện đổi sang giờ bằng cách chia 3.600. Tỷ lệ đúng hạn = tổng `on_time_submissions` / tổng `assignment_due`, gồm cả bài chưa nộp ở mẫu số; NA khi mẫu số bằng 0. KPI và bảng theo cả hai bộ lọc, biểu đồ giữ đủ 12 tuần của phạm vi lớp đã chọn. |
| Cảnh báo sớm | `student_alerts`. Lọc lớp, tuần, mã sinh viên ẩn danh | Một lượt là một dòng sinh viên–lớp–tuần. Hai số còn lại đếm mã sinh viên duy nhất và cặp sinh viên–lớp duy nhất trong phạm vi, tính trực tiếp trên dữ liệu đầy đủ. Hai tuần liên tiếp cùng dưới 2 ngày hoạt động và dưới 50% bài đúng hạn tạo cảnh báo từ tuần thứ hai; tuần NA làm ngắt chuỗi. Biểu đồ và danh sách phản ánh các bộ lọc. |
| Machine Learning | `model_predictions`, `model_dataset`, CSV Giai đoạn 5 đã đối chiếu HDFS, `model_config` | Metrics gốc Spark MLlib trên **Test có nhãn**. Precision = TP/(TP+FP), Recall = TP/(TP+FN), F1 là trung bình điều hòa của Precision và Recall, Accuracy = (TP+TN)/N. PR-AUC và ROC-AUC dùng điểm gốc đã đánh giá bằng Spark. Ma trận dùng số dòng. Train/Test có tổng mã duy nhất và số cặp, cũng có bảng theo nhãn. Kiểm tra overlap bằng giao hai tập student_id. Danh sách đầy đủ các cặp còn đăng ký tại cutoff (gồm Train/Test, kể cả dòng chưa có nhãn), mặc định mở ở Test và có thể đổi phạm vi. |
| Benchmark | `results/benchmark_summary.csv`, ba lượt mỗi định dạng tại S/M/L | Median Runtime tính giây; throughput = số dòng Raw / median runtime (bản ghi/giây); dung lượng logic file LMS tính MB thập phân (bytes/1.000.000); speedup = median CSV / median của định dạng. Có số file, partition đầu vào, lượt đo, trạng thái tương đương, cấu hình máy và thời gian khởi tạo Spark ghi riêng. |

Lịch học dùng các khoảng tuần nửa mở từ `manifest.start_utc` theo F02. Cutoff F04 là đầu tuần 7, mốc loại trừ 00:00 ngày 19/10/2026 theo giờ Việt Nam. Dữ liệu nguồn giữ UTC; mốc kỳ học, cutoff và thời gian xuất hiển thị theo `Asia/Ho_Chi_Minh` (B.5).

ID là mã số mô phỏng dùng chung giữa các trang. Logistic Regression cho điểm lớp 1 chưa hiệu chỉnh; Baseline F03 cho điểm nhị phân 0/1 theo việc có ít nhất một ALERT trong snapshot sáu tuần. Kết quả hồi cứu chỉ hỗ trợ trình bày và cố vấn học tập. Quyết định kỷ luật, phân loại và dự báo vận hành thực tế nằm ngoài phạm vi.

## Đối chiếu đề bài

- **F05 bắt buộc.** Trang Hoạt động và Cảnh báo lọc theo lớp/tuần, trình bày tỷ lệ tham gia và mã giả lập cần hỗ trợ. Trang ML trình bày Precision, Recall, F1 và PR-AUC. Tổng quan F01, chỉ số ML bổ sung và trang Benchmark phục vụ đối soát và bảo vệ.
- **A và B.1–B.2.** Dashboard là lớp cuối của pipeline batch có LMS, đăng ký, bài tập, bài nộp và kết quả học tập mô phỏng. Export đọc lại HDFS đã ghi bằng PySpark. MLlib và Streamlit dùng phiên bản đã khóa trong `requirements.txt`. Lịch sử Git cần xác nhận từ bản checkout có metadata.
- **B.3–B.7.** Thực nghiệm dùng Spark Local Mode `local[4]`, driver 4 GB, 64 shuffle partition, HDFS một DataNode trên WSL2. Java 11, Python 3.12, PySpark 3.5.8 và Hadoop 3.3.6. Phạm vi thực nghiệm là một máy. Benchmark trình bày cả ba quy mô, số file/partition, dung lượng và đối chiếu 18 lượt đã lưu. B.5 dùng lịch và timestamp của Generator; B.6 dùng cân bằng F01 và đối chiếu từng lớp–tuần với F02.
- **C.01–C.06.** Tài liệu này bổ sung kiến trúc, KPI và hạn chế cho báo cáo. Có mã nguồn, script, hướng dẫn, CSV kết quả và log kiểm thử. Dùng manifest, tập mẫu và hướng dẫn tái tạo của các giai đoạn trước cho hồ sơ dữ liệu. Báo cáo PDF/DOCX, slide, đóng gói bài nộp, bảng phân công, lịch sử commit và khai báo AI/giấy phép thuộc hồ sơ nộp của nhóm.

## Kết quả mức L và file xuất

10.000.000 dòng LMS đầu vào = 9.700.000 hợp lệ + 200.000 invalid + 100.000 duplicate. F02 có 30.000 sinh viên, 300 lớp và tỷ lệ tham gia 88,95% (1.257.502 / 1.413.778 lượt). F03 có 90.840 lượt cảnh báo, 10.140 sinh viên duy nhất, 31.801 cặp sinh viên–lớp. Có 118.105 cặp dự báo, trong đó 23.029 cặp Test có nhãn được dùng để đánh giá và overlap student_id bằng 0.

Các file dưới đây nằm trong thư mục phiên mà `results/dashboard_data/current` trỏ tới.

| File | Dòng | Byte |
| --- | ---: | ---: |
| activity.parquet | 3.913 | 162.806 |
| alerts.parquet | 90.840 | 321.998 |
| alert_totals.parquet | 176.803 | 700.836 |
| predictions.parquet | 118.105 | 1.549.219 |
| data_quality_metrics.csv | 5 | 210 |
| model_metrics.csv | 2 | 477 |
| split_stats.csv | 6 | 147 |
| split_totals.csv | 2 | 82 |
| benchmark_summary.csv | 6 | 2.358 |
| model_config.json | metadata | 997 |
| manifest.json | metadata | 1.072 |

Bốn bảng Parquet giữ ID số nguyên, cột đếm số nguyên và tỷ lệ/điểm dạng số thực. Nhóm tổng hợp dùng null ở chiều lớp, tuần hoặc mã sinh viên tương ứng. Cột nhãn dự báo và tỷ lệ đúng hạn có thể null. `current` là file con trỏ 33 byte ở ngoài thư mục phiên.

## Kiểm thử và minh chứng

```bash
.venv/bin/python -m py_compile dashboard/app.py dashboard/data.py src/export_dashboard.py tests/test_dashboard.py
bash -n scripts/run_dashboard.sh
PROJECT27_TEST_HDFS=1 PROJECT27_TEST_DASHBOARD_L=1 .venv/bin/python -m pytest -v tests
curl -fsS http://127.0.0.1:8501/_stcore/health
```

Bộ test gồm 19 bài hiện có và 8 bài mới. Lần chạy trên bộ xuất cuối cùng có 27 PASS, 0 FAIL, 0 SKIP. AppTest dùng dữ liệu xuất L để kiểm tra cả 5 trang, bộ lọc, số biểu đồ, bảng và trạng thái thiếu dữ liệu. HTTP health của Streamlit trả `200 OK`, và `hdfs dfsadmin -report -live` xác nhận 1 DataNode. Kiểm tra kết xuất trực quan trên trình duyệt Windows cần thực hiện riêng. Hai test tích hợp Dashboard L cần file xuất và cờ `PROJECT27_TEST_DASHBOARD_L=1`; test HDFS dùng thư mục thử riêng và cờ `PROJECT27_TEST_HDFS=1`.

- Log Export: `results/logs/stage7_export_L.log`. Kết quả test và bản ghi Export/HTTP: `results/test_results/stage7_all_tests.txt` và `results/test_results/stage7_export_health.txt`.
- Chụp cả 5 trang ở độ rộng desktop. Với trang Hoạt động, chụp trước/sau khi chọn lớp và tuần; phạm vi biểu đồ 12 tuần được ghi ngay trên trang. Với Cảnh báo, chọn lớp, tuần và nhập một mã hiện có trong danh sách để minh họa số đếm.
- Chụp terminal đang chạy Export, kết quả test và Streamlit. Dùng `ls -lh "results/dashboard_data/$(cat results/dashboard_data/current)"` để chụp danh sách file xuất. Chụp lịch sử `git log --oneline` từ repo gốc có metadata Git.
- Môi trường của phiên triển khai chỉ thấy thư mục `.git` rỗng và chỉ đọc; `git status` và `git log` báo không nhận diện được repo. Chưa xác nhận được mã commit Giai đoạn 6 hoặc tạo commit Giai đoạn 7 trong phiên này.
