# Checklist minh chứng Project 27

Lưu ảnh do người trình bày chụp vào `results/screenshots/`. Các đường dẫn ảnh dưới đây là tên đề xuất. Dùng bản đã xuất và kết quả đã lưu để trình bày. Đăng ký, mã sinh viên và điểm trên Dashboard thuộc dữ liệu mô phỏng.

| Ảnh cần chụp | Cách mở hoặc file cần xem | Tên ảnh trong results/screenshots | Yêu cầu |
| --- | --- | --- | --- |
| F05 Tổng quan | `bash scripts/run_dashboard.sh` → http://localhost:8501 → Tổng quan. Giữ sidebar hiện quy mô và thời điểm xuất. | `01_dashboard_overview.png` | F05, C.05 |
| F05 Hoạt động trước và sau lọc | Chọn trang Hoạt động học tập, chụp bộ lọc mặc định rồi chọn lớp và tuần, giữ cả KPI và bảng trong khung. | `02_activity_all.png`, `03_activity_filtered.png` | F02, F05, C.05 |
| F05 Cảnh báo | Chọn lớp/tuần rồi lấy một ID đang có trong bảng để lọc. | `04_alerts_filtered.png` | F03, F05 |
| F05 ML và Benchmark | Mở ML để chụp cutoff, metric, split và ma trận; mở Benchmark để chụp đồ thị runtime và bảng S/M/L. | `05_ml_metrics.png`, `06_ml_split_matrix.png`, `07_benchmark.png` | F04, F05, B.7 |
| HDFS | `hdfs dfsadmin -report -live`, `hdfs dfs -ls /lms_project27/L`, hoặc http://localhost:9870. | `08_hdfs.png` | B.1, B.3 |
| Spark History UI | Xem hướng dẫn mở lại bên dưới; chọn `Project27_Benchmark_ALL` và chụp Jobs, Stages, SQL. Có thể bổ sung trang F04 L. | `09_spark_jobs.png`, `10_spark_stages.png`, `11_spark_sql.png` | B.7, C.05 |
| Explain Plan | Mở cặp `explain_csv.txt` và `explain_parquet.txt` trong thư mục [Benchmark L](../results/benchmark/ALL/20261215_092621_704060/L). | `12_explain_csv.png`, `13_explain_parquet.png` | B.7, C.05 |
| Kết quả F01, F04 và Benchmark | Mở [lỗi đối chứng L](../results/quality/L/ground_truth_comparison.csv), [metrics F04](../results/ml/L/model_metrics.csv), [18 lượt](../results/benchmark.csv), [summary](../results/benchmark_summary.csv). | `14_ground_truth.png`, `15_ml_csv.png`, `16_benchmark_csv.png` | B.6–B.7, F01, F04, C.05 |
| Export và kiểm thử | Mở [Export/HTTP](../results/test_results/stage7_export_health.txt) và [27 test](../results/test_results/stage7_all_tests.txt). Chụp `ls -lh "results/dashboard_data/$(cat results/dashboard_data/current)"` khi đã có bộ xuất. | `17_export.png`, `18_export_files.png`, `19_tests.png` | B.6, F05, C.05 |
| Streamlit và lịch sử Git | Chụp kết quả `curl -fsS http://localhost:8501/_stcore/health` và `git log --oneline -n 8`. | `20_streamlit_health.png`, `21_git.png` | C.02, C.05–C.06 |

## Spark Event Log đã kiểm tra

Cả ba log đọc được đến `SparkListenerApplicationEnd` và đã xuất hiện ở API History Server với trạng thái hoàn tất. Các số dưới đây là số bản ghi kết thúc job, stage và SQL trong event log.

| File trong results/spark-events | Ứng dụng | Byte | Job | Stage | SQL |
| --- | --- | ---: | ---: | ---: | ---: |
| local-1797301520429 | Project27_F04_L | 6.572.546 | 141 | 149 | 28 |
| local-1797326724118 | Project27_Benchmark_DEV | 4.123.247 | 60 | 60 | 10 |
| local-1797326784395 | Project27_Benchmark_ALL | 15.038.477 | 176 | 176 | 28 |

Các file Event Log nằm ngoài Git, cần giữ trên máy thực nghiệm. Nếu xem bằng checkout khác, chuyển bản sao log thực tế sang `results/spark-events/` của máy đó.

## Mở Spark History Server từ log đã có

Từ thư mục gốc trên WSL2:

```bash
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$PWD/results/spark-events -Dspark.history.ui.port=18080"
.venv/bin/spark-class org.apache.spark.deploy.history.HistoryServer
```

Mở http://localhost:18080. Chọn ứng dụng `Project27_Benchmark_ALL` và mở các tab **Jobs**, **Stages**, **SQL / DataFrame**. Chọn một execution để xem kế hoạch và các stage liên quan. Có thể xác nhận server đọc được ứng dụng bằng `curl -fsS http://localhost:18080/api/v1/applications` trong terminal khác. Nhấn Ctrl+C ở terminal server khi xong. History Server đọc lại Event Log và không cần khởi động Benchmark. [Hướng dẫn Spark 3.5.8](https://spark.apache.org/docs/3.5.8/monitoring.html#viewing-after-the-fact).
