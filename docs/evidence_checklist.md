# Checklist minh chứng Project 27

35 ảnh minh chứng trong `results/screenshots/` được bổ sung ở commit `d20f8f5`. Đăng ký, mã sinh viên và điểm trên Dashboard thuộc dữ liệu mô phỏng. [Lịch sử Git trước khi chốt hồ sơ](git_history.txt).

| Ảnh đã lưu | Nội dung | Yêu cầu |
| --- | --- | --- |
| [01_environment.png](../results/screenshots/01_environment.png) | Phiên bản môi trường thực nghiệm | B.2, B.3, C.04 |
| [02_resources.png](../results/screenshots/02_resources.png) | Thông số CPU và bộ nhớ | B.3, B.7, C.04 |
| [03_hdfs_status.png](../results/screenshots/03_hdfs_status.png) | Trạng thái HDFS trong terminal | B.1, B.3, C.04 |
| [04_hdfs_structure.png](../results/screenshots/04_hdfs_structure.png) | Cấu trúc thư mục HDFS | B.1, C.04 |
| [05_hdfs_webui.png](../results/screenshots/05_hdfs_webui.png) | Giao diện web HDFS | B.1, B.3 |
| [06_hdfs_storage.png](../results/screenshots/06_hdfs_storage.png) | Dung lượng lưu trữ trên HDFS | B.4, B.7 |
| [07_spark_applications.png](../results/screenshots/07_spark_applications.png) | Danh sách ứng dụng trên Spark History Server | B.7, C.05 |
| [08_spark_jobs.png](../results/screenshots/08_spark_jobs.png) | Tab Jobs trong Spark UI | B.7, C.05 |
| [09_spark_stages.png](../results/screenshots/09_spark_stages.png) | Tab Stages trong Spark UI | B.7, C.05 |
| [10_spark_sql.png](../results/screenshots/10_spark_sql.png) | Tab SQL trong Spark UI | B.7, C.05 |
| [11_spark_dag.png](../results/screenshots/11_spark_dag.png) | Đồ thị DAG trong Spark UI | B.7, C.05 |
| [12_spark_executors.png](../results/screenshots/12_spark_executors.png) | Tab Executors trong Spark UI | B.3, B.7, C.05 |
| [13_data_quality.png](../results/screenshots/13_data_quality.png) | Kết quả kiểm tra chất lượng dữ liệu | B.6, F01, C.05 |
| [14_ground_truth.png](../results/screenshots/14_ground_truth.png) | Đối chiếu kết quả F01 với ground truth | B.6, F01, C.05 |
| [15_ml_metrics.png](../results/screenshots/15_ml_metrics.png) | Chỉ số đánh giá mô hình | F04, C.05 |
| [16_train_test.png](../results/screenshots/16_train_test.png) | Thống kê chia tập train và test | F04, C.05 |
| [17_explain_csv.png](../results/screenshots/17_explain_csv.png) | Explain Plan cho nhánh CSV | B.7, C.05 |
| [18_explain_parquet.png](../results/screenshots/18_explain_parquet.png) | Explain Plan cho nhánh Parquet | B.7, C.05 |
| [19_benchmark_pass.png](../results/screenshots/19_benchmark_pass.png) | Kết quả chạy Benchmark | B.7, C.05 |
| [20_tests_pass.png](../results/screenshots/20_tests_pass.png) | Kết quả kiểm thử tự động | B.6, C.05 |
| [21_export_health.png](../results/screenshots/21_export_health.png) | Trạng thái Export và kiểm tra health | F05, C.04, C.05 |
| [22_dashboard_files.png](../results/screenshots/22_dashboard_files.png) | Danh sách tệp xuất cho Dashboard | F05, C.05 |
| [23_git.png](../results/screenshots/23_git.png) | Lịch sử commit Git | C.02, C.06 |
| [24_dashboard_overview.png](../results/screenshots/24_dashboard_overview.png) | Dashboard Tổng quan | F05, C.05 |
| [25_dashboard_activity.png](../results/screenshots/25_dashboard_activity.png) | Dashboard Hoạt động học tập trước khi lọc | F02, F05, C.05 |
| [26_dashboard_activity_filtered.png](../results/screenshots/26_dashboard_activity_filtered.png) | Dashboard Hoạt động học tập sau khi lọc | F02, F05, C.05 |
| [27_dashboard_alerts.png](../results/screenshots/27_dashboard_alerts.png) | Dashboard Cảnh báo trước khi lọc | F03, F05, C.05 |
| [28_dashboard_alerts_filtered.png](../results/screenshots/28_dashboard_alerts_filtered.png) | Dashboard Cảnh báo sau khi lọc | F03, F05, C.05 |
| [29_dashboard_ml.png](../results/screenshots/29_dashboard_ml.png) | Dashboard kết quả ML | F04, F05, C.05 |
| [30_dashboard_confusion_matrix.png](../results/screenshots/30_dashboard_confusion_matrix.png) | Ma trận nhầm lẫn trên Dashboard | F04, F05, C.05 |
| [31_dashboard_predictions.png](../results/screenshots/31_dashboard_predictions.png) | Bảng dự báo trên Dashboard | F04, F05, C.05 |
| [32_dashboard_benchmark_runtime.png](../results/screenshots/32_dashboard_benchmark_runtime.png) | Biểu đồ thời gian chạy Benchmark | B.7, F05, C.05 |
| [33_dashboard_benchmark_throughput.png](../results/screenshots/33_dashboard_benchmark_throughput.png) | Biểu đồ thông lượng Benchmark | B.7, F05, C.05 |
| [34_dashboard_benchmark_storage.png](../results/screenshots/34_dashboard_benchmark_storage.png) | Biểu đồ dung lượng Benchmark | B.7, F05, C.05 |
| [35_dashboard_benchmark_speedup.png](../results/screenshots/35_dashboard_benchmark_speedup.png) | Biểu đồ hệ số tăng tốc Benchmark | B.7, F05, C.05 |

Các kết quả gốc gồm [chất lượng dữ liệu L](../results/quality/L/data_quality_metrics.csv), [đối chứng ground truth](../results/quality/L/ground_truth_comparison.csv), [metrics F04](../results/ml/L/model_metrics.csv), [chia tập train/test](../results/ml/L/split_totals.csv), [Explain Plan CSV](../results/benchmark/ALL/20261215_092621_704060/L/explain_csv.txt), [Explain Plan Parquet](../results/benchmark/ALL/20261215_092621_704060/L/explain_parquet.txt), [18 lượt Benchmark](../results/benchmark.csv), [CSV tổng hợp](../results/benchmark_summary.csv), [Export/HTTP](../results/test_results/stage7_export_health.txt) và [27 bài kiểm thử](../results/test_results/stage7_all_tests.txt).

Mở Dashboard bằng `bash scripts/run_dashboard.sh` rồi truy cập http://localhost:8501. Để xem lại các trạng thái bộ lọc, chọn lớp và tuần trên trang Hoạt động học tập hoặc chọn thêm mã sinh viên trên trang Cảnh báo.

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
