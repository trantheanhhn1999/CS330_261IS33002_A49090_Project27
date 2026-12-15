# Giai đoạn 6 – Testing và Benchmark

## Phương pháp

- B.7: S = 1 triệu, M = 5 triệu, L = 10 triệu dòng LMS vật lý (gồm lỗi/trùng). Mỗi định dạng 3 lượt mặc định, tổng 18 lượt.
- CSV Raw trên HDFS là trước tối ưu; Parquet Snappy Raw là sau tối ưu. Parquet lưu nguyên các cột chuỗi đã đọc bằng schema CSV, kể cả null, dòng trùng và `_corrupt_record`; không lọc lỗi trước khi đổi định dạng. Chuẩn hóa kiểu và F01 giống nhau ở hai nhánh.
- Bảng enrollment kiểm chứng và ghi Parquet riêng một lần, dùng chung cho cả hai nhánh. Không sửa Clean/Serving/model đã chạy.
- Truy vấn: F01 LMS rồi nhóm Clean theo lớp và tuần, tính số sự kiện, số sinh viên hoạt động khác nhau, tài nguyên khác nhau và tổng thời lượng; nhóm riêng Invalid/Duplicate để kiểm tra cân bằng. Không phải đo toàn bộ pipeline F01–F05.
- Thời gian xử lý gồm tạo DataFrame đọc HDFS, chuẩn hóa, F01, join, khử trùng, aggregate, sort và action collect kết quả nhỏ. Không bao gồm ingest, chuẩn bị Parquet, chuẩn bị enrollment, Spark startup, ghi CSV kết quả hay Explain Plan.
- Spark startup gồm tạo session và một action nhỏ. Khởi tạo một lần cho cả ALL. Conversion time gồm ghi Parquet và kiểm tra schema/count. Các cột thời gian chuẩn bị lặp lại ở các dòng cùng scale, không cộng nhiều lần.
- Không cache/persist dữ liệu giữa các lượt; clearCache trước từng lượt. Đảo thứ tự CSV/Parquet. Không xóa cache hệ điều hành/HDFS, không tuyên bố cold-cache. Cùng master, memory, shuffle partitions và AQE. Số file/partition thực tế có thể khác nhau do định dạng và kích thước file; ghi rõ đây là so sánh định dạng và layout tự nhiên, không khẳng định cô lập riêng codec.
- Storage bytes là kích thước logic các file LMS Spark đọc, không bao gồm enrollment, checksum metadata hoặc các tầng khác. Số partition là input scan, shuffle partitions ghi riêng. MB thập phân.
- Mọi lượt phải khớp toàn bộ bảng KPI và số nhóm lỗi với lượt đầu cùng scale; kiểm tra cân bằng so với manifest. Ground truth không được dùng để làm sạch.
- records/s = N Raw / runtime. Median throughput = N Raw / median runtime. Speedup = median CSV / median định dạng. Speedup < 1 là chậm hơn, báo cáo trung thực. Chi phí chuyển đổi Parquet ghi riêng, không gộp vào runtime.
- Môi trường local[4], một DataNode trên WSL2; không đại diện cụm phân tán. Thông số RAM/CPU đọc từ Linux/WSL.

## Chạy

```bash
cd ~/CS330_Project27_LMS
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
mkdir -p results/test_results results/logs
set -o pipefail
PROJECT27_TEST_HDFS=1 python -m pytest -v tests 2>&1 | tee results/test_results/all_tests.txt
bash scripts/run_benchmark.sh --scale DEV 2>&1 | tee results/logs/benchmark_DEV.log
bash scripts/run_benchmark.sh --scale ALL 2>&1 | tee results/logs/benchmark_ALL.log
```

DEV là chạy thử (6 lượt), không tính vào 18 lượt chính thức. Có thể bỏ DEV nếu gấp nhưng nên chạy test trước. ALL tự ingest S/M/L; không cần chạy toàn bộ Stage4 cho S/M. Chỉ tạo/ghi đè các thư mục HDFS `/<scale>/benchmark/`, không đụng vào Raw/Clean/Serving/models. Raw đã có và manifest khớp được dùng lại. Không chạy đồng thời hai benchmark cùng scale. Test HDFS sử dụng thư mục UUID riêng và xóa chính thư mục đó khi xong.

## Kết quả

- `results/benchmark.csv`: toàn bộ lượt đo chính thức; `results/benchmark_summary.csv`: 6 dòng tổng hợp, chỉ ghi sau khi ALL thành công.
- `results/benchmark/ALL/<run_id>/`: lịch sử riêng mỗi lần, `benchmark_runs.csv` ghi sau từng lượt thành công, summary, 4 biểu đồ HTML offline, các thư mục S/M/L chứa `query_output.csv`, `explain_csv.txt`, `explain_parquet.txt`, summary từng scale. DEV nằm ở thư mục DEV riêng.
- Nếu job thất bại, kiểm tra log và `benchmark_runs.csv` của run_id tương ứng; không trộn lượt chưa hoàn chỉnh vào kết quả chính thức. Chạy lại ALL sẽ tạo run_id mới.
- `results/spark-events/`: Spark Event Log để xem lại Spark UI. Không xóa khi chưa thu minh chứng.
- `results/test_results/all_tests.txt`: log test. Dự kiến 19 test (16 cũ + 3 mới), chưa xác nhận đến khi chạy WSL. Dashboard so với Serving sẽ kiểm ở Giai đoạn 7.

## Xem Spark History Server (sau benchmark)

```bash
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$PWD/results/spark-events"
SPARK_DIR=$(python -c 'import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent)')
bash "$SPARK_DIR/sbin/start-history-server.sh"
```

Nếu bản pip không có script sbin, có thể chạy foreground bằng `spark-class org.apache.spark.deploy.history.HistoryServer` với `SPARK_HISTORY_OPTS` ở trên (hoặc `SPARK_SUBMIT_OPTS` chứa cùng `-D` nếu cần). Mở http://localhost:18080, chụp Jobs/Stages/SQL; tắt History Server sau khi dùng để tiết kiệm RAM. Không cần bật History Server trong lúc benchmark.
