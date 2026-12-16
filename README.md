# CS330 Project 27 — Phân tích học tập trên LMS

Sinh viên thực hiện duy nhất **Trần Thế Anh (MSSV A49090)**, lớp 261IS33002.

Pipeline batch theo dõi mức tham gia học tập theo lớp và tuần, hỗ trợ giảng viên và cố vấn nhận diện sinh viên ít tương tác hoặc có nguy cơ không hoàn thành học phần. Dữ liệu và mã sinh viên đều giả lập. Cảnh báo và dự báo phục vụ hỗ trợ học tập. Quyết định kỷ luật và xếp loại nằm ngoài phạm vi.

F01–F05 đã chạy với dữ liệu thực nghiệm mức L gồm 10 triệu dòng LMS vật lý, 30.000 sinh viên, 300 lớp, 120.000 đăng ký và 12 tuần học. Bộ Benchmark có 18 lượt đo S/M/L. Kết quả kiểm thử đã lưu có 27/27 PASS.

## Kiến trúc và môi trường

```mermaid
flowchart LR
    G[Generator CSV và manifest] --> R[HDFS Raw]
    R --> F01[PySpark F01]
    F01 --> C[HDFS Clean]
    F01 --> Q[HDFS Quarantine]
    C --> W[F02 và F03]
    C --> M[F04 Spark MLlib]
    W --> S[HDFS Serving]
    M --> S
    M --> H[HDFS Models]
    R --> B[Benchmark CSV và Parquet Snappy]
    B --> CSV[CSV kết quả]
    S --> E[PySpark Export L]
    CSV --> E
    E --> D[Streamlit và Plotly F05]
```

Ubuntu 24.04 trên WSL2, Java 11, Hadoop 3.3.6, Python 3.12.3, PySpark 3.5.8, Streamlit 1.41.1 và Plotly 5.24.1. Xem phiên bản thư viện đầy đủ trong [requirements.txt](requirements.txt). Benchmark ghi nhận Intel Core i7-12650H, 8 luồng CPU và 9,715 GiB RAM khả dụng trong WSL. Spark chạy `local[4]`, driver 4 GB, 64 shuffle partitions và AQE bật trong Benchmark. HDFS chạy một NameNode, một DataNode, replication 1. Kết quả phản ánh thực nghiệm một máy, chưa đo khả năng mở rộng nhiều máy hay chịu lỗi nhiều node.

## Cấu trúc thư mục

| Đường dẫn | Nội dung |
| --- | --- |
| `configs/config.json` | Seed, lịch, quy mô, HDFS, Spark, ML và Benchmark |
| `generator/` | CLI sinh CSV, ground truth và manifest |
| `data/DEV/` | Bộ mẫu đi kèm, có 10.000 dòng LMS và các bảng liên quan |
| `data/{S,M,L}/` | Dữ liệu lớn sinh tại máy chạy |
| `docs/manifests/` | Manifest đối chứng S/M/L của lần thực nghiệm |
| `src/` | Ingestion, F01–F04, Benchmark và Export Dashboard |
| `dashboard/` | Streamlit F05 và hợp đồng dữ liệu xuất |
| `scripts/`, `tests/` | Kiểm tra HDFS, script chạy batch và kiểm thử tự động |
| `results/` | Kết quả thực nghiệm, bản xuất Dashboard, log và minh chứng |
| `docs/` | Đề bài, thiết lập, kiến trúc, data dictionary và đối chiếu yêu cầu |

## Cài đặt và thiết lập HDFS

Làm theo [hướng dẫn môi trường](docs/setup_environment.md) để cài WSL2 Ubuntu 24.04, OpenJDK 11, Python 3.12, Git và Hadoop 3.3.6. Thiết lập `JAVA_HOME`, `HADOOP_HOME`, `core-site.xml` và `hdfs-site.xml`. Với kho HDFS mới, khởi tạo NameNode một lần theo hướng dẫn kiểm tra thư mục lưu trữ. Khi dùng kho hiện có, khởi động daemon theo cấu hình đang dùng.

Từ thư mục gốc của checkout, sau khi cài Java, Hadoop và Python:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
mkdir -p results/logs results/test_results
set -o pipefail

hdfs dfsadmin -report
python scripts/check_hdfs.py
```

Lệnh kiểm tra ghi/đọc lại ba dòng Parquet tại `/lms_project27/smoke/<uuid>` và giữ thư mục nhỏ để kiểm tra nếu cần. HDFS UI ở http://localhost:9870. Spark UI thường ở http://localhost:4040 khi job đang chạy.

## Tái tạo trên máy mới

Các lệnh bên dưới dành cho một kho thực nghiệm mới. Generator yêu cầu thư mục đầu ra mới hoặc rỗng. Bản mẫu `data/DEV/` đã có trong checkout. Lệnh kiểm tra DEV dùng thư mục tạm mới mỗi lần chạy. Các mức S/M/L được sinh vào `data/` để pipeline và Benchmark đọc. So manifest vừa sinh với các bản đối chứng [S](docs/manifests/S.json), [M](docs/manifests/M.json) và [L](docs/manifests/L.json).

```bash
(
  set -e
  shopt -s nullglob dotglob
  for output in data/{S,M,L}; do
    entries=("$output"/*)
    if [[ ( -e "$output" || -L "$output" ) && ! -d "$output" ]] || (( ${#entries[@]} > 0 )); then
      printf 'Đầu ra %s đã có sẵn. Hãy dùng bộ dữ liệu hiện có hoặc chuyển nó sang vị trí khác trước khi tái tạo.\n' "$output" >&2
      exit 1
    fi
  done

  dev_repro=$(mktemp -d)
  python generator/generate_data.py --seed 42 --n 10000 --profile DEV --output "$dev_repro"
  cmp data/DEV/manifest.json "$dev_repro/manifest.json"

  python generator/generate_data.py --seed 42 --n 1000000 --profile FULL --output data/S
  python generator/generate_data.py --seed 42 --n 5000000 --profile FULL --output data/M
  python generator/generate_data.py --seed 42 --n 10000000 --profile FULL --output data/L

  for scale in S M L; do
    cmp "docs/manifests/$scale.json" "data/$scale/manifest.json"
  done
)
```

Trên máy đã có kết quả, dùng phần **Demo nhanh**. Nếu cập nhật checkout và chỉ còn CSV của lần thực nghiệm, khôi phục manifest cục bộ còn thiếu từ bản đối chứng tương ứng trước khi chạy lại pipeline. Ví dụ với mức L, chạy `cp docs/manifests/L.json data/L/manifest.json` khi `data/L/manifest.json` còn thiếu. Ingestion sẽ kiểm tra danh sách, dung lượng và SHA-256 của các CSV.

CLI hỗ trợ `--start`, `--end`, `--batch-size` và `--config`. Cấu hình mặc định mô phỏng từ 07/09/2026 đến trước 30/11/2026 theo giờ Việt Nam. CSV timestamp lưu UTC. Mỗi manifest ghi quy mô, cấu hình, số byte và SHA-256 của từng file. Ground truth nằm riêng. Nếu làm theo ví dụ CLI trong tài liệu Generator, đổi `--output data/DEV` sang thư mục mới vì checkout đã có dữ liệu mẫu ở đường dẫn đó. [Tài liệu Generator](generator/README.md).

### F01–F03 và F04

```bash
bash scripts/run_pipeline.sh --scale DEV 2>&1 | tee results/logs/stage4_DEV.log
bash scripts/run_pipeline.sh --scale L 2>&1 | tee results/logs/stage4_L.log
bash scripts/run_ml.sh --scale L 2>&1 | tee results/logs/stage5_L.log
```

F01 ingest và kiểm tra khóa, timestamp, thời điểm đăng ký, điểm và thời lượng. F02 tính KPI theo tuần. F03 phát cảnh báo khi hai tuần liên tiếp cùng dưới hai ngày hoạt động và dưới 50% đúng hạn, với tuần không có bài đến hạn là NA. F04 dùng snapshot cuối tuần 6 để dự báo nguy cơ điểm cuối kỳ dưới 4, chia tập theo mã sinh viên và đánh giá Logistic Regression cùng Baseline F03 trên Test có nhãn. Xem [Giai đoạn 4](docs/stage4.md) và [Giai đoạn 5](docs/stage5.md).

### Benchmark S/M/L

```bash
bash scripts/run_benchmark.sh --scale ALL 2>&1 | tee results/logs/benchmark_ALL.log
```

Benchmark tự ingest các mức theo manifest. Hai nhánh CSV Raw và Parquet Snappy dùng chung truy vấn và dữ liệu. Mỗi nhánh chạy ba lượt trên mỗi mức. Lệnh dành cho lần tái tạo thực nghiệm. Kết quả hiện có và phương pháp được mô tả trong [Giai đoạn 6](docs/stage6.md).

### F05 và đủ 27 bài kiểm thử

```bash
python -m src.export_dashboard 2>&1 | tee results/logs/stage7_export_L.log
PROJECT27_TEST_HDFS=1 PROJECT27_TEST_DASHBOARD_L=1 \
  python -m pytest -v tests 2>&1 | tee results/test_results/stage7_all_tests.txt
bash scripts/run_dashboard.sh
```

Export cần Serving L, manifest L cục bộ và các CSV thực nghiệm. Sau đó mở http://localhost:8501 trong trình duyệt Windows. Dashboard hiển thị theo `Asia/Ho_Chi_Minh`. Hai cờ test bật kiểm tra HDFS và Dashboard L. Test HDFS tự ghi, đọc và dọn thư mục thử riêng theo UUID. Xem [Giai đoạn 7](docs/stage7.md) cho công thức KPI và hướng dẫn bộ lọc.

## Demo nhanh bằng dữ liệu đã có

1. Nếu máy có `results/dashboard_data/current` và thư mục phiên mà nó trỏ đến, chạy `bash scripts/run_dashboard.sh` rồi mở http://localhost:8501. Dừng bằng Ctrl+C.
2. Nếu bộ xuất còn thiếu nhưng HDFS Serving L và các file nguồn đã có, chạy `.venv/bin/python -m src.export_dashboard` một lần rồi mở Dashboard. Chạy lại Export khi cần cập nhật dữ liệu.
3. Mở [CSV Benchmark](results/benchmark_summary.csv), [metrics F04](results/ml/L/model_metrics.csv), [đối chứng F01](results/quality/L/ground_truth_comparison.csv) và [log kiểm thử](results/test_results/stage7_all_tests.txt) để trình bày số liệu đã lưu. Xem [checklist minh chứng](docs/evidence_checklist.md) để mở Spark UI từ Event Log.

HDFS dùng gốc `hdfs://localhost:9000/lms_project27/<scale>`. Từng nhánh Raw, Clean, Quarantine, Serving, Models và Benchmark được mô tả trong [kiến trúc](docs/architecture/architecture.md). Kết quả nhỏ nằm tại `results/quality/`, `results/ml/`, `results/benchmark*.csv` và `results/test_results/`. Log chạy ở `results/logs/`, Spark Event Log ở `results/spark-events/`. Các file log thô, bản xuất Dashboard, dữ liệu lớn và `.venv` được giữ ngoài Git.

## Hồ sơ nộp bài

Bảng phân công cá nhân nằm ở mục 1.5 của báo cáo. Mục 8.3 ghi nhận các commit thực hiện và việc sử dụng AI. [Báo cáo Word](docs/report/BaoCao_IS330_Project27.docx) · [Slide PowerPoint](docs/slides/IS330%20Project%2027%20%E2%80%93%20Ph%C3%A2n%20t%C3%ADch%20h%E1%BB%8Dc%20t%E1%BA%ADp%20tr%C3%AAn%20LMS%20%28Light%20Mode%29.pptx).

[Đối chiếu A/B/C và F01–F05](docs/requirements.md) · [Checklist 35 ảnh](docs/evidence_checklist.md) · [Lịch sử Git trước khi chốt hồ sơ](docs/git_history.txt) · [Data Dictionary](docs/data_dictionary/data_dictionary.md) · [Khai báo AI](docs/ai_usage.md) · [Nguồn tham khảo](docs/references.md).
