# Kiến trúc Project 27

Pipeline batch xử lý dữ liệu LMS mô phỏng và hỗ trợ cố vấn theo dõi học tập. Generator tạo ba nguồn logic:

1. Nhật ký hành vi LMS (`lms`) với thời điểm xảy ra, thời điểm thu nhận, loại hoạt động, tài nguyên và thời lượng.
2. Hồ sơ vận hành học phần (`enrollment`, `assignment`, `submission`) với đăng ký, hạn bài, lượt nộp và điểm bài.
3. Kết quả học tập (`outcome`) với điểm tổng kết dùng để tạo nhãn sau khi đã dựng feature. Ground truth lỗi và nhãn đối chứng được Generator lưu riêng.

```mermaid
flowchart LR
    L[LMS log] --> I[Batch Ingestion]
    E[Đăng ký, bài tập, bài nộp] --> I
    O[Điểm cuối kỳ] --> I
    G[Manifest và ground truth] --> I
    I --> R[HDFS Raw CSV]
    I --> T[Ground truth riêng trên HDFS]
    R --> F01[PySpark F01]
    F01 --> C[HDFS Clean Parquet]
    F01 --> Q[HDFS Quarantine]
    C --> V[Đối chứng F01]
    Q --> V
    T --> V
    V --> S[HDFS Serving]
    C --> F02[F02 KPI theo tuần]
    F02 --> S
    S --> F03[F03 cảnh báo]
    F03 --> S
    C --> F04[F04 snapshot, MLlib và đánh giá]
    F04 --> M[HDFS Models]
    F04 --> S
    R --> B[Benchmark CSV và Parquet Snappy]
    B --> HB[HDFS Benchmark]
    B --> CB[CSV Benchmark]
    S --> EXP[PySpark Export L]
    CB --> EXP
    EXP --> P[Parquet, CSV và manifest cục bộ]
    P --> F05[Streamlit F05]
```

## Ingestion, chất lượng và KPI

`src/ingest_data.py` kiểm tra tên file, dung lượng, SHA-256 và số dòng LMS ghi trong manifest theo quy mô. Lần đầu tải vào đường dẫn tạm `<scale>_ingesting`, rồi đổi tên sang gốc chính thức. Khi đã có manifest khớp và đủ thư mục Raw, ingestion dùng lại dữ liệu.

F01 đọc CSV từ HDFS với schema chuỗi tường minh rồi chuẩn hóa kiểu. Dữ liệu sai miền, sai khóa hoặc nằm ngoài khoảng đăng ký được cách ly theo lý do. Bản sao giống nhau lưu riêng trong Quarantine Duplicate; xung đột payload rơi vào Invalid. Late hợp lệ nằm trong Clean. Đối soát từng bảng theo `Raw = Clean + Invalid + Duplicate`, rồi so lỗi LMS đã phát hiện với ground truth. F02 đọc lại Clean để tạo các dòng sinh viên–lớp–tuần từ khoảng đăng ký, tính ngày hoạt động theo giờ Việt Nam, tài nguyên, thời lượng và nộp đúng hạn. F03 dùng hàm cửa sổ theo sinh viên–lớp; có cảnh báo từ tuần thứ hai trong chuỗi tuần liên tiếp đủ điều kiện, NA khi không có bài đến hạn.

## F04 và mốc thời gian

F04 dùng snapshot ngay trước tuần 7, mốc loại trừ `2026-10-18T17:00:00Z` (00:00 ngày 19/10 giờ Việt Nam). Cohort gồm đăng ký còn hiệu lực ở cuối tuần 6. Sự kiện có cả `event_time` và `ingest_time` trước cutoff, cùng bài đến hạn và lượt nộp thuộc snapshot. PySpark xây feature từ Clean rồi mới nối Outcome để gán nhãn `final_score < 4`. Điểm bài nộp và điểm cuối kỳ không nằm trong feature.

Chia Train/Test xấp xỉ 80/20 bằng hash `student_id` với seed, kiểm tra overlap bằng phép giao ID. Logistic Regression Spark MLlib dùng imputer fit trên Train có nhãn khi cần. Baseline cho điểm 1 nếu có ít nhất một cảnh báo F03 trong snapshot. Mô hình và metadata lưu ở HDFS Models; bảng feature, dataset, dự báo và metrics lưu ở Serving. Đánh giá trên Test có nhãn, dự báo trình bày trên cohort đầy đủ. Kết quả là đánh giá hồi cứu trên dữ liệu mô phỏng.

## Benchmark và Dashboard

Benchmark lấy Raw LMS và nối bản enrollment chuẩn hóa dùng chung. Nhánh CSV đọc trực tiếp Raw. Nhánh Parquet ghi lại dữ liệu LMS dạng chuỗi bằng Snappy, giữ cả lỗi và trùng. Hai nhánh chạy cùng truy vấn F01 LMS và tổng hợp lớp–tuần, đối chiếu toàn bộ kết quả; đo ba lượt mỗi định dạng tại S/M/L và tách startup, ingest, chuẩn bị dữ liệu khỏi runtime. Spark Event Log đã lưu có thể mở lại trên History Server.

Export chỉ đọc Serving L, metadata và CSV thực nghiệm. Spark tính tổng hợp từ dữ liệu đầy đủ, đối chiếu dữ liệu nguồn và công bố bộ Parquet/CSV cục bộ qua con trỏ `current`. Streamlit dùng cache và phân trang các bảng chi tiết. Các bộ lọc hoạt động trên dữ liệu đã xuất, còn job Spark thực hiện riêng.

## Đường dẫn

Gốc HDFS là `hdfs://localhost:9000/lms_project27/<scale>` với `DEV`, `S`, `M`, `L`; từng tầng chỉ có sau khi bước tương ứng đã chạy.

| Đường dẫn dưới gốc | Định dạng và nội dung |
| --- | --- |
| `manifest.json`, `ground_truth/` | Metadata tạo bộ dữ liệu và CSV đối chứng |
| `raw/{lms,enrollment,assignment,submission,outcome}/` | CSV gốc |
| `clean/<table>/` | Parquet hợp lệ |
| `quarantine/{invalid,duplicate}/<table>/` | Parquet với chuỗi bản ghi gốc, trạng thái và lý do |
| `serving/{data_quality_metrics,ground_truth_comparison}/` | Đối soát F01 |
| `serving/{weekly_student_metrics,weekly_section_metrics,weekly_alert_status,student_alerts}/` | KPI F02 và kết quả F03 |
| `serving/{student_features,model_dataset,model_predictions,model_split_stats,model_split_totals,model_metrics}/` | Bảng F04 |
| `models/{logistic_regression,model_config}/` | MLlib PipelineModel và metadata |
| `benchmark/raw_parquet/lms/`, `benchmark/reference/enrollment/` | Bản Parquet Snappy và bảng đối chiếu dùng trong Benchmark |

Đầu ra cục bộ `results/` giữ các CSV nhỏ và minh chứng. Xem [Data Dictionary](../data_dictionary/data_dictionary.md) và [Dashboard](../stage7.md). Spark Local Mode `local[4]` và HDFS một NameNode, một DataNode trên WSL2 tạo môi trường kiểm thử một máy. Khả năng mở rộng và chịu lỗi nhiều node chưa được đo.
