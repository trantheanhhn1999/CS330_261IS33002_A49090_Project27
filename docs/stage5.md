# Giai đoạn 5 – Machine Learning (F04)

## Cách chạy
Trong thư mục project, kích hoạt `.venv`, bảo đảm NameNode/DataNode đang chạy và Giai đoạn 4 đã hoàn thành cho quy mô cần chạy.

```bash
mkdir -p results/logs results/test_results
set -o pipefail
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
python -m pytest -v tests/test_model.py 2>&1 | tee results/test_results/stage5_tests.txt
bash scripts/run_ml.sh --scale L 2>&1 | tee results/logs/stage5_L.log
```

Có thể thay L bằng DEV nếu đã chạy Giai đoạn 4 cho DEV. Không phải sinh lại dữ liệu hoặc chạy lại F01–F03. Script bật Spark Event Log ở `results/spark-events`.

## Module
- `src/feature_engineering.py`: đọc các bảng Clean (truyền từ train_model), lọc snapshot trước tuần 7, tái sử dụng `weekly_metrics` và `alert_status`, tạo một dòng X cho mỗi sinh viên–lớp còn đăng ký, nối nhãn riêng, chia theo hash student_id + seed (80/20 xấp xỉ, ổn định).
- `src/train_model.py`: ghi X, đọc lại, nối outcome, ghi dataset, kiểm tra split; fit Imputer (median chỉ từ train) + VectorAssembler + LogisticRegression; lưu/đọc model; dự báo và gọi đánh giá. Nếu cả train không có tỷ lệ đúng hạn, bỏ riêng feature tỷ lệ và giữ cờ no_assignment_due. LR tự standardize; threshold 0.5, regParam 0.01, maxIter 50 là lựa chọn thiết kế cố định không tối ưu theo test.
- `src/evaluate_model.py`: confusion matrix, precision/recall/F1 lớp 1, PR-AUC từ score liên tục, ROC-AUC, accuracy. Baseline dùng score nhị phân 0/1 nên PR-AUC chỉ mang tính đối chứng hạn chế. Nếu mẫu số precision hoặc recall bằng 0 thì trả 0; nếu test không có đủ hai lớp thì dừng thay vì báo AUC sai.
- `tests/test_model.py`: dữ liệu tính tay, cutoff, khóa chia tập, nhãn, metrics, fit và transform MLlib.

## Feature
`total_active_days`, `total_events`, `total_duration` (giây), `resource_count` (distinct cả 6 tuần), `assignment_due`, `on_time_rate` (tổng đúng hạn / tổng đến hạn), `inactive_weeks`, `weekly_activity_trend` (avg active_days tuần 4–6 trừ avg tuần 1–3 trên các tuần đăng ký; 0 nếu thiếu một nửa), `enrolled_weeks`, `no_assignment_due`. Không sử dụng ID, final_score, điểm bài tập, ground truth hay biến ẩn làm X.

Cutoff độc quyền là 00:00 giờ Việt Nam ngày bắt đầu tuần 7, với lịch mặc định là 19/10/2026 (18/10 17:00 UTC). Dùng event_time và ingest_time < cutoff. Assignment có due_time < cutoff, submission có submitted_time < cutoff. Giả định lịch bài tập và enrollment được biết tại thời điểm ghi nhận tương ứng; schema không có lịch sử cập nhật/ingest của các bảng này. Rút học phần sau cutoff không loại khỏi danh sách dự báo; outcome thiếu nhãn không dùng fit/đánh giá. Snapshot sử dụng Clean từ dữ liệu mô phỏng: bản trùng LMS là bản sao giống nhau, không có chỉnh sửa hồi tố/xung đột ngoài kịch bản đã sinh. Không coi đây là triển khai dự báo thực tế tại tuần 6: mô hình được huấn luyện hồi cứu bằng nhãn cuối kỳ của train và đánh giá trên student_id độc lập của cùng kỳ mô phỏng.

Baseline: có ít nhất một ALERT F03 trên snapshot sáu tuần thì dự báo 1; nếu không thì 0. Tuần NA không nối chuỗi. Baseline không dùng dữ liệu tuần 7–12. Dự báo tất cả cohort để demo, nhưng metrics chỉ lấy các dòng test có nhãn. Score LR là giá trị đầu ra lớp 1 chưa được hiệu chỉnh xác suất rủi ro thực tế.

## Đầu ra
HDFS `/lms_project27/<scale>/serving/`: `student_features` (không nhãn), `model_dataset` (có label, split), `model_predictions` (ID, cutoff, split, label nullable, prediction, risk_score, baseline_prediction, baseline_score), `model_metrics`, `model_split_stats` (nhóm split/label), `model_split_totals` (SV duy nhất mỗi split). Model ở `models/logistic_regression`, metadata ở `models/model_config`. Local: `results/ml/<scale>/model_metrics.csv`, `split_stats.csv`, `split_totals.csv`, `model_config.json`. Ghi overwrite, không append.

## Kiểm tra
- Không có student_id ở cả hai tập (`overlap = 0`); số bản ghi test có nhãn bằng test_rows.
- TP + FP + TN + FN = test_rows; các tỷ lệ nằm trong [0,1].
- Không có `final_score` trong feature, không dùng nhãn thiếu.
- Đọc lại model thành công trước khi dự báo.
- Không tạo số liệu giả. Hạn chế: bản cập nhật được kiểm tra cú pháp, chưa được chạy PySpark trong môi trường tạo ZIP; cần chạy test và F04 trên WSL.
