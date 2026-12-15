# Data Dictionary Project 27

Kiểu dưới đây là kiểu logic hoặc kiểu Spark sau chuẩn hóa. CSV Raw của Generator biểu diễn các giá trị dưới dạng văn bản. Spark dùng `int` 32 bit, `bigint` 64 bit (`long` trong schema), `double`, `boolean`, `string` và `timestamp`. Timestamp lưu UTC. Các cột ghi “Không” ở cột null mô tả dữ liệu hợp lệ về nghiệp vụ, độc lập với cờ nullable trong schema đọc Parquet. Raw có lỗi tiêm; Quarantine có thể chứa cột null sau parse.

Nguồn schema là [schemas.py](../../src/schemas.py), [Generator](../../generator/generate_data.py), [F01](../../src/clean_data.py), [F02](../../src/analytics.py), [F03](../../src/alert.py), [feature](../../src/feature_engineering.py), [train](../../src/train_model.py) và [evaluate](../../src/evaluate_model.py).

## LMS

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| event_id | bigint | Khóa logic LMS; có thể lặp trong Raw | Không |
| student_id | int | Mã giả lập; cùng section_id tham chiếu Enrollment | Không |
| section_id | int | Mã lớp học phần | Không |
| event_time | timestamp | Thời điểm sự kiện thuộc khoảng đăng ký | Không |
| ingest_time | timestamp | Thời điểm nhận, từ event_time trở đi | Không |
| event_type | string | Loại hoạt động LMS | Không |
| resource_id | bigint | Mã tài nguyên học tập | Không |
| duration_sec | int | Thời lượng sự kiện, giây, từ 0 trở lên | Không ở Clean; Raw có thể thiếu do tiêm lỗi |
| _row_id | bigint | ID dòng vật lý trong cùng bộ dữ liệu | Không |
| is_late | boolean | Chỉ ở Clean; độ trễ ingest có đạt ngưỡng late tối thiểu của manifest hay không | Không |

`_row_id` bổ sung so với schema tối thiểu. Bản sao giữ `event_id` nhưng có `_row_id` mới. F01 giữ dòng hợp lệ có `_row_id` nhỏ nhất với payload giống hệt; loại cột này khỏi so sánh payload. Đối chứng lỗi dùng `(_row_id, event_id, issue_type)`. Quarantine thêm `_raw_record` (string JSON), `reason` (string) và `status` (string, `invalid` hoặc `duplicate`).

## Enrollment

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Thành phần khóa (student_id, section_id) | Không |
| section_id | int | Thành phần khóa, mã lớp | Không |
| enroll_time | timestamp | Mốc bắt đầu đăng ký, có tính vào khoảng | Không |
| withdraw_time | timestamp | Mốc rút, loại trừ khỏi khoảng | Có, khi chưa rút |

## Assignment

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| section_id | int | Lớp đã xuất hiện trong Enrollment | Không |
| assignment_id | bigint | Khóa bài tập | Không |
| due_time | timestamp | Hạn nộp trong kỳ học | Không |

## Submission

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Thành phần khóa (student_id, assignment_id) | Không |
| assignment_id | bigint | Thành phần khóa và tham chiếu Assignment | Không |
| submitted_time | timestamp | Mốc nộp khi còn đăng ký; có thể sau hạn | Không |
| score | double | Điểm bài nộp trong [0,10] | Không |

Thiếu bài nộp được thể hiện bằng không có dòng tương ứng.

## Outcome

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Thành phần khóa (student_id, section_id) | Không |
| section_id | int | Thành phần khóa; cặp tham chiếu Enrollment | Không |
| final_score | double | Điểm cuối kỳ trong [0,10] | Không |

Generator không tạo dòng Outcome cho cặp đã rút học phần. Sau phép nối trái F04, cặp thiếu Outcome mang nhãn null.

## Ground truth

| Bảng và trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| lms_issues._row_id | bigint | Khóa dòng vật lý, tham chiếu LMS Raw | Không |
| lms_issues.event_id | bigint | Mã sự kiện để đối chứng | Không |
| lms_issues.issue_type | string | `duplicate`, `invalid_duration`, `invalid_enrollment` hoặc `late` | Không |
| labels.student_id | int | Thành phần khóa cặp sinh viên–lớp | Không |
| labels.section_id | int | Thành phần khóa cặp sinh viên–lớp | Không |
| labels.label | số nguyên CSV | Đối chứng 1 nếu điểm cuối kỳ dưới 4, còn lại 0 | Không |

Ground truth chỉ phục vụ đối chứng. F04 tạo nhãn bằng Outcome sau khi xây feature và không đọc `labels.csv`.

## Weekly Student Metrics

Khóa `(student_id, section_id, week)`. Dòng xuất hiện nếu khoảng đăng ký giao với tuần, kể cả không có tương tác.

| Trường | Kiểu | Ý nghĩa và đơn vị | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Mã sinh viên, thành phần khóa | Không |
| section_id | int | Mã lớp, thành phần khóa | Không |
| week | int | Tuần học từ 1 đến 12, thành phần khóa | Không |
| active_days | bigint | Ngày địa phương khác nhau có sự kiện | Không |
| resource_count | bigint | Số tài nguyên khác nhau của sinh viên trong lớp–tuần | Không |
| total_duration | bigint | Tổng thời lượng, giây | Không |
| total_events | bigint | Số sự kiện hợp lệ | Không |
| assignment_due | bigint | Số bài đến hạn khi còn đăng ký | Không |
| on_time_submissions | bigint | Số bài có lượt nộp hợp lệ sớm nhất vào hoặc trước hạn | Không |
| on_time_rate | double | on_time_submissions / assignment_due, tỷ lệ 0–1 | Có, khi không có bài đến hạn |

## Weekly Section Metrics

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| section_id | int | Thành phần khóa (section_id, week) | Không |
| week | int | Tuần học, thành phần khóa | Không |
| enrolled_students | bigint | Số dòng sinh viên–lớp–tuần đăng ký | Không |
| active_students | bigint | Số dòng trên có active_days > 0 | Không |
| total_events | bigint | Tổng số sự kiện hợp lệ | Không |
| total_duration | bigint | Tổng thời lượng, giây | Không |
| avg_active_days | double | Số ngày hoạt động trung bình trên sinh viên đăng ký | Không |
| student_resource_total | bigint | Tổng resource_count theo sinh viên trong lớp–tuần | Không |
| assignment_due | bigint | Tổng lượt bài đến hạn theo các sinh viên trong lớp–tuần | Không |
| on_time_submissions | bigint | Tổng lượt nộp đúng hạn | Không |
| participation_rate | double | active_students / enrolled_students, tỷ lệ 0–1 | Không |
| on_time_rate | double | on_time_submissions / assignment_due, tỷ lệ 0–1 | Có, khi assignment_due = 0 |

## Student Alerts

`student_alerts` giữ nguyên toàn bộ 10 trường và khóa của Weekly Student Metrics, lọc trạng thái ALERT. Bổ sung các trường sau:

| Trường | Kiểu | Ý nghĩa và đơn vị | Null hợp lệ ở ALERT |
| --- | --- | --- | --- |
| low_engagement | boolean | Cờ dưới 2 ngày hoạt động và dưới 50% đúng hạn, luôn true ở đây | Không |
| previous_week | int | Tuần gần nhất trước đó của cặp, bằng week − 1 ở ALERT | Không |
| alert_status | string | `ALERT` | Không |
| reason | string | Lời giải thích điều kiện hai tuần liên tiếp | Không |

`weekly_alert_status` giữ mọi dòng tuần với `NA`, `LOW`, `ALERT` hoặc `NORMAL`. Ở bảng này, `low_engagement` là null khi không có bài đến hạn và `previous_week` là null ở dòng đầu của cặp. `on_time_rate` ở ALERT có giá trị vì cả hai tuần phải có đánh giá.

## Student Features

Một dòng mỗi cặp còn đăng ký ở cuối tuần 6. Các số đếm tính trên snapshot trước cutoff.

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Thành phần khóa (student_id, section_id) | Không |
| section_id | int | Thành phần khóa | Không |
| total_active_days | bigint | Tổng ngày hoạt động từ các tuần | Không |
| total_events | bigint | Tổng số sự kiện | Không |
| total_duration | bigint | Tổng thời lượng, giây | Không |
| resource_count | bigint | Số tài nguyên khác nhau trên toàn snapshot | Không |
| assignment_due | bigint | Tổng bài đến hạn | Không |
| on_time_rate | double | Tổng lượt đúng hạn / tổng bài đến hạn, tỷ lệ 0–1 | Có, khi mẫu số bằng 0 |
| inactive_weeks | bigint | Số tuần đã đăng ký có 0 ngày hoạt động | Không |
| weekly_activity_trend | double | TB ngày hoạt động tuần 4–6 trừ TB tuần 1–3; 0 nếu thiếu một giai đoạn | Không |
| enrolled_weeks | bigint | Số tuần có đăng ký trong snapshot | Không |
| no_assignment_due | int | Cờ 1 khi không có bài đến hạn, nếu có thì 0 | Không |
| on_time_submissions | bigint | Tổng lượt bài nộp đúng hạn | Không |
| baseline_prediction | int | 1 nếu từng có ALERT trên snapshot, nếu không thì 0 | Không |
| prediction_cutoff | timestamp | Mốc loại trừ đầu tuần 7 | Không |

Danh sách đầu vào LR lấy từ `FEATURES`; `on_time_submissions` và `baseline_prediction` là cột phụ trợ. `model_dataset` thêm `label` double nullable và `split` string.

## Model Predictions

| Trường | Kiểu | Ý nghĩa, đơn vị và khóa | Null hợp lệ |
| --- | --- | --- | --- |
| student_id | int | Thành phần khóa (student_id, section_id) | Không |
| section_id | int | Thành phần khóa | Không |
| prediction_cutoff | timestamp | Mốc loại trừ đầu tuần 7 | Không |
| split | string | `train` hoặc `test`, gán theo student_id | Không |
| label | double | 1 nếu final_score < 4, còn lại 0 nếu có Outcome | Có |
| prediction | int | Dự báo nhị phân của Logistic Regression | Không |
| risk_score | double | Điểm lớp 1 của Logistic Regression, 0–1, chưa hiệu chỉnh | Không |
| baseline_prediction | int | Dự báo nhị phân của Baseline F03 | Không |
| baseline_score | double | Điểm quy tắc, 0.0 hoặc 1.0 | Không |

## Model Metrics

Một dòng theo khóa `model`, đánh giá trên Test có nhãn. Lớp dương là nhãn 1.

| Trường | Kiểu | Ý nghĩa và đơn vị | Null hợp lệ |
| --- | --- | --- | --- |
| model | string | Tên mô hình, khóa | Không |
| test_rows | bigint | Số dòng Test có nhãn | Không |
| tp | bigint | Số dương đúng | Không |
| fp | bigint | Số dương sai | Không |
| tn | bigint | Số âm đúng | Không |
| fn | bigint | Số âm sai | Không |
| precision | double | TP / (TP + FP) | Không |
| recall | double | TP / (TP + FN) | Không |
| f1 | double | Trung bình điều hòa Precision và Recall | Không |
| pr_auc | double | Diện tích dưới đường Precision–Recall do Spark MLlib tính | Không |
| roc_auc | double | Diện tích dưới đường ROC do Spark MLlib tính | Không |
| accuracy | double | (TP + TN) / test_rows | Không |
| positive_rate | double | (TP + FN) / test_rows | Không |
| score_type | string | `continuous` cho LR, `binary_rule` cho Baseline | Không |

Các metric dạng tỷ lệ dùng thang 0–1. Phép chia an toàn ở F04 trả 0 nếu mẫu số bằng 0 với Precision, Recall hoặc F1. PR-AUC của Baseline nhận điểm nhị phân, nên chỉ dùng để đối chứng.
