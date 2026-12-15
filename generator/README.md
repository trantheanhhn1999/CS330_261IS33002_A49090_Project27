# Generator – Project 27

## 1. Mục đích
Sinh dữ liệu LMS mô phỏng theo đề CS330, trang 30 và B.5. Chỉ dùng NumPy/Pandas để sinh file CSV theo lô, không dùng Pandas thay Spark trong F01–F05.

## 2. Chạy từ thư mục gốc project (Ubuntu/WSL)

```bash
source .venv/bin/activate
python generator/generate_data.py --n 10000 --output data/DEV
python -m pytest -q tests/test_generator.py
```

Sau khi DEV đúng, sinh các mức chính thức. Không cần sinh tất cả ngay khi đang phát triển F01.

```bash
python generator/generate_data.py --n 1000000 --output data/S
python generator/generate_data.py --n 5000000 --output data/M
python generator/generate_data.py --n 10000000 --output data/L
```

Ví dụ tham số đầy đủ:

```bash
python generator/generate_data.py --seed 42 --n 10000 --start 2026-09-07 --end 2026-11-30 --output data/DEV --batch-size 100000 --profile DEV
```

`--start`, `--end`: ngày dạng YYYY-MM-DD, theo giờ Việt Nam; end không bao gồm, khoảng thời gian đúng 12 tuần. `--config` mặc định là configs/config.json. `--profile DEV` lấy quy mô thu nhỏ từ config, `FULL` lấy quy mô chính thức. Nếu không chỉ định, n <= DEV trong config dùng DEV, còn lại FULL. DEV mặc định 300 sinh viên, 30 lớp, 1.200 đăng ký; S/M/L mặc định 30.000 sinh viên, 300 lớp, 120.000 đăng ký. Thư mục output phải mới hoặc rỗng để tránh ghi đè dữ liệu đã sinh; nếu chạy lại để đối chiếu, chọn output khác. Tái tạo theo cùng seed, cấu hình, batch-size và phiên bản thư viện.

## 3. Đầu ra

```text
data/DEV/
├── raw/
│   ├── lms/          # part-xxxxx.csv, tối đa batch-size dòng/file
│   ├── enrollment/
│   ├── assignment/
│   ├── submission/   # theo tuần đến hạn
│   └── outcome/      # điểm cuối kỳ; không dùng làm feature
├── ground_truth/
│   ├── lms_issues/   # _row_id, event_id, issue_type
│   └── labels.csv   # student_id, section_id, label
└── manifest.json
```

Tất cả timestamp CSV theo UTC, định dạng yyyy-MM-ddTHH:mm:ssZ. withdraw_time trống khi chưa rút. Điểm nằm trong 0–10. `event_id` là khóa logic, `_row_id` là ID từng dòng vật lý để đối chứng duplicate (trường kỹ thuật bổ sung, không dùng làm feature). Mỗi lớp có 20 resource_id cố định. Một sinh viên–bài tập tối đa một bài nộp. Sinh viên rút học phần không có outcome. Assignment được công bố theo lịch cố định đã biết từ đầu kỳ mô phỏng. Không đưa điểm bài tập chưa có thời điểm công bố vào feature.

N là số dòng LMS vật lý bao gồm duplicate, không phải tổng số dòng của tất cả bảng. Các nhóm tiêm lỗi loại trừ nhau: duplicate 1%, duration âm/thiếu 1%, late 2%, sai enrollment 1%; với N không chia hết thì làm tròn từng nhóm. Late hợp lệ vẫn giữ trong Clean; trễ bình thường 0–5 giây, late mặc định 10 phút–48 giờ theo config. Manifest ghi số dòng đã sinh, số lỗi đã phân bổ, số Clean kỳ vọng (chưa phải kết quả F01), số file CSV, tổng bytes CSV, SHA-256 từng CSV và cấu hình thực tế. Không dùng ground truth thay thuật toán phát hiện lỗi.

## 4. Logic chính để bảo vệ

- `make_population`: tạo sinh viên, enrollment không trùng, thời điểm đăng ký/rút, nhóm hành vi và năng lực nội bộ. Tính trọng số 12 tuần theo enrollment còn hiệu lực, sự khác biệt cá nhân/lớp và xu hướng giảm tương tác.
- `make_academic_data`: sinh bài tập theo lịch (mặc định 10 bài/lớp, tuần 4 và 9 không có bài), nộp đúng hạn/muộn/không nộp; tạo điểm tổng kết từ điểm bài tập, năng lực thi và nhiễu. Không suy nhãn trực tiếp từ cảnh báo F03. Không xuất biến ẩn.
- `make_events`: lấy mẫu tuần/enrollment theo trọng số, tạo sự kiện theo thời khóa biểu và tập trung gần hạn bài, xác định tài nguyên/thời lượng theo loại sự kiện.
- `make_lms`: tạo số lỗi đúng cấu hình. `multivariate_hypergeometric` chia số lượng lỗi còn lại vào từng lô ngẫu nhiên không hoàn lại, không tạo mảng nhãn cho cả 10 triệu dòng. Duplicate sao chép sự kiện normal đã tạo, giữ event_id và đổi _row_id.
- `file_info`: kiểm tra dung lượng và SHA-256 bằng đọc từng khối 1 MiB.
- `generate`: điều phối năm bảng, ground truth, manifest. Luồng RNG nghiệp vụ và LMS tách riêng, nên các bảng nghiệp vụ giống nhau giữa S/M/L khi seed và cấu hình giống nhau; các bộ LMS không cam kết là tập con của nhau.

Cấu hình tỷ lệ lỗi, thời gian, seed, quy mô, batch-size trong configs/config.json hiện có. Có thể thêm khối sau vào JSON để thay đổi độ lệch và tỷ lệ nhóm (mặc định dưới đây đã có trong code, không cần sửa config để chạy):

```json
"generator": {
  "group_rates": [0.25, 0.35, 0.15, 0.15, 0.05, 0.05],
  "engagement_weights": [1.8, 1.0, 0.13, 1.45, 0.18, 1.65],
  "student_skew_sigma": 0.35,
  "section_skew_sigma": 0.25
}
```

Thứ tự nhóm: chăm chỉ, trung bình, ít tương tác, giảm tương tác, ít click điểm tốt, nhiều click điểm thấp. Đây là giả định mô phỏng, không phải tỷ lệ đề bài quy định. Thời khóa biểu và đặc điểm nhóm tạo ra tương quan nhưng không bảo đảm độ chính xác ML cao.

## 5. Kiểm thử
`python -m pytest -q tests/test_generator.py` kiểm tra độc lập số dòng, checksum, loại lỗi, khóa ngoại và hiệu lực enrollment, timestamp, nhãn, điểm, trùng khóa, khả năng tái tạo. Dùng Pandas trong test nhỏ 10.000 dòng, không dùng cho pipeline xử lý lớn.

Kết quả kỳ vọng DEV với N=10.000: Raw 10.000; duplicate 100; duration lỗi 100; sai enrollment 100; late hợp lệ 200; Clean kỳ vọng 9.700. Chỉ sau khi F01 chạy thật mới báo cáo Clean thực tế.

Lưu ý: generator chỉ sinh file trong hệ thống file Linux. Đưa lên HDFS và đọc lại bằng Spark thuộc bước Ingestion/F01 tiếp theo. Không format lại HDFS.
