# CS330 – Project 27: Phân tích học tập trên LMS

## Trạng thái
Pipeline F01–F04, kết quả Benchmark S/M/L và Dashboard Streamlit F05 có trong workspace. Dashboard đọc dữ liệu tổng hợp từ Serving L và các CSV kết quả thực nghiệm.

## Môi trường đề xuất
Windows + WSL2 Ubuntu 24.04 đặt trên ổ D; Python 3.12; Java 11; Hadoop HDFS 3.3.6; PySpark 3.5.8 local[4]. HDFS một NameNode, một DataNode, replication 1. Đây là môi trường kiểm thử một máy. Cần kiểm chứng tài nguyên và hiệu năng trước khi chạy L.

## Thứ tự thực hiện
1. Cài WSL2, Java, Hadoop, Python và tạo môi trường ảo.
2. Cài requirements.txt, khởi động HDFS, chạy scripts/check_hdfs.py.
3. Generator -> Ingestion -> Clean -> Analytics -> Alert -> Feature -> Train/Evaluate -> Dashboard.
4. Kiểm thử, benchmark S/M/L, thu thập log và minh chứng, hoàn thiện báo cáo.

## Sau khi cài HDFS và Python
Chạy từ thư mục gốc project trong Ubuntu:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
hdfs dfsadmin -report
python scripts/check_hdfs.py
```
Kiểm tra HDFS UI: http://localhost:9870. Spark UI thường ở http://localhost:4040 khi ứng dụng đang chạy.

## Quy mô
DEV = 10.000 sự kiện để phát triển (có thể chỉnh); S = 1.000.000; M = 5.000.000; L = 10.000.000. S/M/L giữ 30.000 sinh viên, 300 lớp và 120.000 đăng ký (120.000 là lựa chọn thiết kế). N bao gồm duplicate. Dữ liệu giả lập, không có dữ liệu cá nhân thật.

## Lưu ý
- Không đưa toàn bộ dữ liệu lớn, môi trường ảo hoặc mật khẩu vào Git.
- Thư mục results/ chỉ lưu kết quả thực tế; không tạo file benchmark hoặc metric giả.
- Các file khung không được tính là chức năng hoàn thành.
- Cấu hình trong configs/config.json là đề xuất; có thể điều chỉnh theo thực nghiệm nhưng không đổi yêu cầu đề.

## Dashboard Streamlit (F05)

Từ thư mục gốc trên WSL2, dùng HDFS và `.venv` hiện có để xuất dữ liệu mức L:

```bash
.venv/bin/python -m src.export_dashboard
bash scripts/run_dashboard.sh
```

Mở http://localhost:8501 trong trình duyệt Windows. Nhấn Ctrl+C để dừng. Chạy lại script khi muốn mở Dashboard từ bộ dữ liệu đã xuất. Khi nguồn thay đổi, chạy lại Export rồi tải lại trang. Xem [Giai đoạn 7](docs/stage7.md) để tra nguồn KPI, cách lọc, kiểm thử và thu minh chứng.
