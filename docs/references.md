# Nguồn tham khảo và giấy phép

- [Đề bài CS330](CS330_10_Project_2026.docx) là nguồn yêu cầu học phần. Hồ sơ dùng mục A–C và Project 27.
- [Cài WSL](https://learn.microsoft.com/en-us/windows/wsl/install), [Ubuntu trên WSL](https://ubuntu.com/wsl) và [cấu hình tài nguyên WSL](https://learn.microsoft.com/en-us/windows/wsl/wsl-config). Môi trường thực nghiệm là Ubuntu 24.04 trên WSL2. Đây là nền tảng gồm nhiều thành phần, giấy phép tra theo từng gói; [repo WSL của Microsoft](https://github.com/microsoft/WSL) công bố giấy phép MIT cho mã tại repo đó.

| Công nghệ | Phiên bản dùng | Tài liệu chính thức | Giấy phép upstream |
| --- | --- | --- | --- |
| OpenJDK | 11; bản kiểm tra hiện tại 11.0.33.1 trên Ubuntu | [OpenJDK JDK 11](https://openjdk.org/projects/jdk/11/) | [GPLv2 với Classpath Exception](https://openjdk.org/legal/gplv2+ce.html) |
| CPython | 3.12.3 | [Python 3.12](https://docs.python.org/3.12/) | [PSF License Agreement và các thông báo thành phần](https://docs.python.org/3.12/license.html) |
| Hadoop HDFS | 3.3.6 | [Hadoop Single Node](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-common/SingleCluster.html), [bản phát hành](https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/) | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) |
| Spark, PySpark và MLlib | 3.5.8 | [Spark](https://spark.apache.org/docs/3.5.8/), [MLlib](https://spark.apache.org/docs/3.5.8/ml-guide.html), [History Server](https://spark.apache.org/docs/3.5.8/monitoring.html) | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) |
| NumPy | 1.26.4 | [NumPy 1.26](https://numpy.org/doc/1.26/) | [BSD-3-Clause và thông báo thư viện đi kèm](https://numpy.org/doc/1.26/license.html) |
| Pandas | 2.2.3 | [Pandas 2.2.3](https://pandas.pydata.org/pandas-docs/version/2.2.3/) | [BSD-3-Clause](https://pandas.pydata.org/docs/about/license.html) |
| PyArrow | 18.1.0 | [Apache Arrow Python](https://arrow.apache.org/docs/18.1/python/) | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) |
| Streamlit | 1.41.1 | [Streamlit docs](https://docs.streamlit.io/) | [Apache-2.0](https://github.com/streamlit/streamlit/blob/1.41.1/LICENSE) |
| Plotly.py | 5.24.1 | [Plotly Python](https://plotly.com/python/) | [MIT](https://github.com/plotly/plotly.py/blob/v5.24.1/LICENSE.txt) |
| pytest | 8.3.4 | [pytest 8.3](https://docs.pytest.org/en/8.3.x/) | [MIT](https://docs.pytest.org/en/stable/license.html) |
| setuptools | 75.8.0 | [Setuptools](https://setuptools.pypa.io/en/latest/) | [MIT](https://github.com/pypa/setuptools/blob/v75.8.0/LICENSE) |
| Git | 2.43.0 tại máy kiểm tra | [Git](https://git-scm.com/docs) | [GPL-2.0](https://github.com/git/git/blob/v2.43.0/COPYING) |

Bản phát hành có thể kèm thư viện bên thứ ba với thông báo riêng; xem LICENSE/NOTICE của bản cài khi phân phối. Project dùng dữ liệu do [Generator](../generator/generate_data.py) tạo, không dùng bộ dữ liệu ngoài hoặc dữ liệu cá nhân. Repo chưa công bố giấy phép riêng cho mã và dữ liệu mô phỏng của nhóm. Các giấy phép upstream trong bảng áp dụng cho công cụ tương ứng.
