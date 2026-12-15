# Thiết lập môi trường Project 27

## WSL2, Java và Python

Trên máy Windows mới, mở PowerShell với quyền quản trị. Dùng danh sách distro nếu tên bản phân phối trên máy khác lệnh bên dưới.

```powershell
wsl --list --online
wsl --install -d Ubuntu-24.04
wsl -l -v
```

Khởi động lại Windows nếu công cụ cài đặt yêu cầu. Dòng Ubuntu 24.04 trong `wsl -l -v` cần hiển thị VERSION 2. Giữ checkout và dữ liệu HDFS trong filesystem Linux của WSL, ví dụ dưới `~/`.

```bash
sudo apt update
sudo apt install -y openjdk-11-jdk python3.12 python3.12-venv git curl
java -version
python3.12 --version
```

Tải Hadoop 3.3.6 từ [kho phát hành Apache Hadoop](https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/). Tải file `hadoop-3.3.6.tar.gz` và checksum SHA-512 cùng thư mục phát hành, kiểm tra checksum theo định dạng Apache cung cấp rồi giải nén. Ví dụ dùng đường dẫn thực tế của máy thực nghiệm:

```bash
tar -xzf hadoop-3.3.6.tar.gz -C "$HOME"
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
export HADOOP_HOME="$HOME/hadoop-3.3.6"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
hadoop version
```

Nếu `java -version` hoặc `javac -version` đang chọn JDK khác, đặt `JAVA_HOME` trực tiếp tới JDK 11, ví dụ `/usr/lib/jvm/java-11-openjdk-amd64` trên Ubuntu x86-64, rồi thêm `$JAVA_HOME/bin` vào đầu `PATH`. Thêm các biến môi trường này vào `~/.bashrc` nếu muốn dùng cho terminal sau. Đặt cùng giá trị tuyệt đối cho `JAVA_HOME` trong `$HADOOP_CONF_DIR/hadoop-env.sh`. Nếu đã cài Hadoop tại `~/hadoop`, dùng đường dẫn đó cho `HADOOP_HOME`.

## HDFS trên máy mới

Với máy đã có NameNode/DataNode, giữ các file cấu hình và thư mục lưu trữ đang hoạt động. Các XML dưới đây dành cho kho mới. Thay `/home/ten_user` bằng thư mục home tuyệt đối của tài khoản WSL.

`$HADOOP_CONF_DIR/core-site.xml`

```xml
<?xml version="1.0"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
```

`$HADOOP_CONF_DIR/hdfs-site.xml`

```xml
<?xml version="1.0"?>
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>file:///home/ten_user/hdfs/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>file:///home/ten_user/hdfs/datanode</value>
  </property>
</configuration>
```

Kiểm tra cấu hình thật trước khi khởi tạo.

```bash
hdfs getconf -confKey fs.defaultFS
hdfs getconf -confKey dfs.namenode.name.dir
hdfs getconf -confKey dfs.datanode.data.dir
jps
```

**Chỉ chạy lệnh format lần đầu trên kho mới.** Xác nhận hai URI cấu hình tương ứng đúng thư mục mới trong block dưới, chưa có daemon đang dùng kho và cả hai thư mục chưa tồn tại hoặc trống. Nếu một trong hai đã có file, dừng ở bước kiểm tra.

```bash
nn_dir="$HOME/hdfs/namenode"
dn_dir="$HOME/hdfs/datanode"
if [ "$(hdfs getconf -confKey dfs.namenode.name.dir)" = "file://$nn_dir" ] &&
   [ "$(hdfs getconf -confKey dfs.datanode.data.dir)" = "file://$dn_dir" ] &&
   mkdir -p "$nn_dir" "$dn_dir" &&
   stored_entries=$(find "$nn_dir" "$dn_dir" -mindepth 1 -print -quit) &&
   [ -z "$stored_entries" ]; then
  hdfs namenode -format -nonInteractive
else
  echo "Dừng: URI lưu trữ khác dự kiến hoặc thư mục đã có dữ liệu."
fi
```

Khởi động từng daemon bằng tài khoản đã cài Hadoop. Cách này chạy tại máy cục bộ qua CLI `hdfs --daemon`.

```bash
hdfs --daemon start namenode
hdfs --daemon start datanode
jps
hdfs dfsadmin -report
hdfs dfs -ls /
```

Có thể mở http://localhost:9870 để kiểm tra NameNode và một DataNode hoạt động. Khi cần dừng kho, dừng các Spark job sử dụng HDFS trước, sau đó chạy:

```bash
hdfs --daemon stop datanode
hdfs --daemon stop namenode
```

## Python và Spark

Từ thư mục gốc repo:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
python -c 'import pyspark; print(pyspark.__version__)'
python scripts/check_hdfs.py
```

PySpark 3.5.8 được cài cùng các thư viện Python đã khóa phiên bản. `configs/config.json` chọn `local[4]`, driver 4 GB, 64 shuffle partitions, HDFS `hdfs://localhost:9000`. Môi trường Benchmark lưu 8 luồng CPU khả dụng, 9,715 GiB RAM trong WSL. Có thể xem tài nguyên hiện tại bằng `nproc`, `free -h` và `df -h .`. Nếu cần giới hạn tài nguyên WSL2 cho máy mới, dùng `processors` và `memory` trong `%UserProfile%\.wslconfig`, áp dụng bằng `wsl --shutdown` sau khi dừng các job. Số liệu Benchmark hiện có thuộc cấu hình ghi trong CSV. HDFS replication 1 và Spark local chỉ kiểm chứng trên một máy.

## Sự cố thường gặp

| Triệu chứng | Kiểm tra |
| --- | --- |
| `hdfs: command not found`, lỗi `JAVA_HOME` | Kiểm tra `PATH`, đường dẫn JDK 11 và `hadoop-env.sh`. |
| `Connection refused` ở cổng 9000 | Kiểm tra `jps`, `hdfs getconf -confKey fs.defaultFS` và log daemon dưới `$HADOOP_HOME/logs` hoặc `$HADOOP_LOG_DIR`. |
| Không có DataNode hoạt động | Xem log DataNode, quyền thư mục và cluster ID trong log. Giữ nguyên dữ liệu hiện có khi chẩn đoán. |
| Spark không bind được driver hoặc resolve hostname | Xem `hostname`, `getent hosts "$(hostname)"` và dùng `SPARK_LOCAL_IP=127.0.0.1` cho tiến trình local khi cần. |
| Thiếu module hoặc Python worker sai phiên bản | Kích hoạt `.venv` và đặt `PYSPARK_PYTHON` tới Python của venv. |
| Lỗi RAM hoặc thiếu dung lượng | Kiểm tra `free -h`, `df -h`, dung lượng HDFS và chạy từng job tuần tự. |
| Ingestion báo manifest không khớp hoặc còn `_ingesting` | Đối chiếu manifest local/HDFS, log và đường dẫn đang chạy. Xử lý riêng thư mục đang lỗi sau khi xác nhận không còn job ghi. |

Tài liệu chính thức về WSL, Hadoop và Spark nằm trong [nguồn tham khảo](references.md).
