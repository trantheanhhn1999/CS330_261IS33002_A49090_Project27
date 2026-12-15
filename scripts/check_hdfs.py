"""Kiểm tra Spark thực sự ghi và đọc Parquet trên HDFS."""
import json
from pathlib import Path
from uuid import uuid4
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
config = json.loads((ROOT / "configs/config.json").read_text(encoding="utf-8"))
s = config["spark"]
uri = config["hdfs_uri"].rstrip("/")
if not uri.startswith("hdfs://"):
    raise ValueError("Cần URI HDFS thật, không dùng file://")
path = uri + config["hdfs_root"] + "/smoke/" + uuid4().hex

spark = (SparkSession.builder.appName("Project27_HDFS_Smoke")
         .master(s["master"])
         .config("spark.driver.memory", s["driver_memory"])
         .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
try:
    source = spark.createDataFrame([(1, "LMS"), (2, "HDFS"), (3, "Spark")], ["id", "name"])
    source.write.mode("errorifexists").parquet(path)
    result = spark.read.parquet(path)
    assert result.count() == 3
    assert result.exceptAll(source).count() == 0
    assert source.exceptAll(result).count() == 0
    result.orderBy("id").show()
    print("PASS: Spark đã ghi và đọc đúng 3 dòng tại", path)
finally:
    spark.stop()
