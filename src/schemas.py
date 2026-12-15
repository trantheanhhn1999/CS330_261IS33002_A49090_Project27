"""Schema tường minh cho các file CSV của Generator."""
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# Đọc dạng chuỗi trước để phân biệt null thực sự và giá trị sai kiểu.
SCHEMAS = {
    'enrollment': {'student_id': 'int', 'section_id': 'int',
                   'enroll_time': 'timestamp', 'withdraw_time': 'timestamp'},
    'assignment': {'section_id': 'int', 'assignment_id': 'long', 'due_time': 'timestamp'},
    'submission': {'student_id': 'int', 'assignment_id': 'long',
                   'submitted_time': 'timestamp', 'score': 'double'},
    'outcome': {'student_id': 'int', 'section_id': 'int', 'final_score': 'double'},
    'lms': {'event_id': 'long', 'student_id': 'int', 'section_id': 'int',
            'event_time': 'timestamp', 'ingest_time': 'timestamp', 'event_type': 'string',
            'resource_id': 'long', 'duration_sec': 'int', '_row_id': 'long'},
}
KEYS = {'enrollment': ['student_id', 'section_id'], 'assignment': ['assignment_id'],
        'submission': ['student_id', 'assignment_id'], 'outcome': ['student_id', 'section_id'],
        'lms': ['event_id']}


def read_raw(spark, path, table):
    fields = [StructField(c, StringType(), True) for c in SCHEMAS[table]]
    fields.append(StructField('_corrupt_record', StringType(), True))
    # enforceSchema=false giúp Spark kiểm tra tên và thứ tự cột header.
    return (spark.read.option('header', True).option('enforceSchema', False)
            .option('mode', 'PERMISSIVE').option('columnNameOfCorruptRecord', '_corrupt_record')
            .schema(StructType(fields)).csv(path))


def normalize(raw, table):
    fields = SCHEMAS[table]
    df = raw.withColumn('_raw_record', F.to_json(F.struct(*raw.columns)))
    df = df.withColumn('_parse_error', F.col('_corrupt_record').isNotNull())
    df = df.withColumn('_bad_optional', F.lit(False))
    if table == 'enrollment':
        df = df.withColumn('_bad_optional', F.col('withdraw_time').isNotNull() &
                           F.col('withdraw_time').cast('timestamp').isNull())
    for col, dtype in fields.items():
        df = df.withColumn(col, F.trim(F.col(col)).cast(dtype))
    return df.drop('_corrupt_record')
