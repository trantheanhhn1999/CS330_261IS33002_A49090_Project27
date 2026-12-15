"""Kiểm tra benchmark tương đương và chạy lại trên kho dữ liệu thử nghiệm."""
import os
from uuid import uuid4

import pytest
from src.benchmark import benchmark_query, read_lms, summarize, validate_output
from src.clean_data import clean_table
from src.schemas import SCHEMAS
from src.spark_session import load_config
from src.ingest_data import hdfs


MANIFEST = {
    'start_utc': '2026-09-06T17:00:00Z',
    'end_utc_exclusive': '2026-11-29T17:00:00Z',
    'late_delay_seconds': {'min': 600, 'max': 172800},
    'n': 5, 'rows': {'lms': 5}, 'expected_clean_lms': 2,
    'issue_counts': {'normal': 1, 'late': 1, 'duplicate': 1,
                     'invalid_duration': 1, 'invalid_enrollment': 1},
}


def sample(spark):
    t = '2026-09-07T08:00:00Z'
    late = '2026-09-07T09:00:00Z'
    rows = [('1', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '60', '1'),
            ('1', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '60', '2'),
            ('3', '2', '1', t, late, 'VIEW_RESOURCE', '1002', '30', '3'),
            ('4', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '-5', '4'),
            ('5', '1', '2', t, t, 'VIEW_RESOURCE', '2001', '60', '5')]
    schema = ', '.join(c + ' string' for c in SCHEMAS['lms'])
    raw = spark.createDataFrame(rows, schema)
    enrollment = spark.createDataFrame([(1, 1, MANIFEST['start_utc'], None),
                                        (2, 1, MANIFEST['start_utc'], None)],
                                       'student_id int, section_id int, enroll_time string, withdraw_time string')
    enrollment = enrollment.selectExpr('student_id', 'section_id',
                                       'cast(enroll_time as timestamp) as enroll_time',
                                       'cast(withdraw_time as timestamp) as withdraw_time')
    return raw, enrollment


def test_benchmark_formats(spark, tmp_path):
    raw, enrollment = sample(spark)
    csv_path, parquet_path = str(tmp_path / 'csv'), str(tmp_path / 'parquet')
    raw.write.option('header', True).csv(csv_path)
    csv_df = read_lms(spark, csv_path, 'csv')
    csv_df.write.parquet(parquet_path)
    parquet_df = read_lms(spark, parquet_path, 'parquet')
    assert csv_df.dtypes == parquet_df.dtypes
    first = [r.asDict() for r in benchmark_query(csv_df, enrollment, MANIFEST).collect()]
    second = [r.asDict() for r in benchmark_query(parquet_df, enrollment, MANIFEST).collect()]
    assert first == second
    assert validate_output(first, MANIFEST) == {'clean': 2, 'invalid': 2, 'duplicate': 1}
    clean = next(r for r in first if r['status'] == 'clean')
    assert (clean['section_id'], clean['week'], clean['active_students'],
            clean['resource_count'], clean['total_duration']) == (1, 1, 2, 2, 90)


def test_benchmark_median():
    runs = []
    for fmt, times in [('csv', [10, 14, 12]), ('parquet', [5, 7, 6])]:
        for repeat, sec in enumerate(times, 1):
            runs.append({'scale': 'S', 'format': fmt, 'repeat': repeat,
                         'order_in_repeat': 1, 'runtime_sec': sec,
                         'records_per_sec': 120 / sec, 'records': 120})
    result = {r['format']: r for r in summarize(runs)}
    assert result['csv']['median_runtime_sec'] == 12
    assert result['parquet']['median_runtime_sec'] == 6
    assert result['parquet']['median_records_per_sec'] == 20
    assert result['parquet']['speedup_vs_csv'] == 2


@pytest.mark.skipif(os.environ.get('PROJECT27_TEST_HDFS') != '1',
                    reason='Bật PROJECT27_TEST_HDFS=1 để kiểm tra HDFS thật.')
def test_hdfs_pipeline_rerun(spark):
    # Chỉ tạo và xóa thư mục thử nghiệm riêng; không đụng vào DEV/S/M/L.
    cfg = load_config()
    base = cfg['hdfs_uri'].rstrip('/') + cfg['hdfs_root'].rstrip('/') + '/_test_' + uuid4().hex
    raw, enrollment = sample(spark)
    try:
        raw.write.option('header', True).csv(base + '/raw/lms')
        results = []
        for _ in range(2):
            stats = clean_table(spark, base, 'lms', {'enrollment': enrollment}, MANIFEST)
            clean = spark.read.parquet(base + '/clean/lms')
            invalid = spark.read.parquet(base + '/quarantine/invalid/lms')
            duplicate = spark.read.parquet(base + '/quarantine/duplicate/lms')
            assert clean.count() == 2 and invalid.count() == 2 and duplicate.count() == 1
            assert clean.filter('is_late').count() == 1
            results.append((stats, clean.orderBy('_row_id').collect(),
                            invalid.orderBy('_row_id').collect(), duplicate.orderBy('_row_id').collect()))
        assert results[0] == results[1]
    finally:
        hdfs('-rm', '-r', '-f', '-skipTrash', base)
