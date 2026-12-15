"""Kiểm tra mẫu số bài đến hạn, ngày địa phương và tuần không tương tác."""
from src.analytics import weekly_metrics, section_metrics
from pyspark.sql import functions as F

MANIFEST = {'start_utc': '2026-09-06T17:00:00Z', 'config': {'display_timezone': 'Asia/Ho_Chi_Minh'}}


def timestamps(df, *columns):
    for c in columns:
        df = df.withColumn(c, F.to_timestamp(c))
    return df


def sample(spark):
    start = '2026-09-06T17:00:00Z'
    enrollment = timestamps(spark.createDataFrame([
        (1, 1, start, None), (2, 1, start, None), (3, 1, start, '2026-09-13T17:00:00Z')],
        'student_id int, section_id int, enroll_time string, withdraw_time string'), 'enroll_time', 'withdraw_time')
    lms = timestamps(spark.createDataFrame([
        (1, 1, '2026-09-07T16:50:00Z', '2026-09-07T16:50:00Z', 1001, 60),
        (1, 1, '2026-09-07T17:10:00Z', '2026-09-07T17:10:00Z', 1001, 40),
        (1, 1, '2026-09-07T18:10:00Z', '2026-09-07T18:10:00Z', 1002, 20),
        (2, 1, '2026-09-13T16:59:00Z', '2026-09-13T17:10:00Z', 1001, 10)],
        'student_id int, section_id int, event_time string, ingest_time string, resource_id long, duration_sec int'), 'event_time', 'ingest_time')
    assignment = timestamps(spark.createDataFrame([
        (1, 101, '2026-09-10T12:00:00Z'), (1, 102, '2026-09-12T12:00:00Z')],
        'section_id int, assignment_id long, due_time string'), 'due_time')
    submission = timestamps(spark.createDataFrame([
        (1, 101, '2026-09-10T12:00:00Z'), (2, 101, '2026-09-11T12:00:00Z'),
        (1, 101, '2026-09-11T12:00:00Z')], 'student_id int, assignment_id long, submitted_time string'), 'submitted_time')
    return lms, enrollment, assignment, submission


def test_weekly_kpi(spark):
    df = weekly_metrics(spark, *sample(spark), MANIFEST, weeks=2)
    rows = {(r['student_id'], r['week']): r for r in df.collect()}
    r = rows[1, 1]
    assert (r['active_days'], r['resource_count'], r['total_duration'], r['total_events']) == (2, 2, 120, 3)
    assert (r['assignment_due'], r['on_time_submissions'], r['on_time_rate']) == (2, 1, 0.5)
    assert rows[2, 1]['on_time_rate'] == 0
    assert rows[3, 1]['active_days'] == 0 and rows[3, 1]['assignment_due'] == 2
    assert rows[1, 2]['active_days'] == 0 and rows[1, 2]['on_time_rate'] is None
    assert (3, 2) not in rows
    section = section_metrics(df).filter('week = 1').first()
    assert section['active_students'] == 2 and section['enrolled_students'] == 3
    assert abs(section['on_time_rate'] - 1/6) < 1e-10


def test_cutoff_late(spark):
    df = weekly_metrics(spark, *sample(spark), MANIFEST, weeks=1, as_of=True)
    assert df.filter('student_id = 2').first()['total_events'] == 0
