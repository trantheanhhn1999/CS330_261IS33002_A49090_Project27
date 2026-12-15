"""F02: tổng hợp dữ liệu học tập theo sinh viên, lớp, tuần."""
import argparse
from datetime import datetime
from pyspark.sql import functions as F
from src.spark_session import load_config, load_manifest, hdfs_base, create_spark

KEYS = ['student_id', 'section_id', 'week']
WEEK = 7 * 86400


def week_number(col, start_epoch):
    return (F.floor((F.col(col).cast('long') - start_epoch) / WEEK) + 1).cast('int')


def weekly_metrics(spark, lms, enrollment, assignment, submission, manifest, weeks=12, as_of=False):
    """as_of=True: chỉ dùng sự kiện/bài nộp đã có trước cuối tuần được chọn (phục vụ F04)."""
    start = int(datetime.fromisoformat(manifest['start_utc'].replace('Z', '+00:00')).timestamp())
    cutoff = start + weeks * WEEK
    tz = manifest['config']['display_timezone']
    keys = ['student_id', 'section_id']
    # Tạo đủ tuần của mỗi enrollment, kể cả khi không có log LMS.
    calendar = (spark.range(1, weeks + 1).select(F.col('id').cast('int').alias('week'))
                .withColumn('week_start', (F.lit(start) + (F.col('week') - 1) * WEEK).cast('timestamp'))
                .withColumn('week_end', (F.lit(start) + F.col('week') * WEEK).cast('timestamp')))
    spine = (enrollment.crossJoin(F.broadcast(calendar))
             .filter((F.col('enroll_time') < F.col('week_end')) &
                     (F.col('withdraw_time').isNull() | (F.col('withdraw_time') > F.col('week_start'))))
             .select(*KEYS))
    events = lms.filter((F.col('event_time').cast('long') >= start) & (F.col('event_time').cast('long') < cutoff))
    if as_of:
        events = events.filter(F.col('ingest_time').cast('long') < cutoff)
        submission = submission.filter(F.col('submitted_time').cast('long') < cutoff)
    events = (events.withColumn('week', week_number('event_time', start))
              .withColumn('local_day', F.to_date(F.from_utc_timestamp('event_time', tz))))
    activity = events.groupBy(*KEYS).agg(
        F.countDistinct('local_day').alias('active_days'),
        F.countDistinct('resource_id').alias('resource_count'),
        F.sum('duration_sec').alias('total_duration'), F.count('*').alias('total_events'))

    # Mẫu số là tất cả bài đến hạn trong thời gian đăng ký, kể cả bài không nộp.
    tasks = assignment.filter((F.col('due_time').cast('long') >= start) & (F.col('due_time').cast('long') < cutoff))
    due = (enrollment.join(F.broadcast(tasks), 'section_id')
           .filter((F.col('enroll_time') <= F.col('due_time')) &
                   (F.col('withdraw_time').isNull() | (F.col('due_time') < F.col('withdraw_time'))))
           .withColumn('week', week_number('due_time', start))
           .select(*KEYS, 'assignment_id', 'due_time'))
    # Nếu có nhiều lượt nộp, chỉ cần lần nộp hợp lệ sớm nhất để xét đúng hạn.
    first = submission.groupBy('student_id', 'assignment_id').agg(F.min('submitted_time').alias('submitted_time'))
    tasks = due.join(first, ['student_id', 'assignment_id'], 'left').groupBy(*KEYS).agg(
        F.count('*').alias('assignment_due'),
        F.sum(F.when(F.col('submitted_time') <= F.col('due_time'), 1).otherwise(0)).alias('on_time_submissions'))
    df = spine.join(activity, KEYS, 'left').join(tasks, KEYS, 'left')
    df = df.fillna(0, subset=['active_days', 'resource_count', 'total_duration', 'total_events',
                             'assignment_due', 'on_time_submissions'])
    return df.withColumn('on_time_rate', F.when(F.col('assignment_due') > 0,
                                                F.col('on_time_submissions') / F.col('assignment_due')))


def section_metrics(weekly):
    df = weekly.groupBy('section_id', 'week').agg(
        F.count('*').alias('enrolled_students'),
        F.sum(F.when(F.col('active_days') > 0, 1).otherwise(0)).alias('active_students'),
        F.sum('total_events').alias('total_events'), F.sum('total_duration').alias('total_duration'),
        F.avg('active_days').alias('avg_active_days'),
        F.sum('resource_count').alias('student_resource_total'),
        F.sum('assignment_due').alias('assignment_due'), F.sum('on_time_submissions').alias('on_time_submissions'))
    return (df.withColumn('participation_rate', F.col('active_students') / F.col('enrolled_students'))
            .withColumn('on_time_rate', F.when(F.col('assignment_due') > 0,
                                               F.col('on_time_submissions') / F.col('assignment_due'))))


def run_analytics(spark, cfg, scale, manifest):
    base = hdfs_base(cfg, scale)
    tables = [spark.read.parquet(base + '/clean/' + name) for name in ('lms', 'enrollment', 'assignment', 'submission')]
    weekly = weekly_metrics(spark, *tables, manifest)
    path = base + '/serving/weekly_student_metrics'
    weekly.write.mode('overwrite').parquet(path)
    weekly = spark.read.parquet(path)
    # Kiểm tra không bỏ sót hoặc nhân đôi sự kiện khi nối spine.
    sums = weekly.agg(F.sum('total_events').alias('events')).first()
    if (sums['events'] or 0) != tables[0].count():
        raise RuntimeError('F02: tổng sự kiện theo tuần khác số LMS Clean.')
    if weekly.filter((F.col('on_time_submissions') > F.col('assignment_due')) |
                     (F.col('active_days') > 7)).limit(1).count():
        raise RuntimeError('F02: KPI nằm ngoài miền hợp lệ.')
    section = section_metrics(weekly)
    section.write.mode('overwrite').parquet(base + '/serving/weekly_section_metrics')
    print('PASS F02:', scale, 'weekly_student_metrics =', weekly.count())
    section.orderBy('section_id', 'week').show(12, truncate=False)


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    spark = create_spark(cfg, 'Project27_F02_' + args.scale)
    try:
        run_analytics(spark, cfg, args.scale, load_manifest(args.scale))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
