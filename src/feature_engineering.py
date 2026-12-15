"""F04: tạo feature tại thời điểm kết thúc tuần 6."""
from datetime import datetime
from pyspark.sql import functions as F
from src.analytics import weekly_metrics, WEEK
from src.alert import alert_status

KEYS = ['student_id', 'section_id']
FEATURES = ['total_active_days', 'total_events', 'total_duration', 'resource_count',
            'assignment_due', 'on_time_rate', 'inactive_weeks', 'weekly_activity_trend',
            'enrolled_weeks', 'no_assignment_due']


def cutoff_epoch(manifest, weeks=6):
    start = datetime.fromisoformat(manifest['start_utc'].replace('Z', '+00:00'))
    return int(start.timestamp()) + weeks * WEEK


def build_features(spark, lms, enrollment, assignment, submission, manifest, weeks=6):
    if weeks != 6:
        raise ValueError('Project 27 yêu cầu dự báo cuối tuần 6.')
    cutoff = cutoff_epoch(manifest, weeks)
    start = cutoff - weeks * WEEK

    # Snapshot ngay trước tuần 7: chỉ những đăng ký còn hiệu lực.
    # Không sử dụng thời điểm rút học phần trong tương lai như một feature.
    cohort = enrollment.filter((F.col('enroll_time').cast('long') < cutoff) &
                               (F.col('withdraw_time').isNull() |
                                (F.col('withdraw_time').cast('long') >= cutoff)))
    cohort = cohort.withColumn('withdraw_time', F.lit(None).cast('timestamp'))

    # Sự kiện xảy ra và được thu nhận trước cutoff mới có thể dùng để dự báo.
    events = lms.filter((F.col('event_time').cast('long') >= start) &
                        (F.col('event_time').cast('long') < cutoff) &
                        (F.col('ingest_time').cast('long') < cutoff))
    events = events.join(cohort.select(*KEYS), KEYS, 'left_semi')
    submissions = submission.filter(F.col('submitted_time').cast('long') < cutoff)
    # Không sử dụng score vì không có thời gian công bố điểm.
    submissions = submissions.select('student_id', 'assignment_id', 'submitted_time')
    weekly = weekly_metrics(spark, events, cohort, assignment, submissions,
                            manifest, weeks=weeks, as_of=True)
    status = alert_status(weekly)

    # Xu hướng: trung bình ngày hoạt động tuần 4–6 trừ trung bình tuần 1–3.
    # Chỉ tính các tuần đã đăng ký; nếu thiếu hẳn một giai đoạn, trend = 0.
    df = status.groupBy(*KEYS).agg(
        F.sum('active_days').alias('total_active_days'),
        F.sum('total_events').alias('total_events'),
        F.sum('total_duration').alias('total_duration'),
        F.sum('assignment_due').alias('assignment_due'),
        F.sum('on_time_submissions').alias('on_time_submissions'),
        F.sum(F.when(F.col('active_days') == 0, 1).otherwise(0)).alias('inactive_weeks'),
        F.count('*').alias('enrolled_weeks'),
        F.avg(F.when(F.col('week') <= 3, F.col('active_days'))).alias('early_avg'),
        F.avg(F.when(F.col('week') >= 4, F.col('active_days'))).alias('late_avg'),
        F.max(F.when(F.col('alert_status') == 'ALERT', 1).otherwise(0)).alias('baseline_prediction'))

    # Không cộng resource_count theo tuần: một tài nguyên có thể xuất hiện nhiều tuần.
    resources = events.groupBy(*KEYS).agg(F.countDistinct('resource_id').alias('resource_count'))
    df = df.join(resources, KEYS, 'left').fillna(0, subset=['resource_count'])
    df = df.withColumn('weekly_activity_trend', F.coalesce(F.col('late_avg') - F.col('early_avg'), F.lit(0.0)))
    df = df.withColumn('on_time_rate', F.when(F.col('assignment_due') > 0,
                                              F.col('on_time_submissions') / F.col('assignment_due')))
    df = df.withColumn('no_assignment_due', (F.col('assignment_due') == 0).cast('int'))
    df = df.withColumn('prediction_cutoff', F.lit(cutoff).cast('timestamp'))
    return df.select(*KEYS, *FEATURES, 'on_time_submissions', 'baseline_prediction', 'prediction_cutoff')


def attach_labels(features, outcome):
    # Nối điểm cuối kỳ sau khi tạo X, chỉ sử dụng để tạo nhãn.
    labels = outcome.select(*KEYS, F.when(F.col('final_score') < 4, 1.0)
                            .when(F.col('final_score') >= 4, 0.0).alias('label'))
    return features.join(labels, KEYS, 'left')


def assign_split(df, seed, train_fraction=0.8):
    if not 0 < train_fraction < 1:
        raise ValueError('train_fraction phải thuộc (0, 1).')
    # Hash ổn định theo ID và seed, mọi lớp của một sinh viên cùng tập.
    bucket = F.pmod(F.xxhash64(F.col('student_id'), F.lit(int(seed))), F.lit(10000))
    return df.withColumn('split', F.when(bucket < int(train_fraction * 10000), 'train').otherwise('test'))
