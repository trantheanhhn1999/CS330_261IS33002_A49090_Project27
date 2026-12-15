"""Kiểm thử F04 bằng dữ liệu nhỏ có đáp án tính tay."""
import math
from pyspark.sql import functions as F
from src.feature_engineering import FEATURES, build_features, attach_labels, assign_split
from src.train_model import fit_model
from src.evaluate_model import evaluate
from pyspark.ml.functions import vector_to_array

MANIFEST = {'start_utc': '2026-09-06T17:00:00Z',
            'config': {'display_timezone': 'Asia/Ho_Chi_Minh'}}


def timestamps(df, *columns):
    for c in columns:
        df = df.withColumn(c, F.to_timestamp(c))
    return df


def test_features_cutoff(spark):
    start = '2026-09-06T17:00:00Z'
    cutoff = '2026-10-18T17:00:00Z'
    enrollment = timestamps(spark.createDataFrame([
        (1, 1, start, '2026-11-01T17:00:00Z'), (2, 1, start, None),
        (3, 1, start, '2026-10-01T17:00:00Z'), (4, 1, cutoff, None)],
        'student_id int, section_id int, enroll_time string, withdraw_time string'),
        'enroll_time', 'withdraw_time')
    lms = timestamps(spark.createDataFrame([
        (1, 1, '2026-09-07T10:00:00Z', '2026-09-07T10:00:01Z', 101, 30),
        (1, 1, '2026-09-14T10:00:00Z', '2026-09-14T10:00:01Z', 101, 60),
        (1, 1, '2026-10-18T16:59:00Z', cutoff, 102, 100),
        (1, 1, cutoff, cutoff, 103, 200)],
        'student_id int, section_id int, event_time string, ingest_time string, resource_id long, duration_sec int'),
        'event_time', 'ingest_time')
    assignment = timestamps(spark.createDataFrame([
        (1, 11, '2026-09-10T12:00:00Z'), (1, 12, '2026-09-17T12:00:00Z'),
        (1, 13, cutoff)], 'section_id int, assignment_id long, due_time string'), 'due_time')
    submission = timestamps(spark.createDataFrame([
        (1, 11, '2026-09-11T12:00:00Z', 8.0), (1, 12, cutoff, 9.0)],
        'student_id int, assignment_id long, submitted_time string, score double'), 'submitted_time')
    df = build_features(spark, lms, enrollment, assignment, submission, MANIFEST)
    rows = {r['student_id']: r for r in df.collect()}
    # Sinh viên rút sau cutoff vẫn có feature, rút trước cutoff hoặc đăng ký sau thì không.
    assert set(rows) == {1, 2}
    r = rows[1]
    assert (r['total_active_days'], r['total_events'], r['total_duration'], r['resource_count']) == (2, 2, 90, 1)
    assert (r['assignment_due'], r['on_time_submissions'], r['on_time_rate']) == (2, 0, 0.0)
    assert (r['inactive_weeks'], r['enrolled_weeks'], r['baseline_prediction']) == (4, 6, 1)
    assert math.isclose(r['weekly_activity_trend'], -2/3)
    assert rows[2]['total_events'] == 0
    assert 'score' not in df.columns and 'final_score' not in df.columns and 'label' not in df.columns


def test_labels(spark):
    features = spark.createDataFrame([(1, 1), (2, 1), (3, 1)], 'student_id int, section_id int')
    outcome = spark.createDataFrame([(1, 1, 3.99), (2, 1, 4.0)],
                                    'student_id int, section_id int, final_score double')
    df = attach_labels(features, outcome)
    assert {r.student_id: r.label for r in df.collect()} == {1: 1.0, 2: 0.0, 3: None}
    assert 'final_score' not in df.columns
    assert not set(FEATURES) & {'final_score', 'label', 'student_id', 'section_id', 'score'}


def test_student_split(spark):
    df = spark.createDataFrame([(i, c) for i in range(1, 101) for c in (1, 2)],
                               'student_id int, section_id int')
    data = assign_split(df, 42)
    assert data.groupBy('student_id').agg(F.countDistinct('split').alias('n')).filter('n != 1').count() == 0
    assert data.select('split').distinct().count() == 2
    assert data.exceptAll(assign_split(df, 42)).count() == 0


def test_metrics(spark):
    df = spark.createDataFrame([(1.0, 1, 0.9), (1.0, 0, 0.4), (0.0, 1, 0.8),
                                (0.0, 0, 0.1), (0.0, 0, 0.2)],
                               'label double, prediction int, risk_score double')
    m = evaluate(df, 'Logistic Regression', 'prediction', 'risk_score')
    assert (m['tp'], m['fp'], m['tn'], m['fn']) == (1, 1, 2, 1)
    assert m['precision'] == m['recall'] == m['f1'] == 0.5
    assert m['accuracy'] == 0.6
    assert 0 <= m['pr_auc'] <= 1 and 0 <= m['roc_auc'] <= 1


def test_fit_model(spark):
    rows = []
    for i in range(40):
        label = float(i % 2)
        rate = None if i == 0 else float(1 - label)
        rows.append((float(i % 8), float(i + 1), float(i * 10), float(i % 5),
                     4.0, rate, float(i % 3), 0.0, 6.0, float(i == 0), label))
    schema = ', '.join(c + ' double' for c in FEATURES + ['label'])
    train = spark.createDataFrame(rows, schema)
    model = fit_model(train, 0.5)
    # Kiểm tra cả bản ghi có feature null đi qua imputer đã fit.
    pred = model.transform(train).withColumn('risk_score', vector_to_array('probability')[1])
    assert pred.count() == 40
    assert pred.filter('risk_score IS NULL OR isnan(risk_score) OR risk_score < 0 OR risk_score > 1').count() == 0
    assert pred.filter('prediction NOT IN (0, 1)').count() == 0
