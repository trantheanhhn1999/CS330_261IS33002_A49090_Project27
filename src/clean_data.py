"""F01: kiểm tra dữ liệu, khử trùng và ghi Clean/Quarantine trên HDFS."""
import argparse
import csv
import json
from pyspark import StorageLevel
from pyspark.sql import functions as F, Window
from src.schemas import SCHEMAS, KEYS, read_raw, normalize
from src.spark_session import ROOT, TABLES, load_config, load_manifest, hdfs_base, create_spark


def required_missing(table):
    missing = F.lit(False)
    for col in SCHEMAS[table]:
        if col not in ('withdraw_time', 'duration_sec'):
            missing = missing | F.col(col).isNull()
    return missing


def active_enrollment(time_col):
    # Khoảng đăng ký [enroll_time, withdraw_time).
    return (F.col('enroll_time').isNotNull() & (F.col(time_col) >= F.col('enroll_time')) &
            (F.col('withdraw_time').isNull() | (F.col(time_col) < F.col('withdraw_time'))))


def mark_errors(df, table, refs, manifest):
    start = F.to_timestamp(F.lit(manifest['start_utc']))
    end = F.to_timestamp(F.lit(manifest['end_utc_exclusive']))
    bad_key = F.lit(False)
    for col in SCHEMAS[table]:
        if col.endswith('_id'):
            bad_key = bad_key | (F.col(col) <= 0)
    reason = (F.when(F.col('_parse_error'), 'malformed_csv')
              .when(required_missing(table), 'missing_required_field')
              .when(bad_key, 'invalid_key'))

    if table == 'enrollment':
        reason = reason.when(F.col('_bad_optional'), 'invalid_timestamp')
        reason = reason.when(F.col('enroll_time') >= end, 'invalid_timestamp')
        reason = reason.when(F.col('withdraw_time') <= F.col('enroll_time'), 'invalid_timestamp')
    elif table == 'assignment':
        sections = refs['enrollment'].select('section_id').distinct().withColumn('_exists', F.lit(True))
        df = df.join(sections, 'section_id', 'left')
        reason = reason.when(F.col('_exists').isNull(), 'invalid_foreign_key')
        reason = reason.when((F.col('due_time') < start) | (F.col('due_time') >= end), 'invalid_timestamp')
    elif table == 'submission':
        df = df.join(refs['assignment'].select('assignment_id', 'section_id'), 'assignment_id', 'left')
        df = df.join(refs['enrollment'], ['student_id', 'section_id'], 'left')
        reason = reason.when(F.col('section_id').isNull(), 'invalid_foreign_key')
        reason = reason.when(~active_enrollment('submitted_time'), 'invalid_enrollment')
        reason = reason.when((F.col('submitted_time') < start) | (F.col('submitted_time') >= end), 'invalid_timestamp')
        reason = reason.when(F.isnan('score') | ~F.col('score').between(0, 10), 'invalid_score')
    elif table == 'outcome':
        df = df.join(refs['enrollment'].select('student_id', 'section_id', 'enroll_time'),
                     ['student_id', 'section_id'], 'left')
        reason = reason.when(F.col('enroll_time').isNull(), 'invalid_enrollment')
        reason = reason.when(F.isnan('final_score') | ~F.col('final_score').between(0, 10), 'invalid_score')
    else:
        df = df.join(refs['enrollment'], ['student_id', 'section_id'], 'left')
        reason = reason.when(F.col('duration_sec').isNull() | (F.col('duration_sec') < 0), 'invalid_duration')
        reason = reason.when((F.col('event_time') < start) | (F.col('event_time') >= end) |
                             (F.col('ingest_time') < F.col('event_time')), 'invalid_timestamp')
        reason = reason.when(~active_enrollment('event_time'), 'invalid_enrollment')
        reason = reason.when(F.length(F.col('event_type')) == 0, 'missing_required_field')
    df = df.withColumn('reason', reason.otherwise(F.lit(None).cast('string')))
    return df.select(*SCHEMAS[table], '_raw_record', 'reason')


def classify(df, table, refs, manifest):
    df = mark_errors(df, table, refs, manifest)
    # Chỉ so trùng trong nhóm hợp lệ; _row_id không phải nội dung nghiệp vụ.
    payload = [c for c in SCHEMAS[table] if c != '_row_id']
    text = F.to_json(F.struct(*payload), options={'ignoreNullFields': 'false'})
    df = df.withColumn('_payload', F.when(F.col('reason').isNull(), F.sha2(text, 256)))
    group = Window.partitionBy(*KEYS[table])
    order_cols = [F.col('reason').isNotNull().cast('int')]
    if table == 'lms':
        order_cols.append(F.col('_row_id'))
    else:
        order_cols.append(F.col('_payload'))
    ordered = group.orderBy(*order_cols)
    df = (df.withColumn('_first_payload', F.min('_payload').over(group))
          .withColumn('_last_payload', F.max('_payload').over(group))
          .withColumn('_rank', F.row_number().over(ordered)))
    conflict = F.col('_first_payload') != F.col('_last_payload')
    df = df.withColumn('reason', F.when(F.col('reason').isNotNull(), F.col('reason'))
                       .when(conflict, 'duplicate_conflict')
                       .when(F.col('_rank') > 1, 'duplicate'))
    df = df.withColumn('status', F.when(F.col('reason').isNull(), 'clean')
                       .when(F.col('reason') == 'duplicate', 'duplicate').otherwise('invalid'))
    if table == 'lms':
        delay = F.col('ingest_time').cast('long') - F.col('event_time').cast('long')
        df = df.withColumn('is_late', (delay >= manifest['late_delay_seconds']['min']) &
                           (F.col('status') == 'clean'))
    else:
        df = df.withColumn('is_late', F.lit(False))
    return df.drop('_payload', '_first_payload', '_last_payload', '_rank')


def save_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def clean_table(spark, base, table, refs, manifest):
    raw = read_raw(spark, base + '/raw/' + table, table)
    raw_count = raw.count()
    if raw_count != manifest['rows'][table]:
        raise RuntimeError(f'Số dòng Raw {table} khác manifest: {raw_count}')
    df = classify(normalize(raw, table), table, refs, manifest).persist(StorageLevel.DISK_ONLY)
    try:
        counts = {r['status']: r['count'] for r in df.groupBy('status').count().collect()}
        stats = {'table': table, 'raw': raw_count, 'clean': counts.get('clean', 0),
                 'invalid': counts.get('invalid', 0), 'duplicate': counts.get('duplicate', 0),
                 'late_valid': df.filter('is_late').count() if table == 'lms' else 0}
        if sum(counts.values()) != stats['raw']:
            raise RuntimeError(f'Số dòng {table} khác manifest: {counts}')
        cols = list(SCHEMAS[table])
        if table == 'lms':
            cols.append('is_late')
        df.filter("status = 'clean'").select(*cols).write.mode('overwrite').parquet(base + '/clean/' + table)
        for status in ('invalid', 'duplicate'):
            (df.filter(F.col('status') == status).drop('is_late')
             .write.mode('overwrite').parquet(base + '/quarantine/' + status + '/' + table))
        print(stats, flush=True)
        return stats
    finally:
        df.unpersist()


def compare_ground_truth(spark, base):
    # Chỉ đối chiếu sau khi đã ghi kết quả, không dùng nhãn để làm sạch.
    truth = (spark.read.option('header', True)
             .schema('_row_id long, event_id long, issue_type string')
             .csv(base + '/ground_truth/lms_issues'))
    invalid = spark.read.parquet(base + '/quarantine/invalid/lms').select('_row_id', 'event_id', F.col('reason').alias('issue_type'))
    dup = spark.read.parquet(base + '/quarantine/duplicate/lms').select('_row_id', 'event_id', F.col('reason').alias('issue_type'))
    late = (spark.read.parquet(base + '/clean/lms').filter('is_late')
            .select('_row_id', 'event_id', F.lit('late').alias('issue_type')))
    actual = invalid.unionByName(dup).unionByName(late).withColumn('found', F.lit(1))
    joined = truth.withColumn('expected', F.lit(1)).join(actual, ['_row_id', 'event_id', 'issue_type'], 'full')
    return (joined.groupBy('issue_type').agg(
        F.sum(F.coalesce('expected', F.lit(0))).alias('expected'),
        F.sum(F.coalesce('found', F.lit(0))).alias('detected'),
        F.sum(F.when(F.col('expected').isNotNull() & F.col('found').isNotNull(), 1).otherwise(0)).alias('matched'))
        .withColumn('false_positive', F.col('detected') - F.col('matched'))
        .withColumn('false_negative', F.col('expected') - F.col('matched')))


def run_clean(spark, cfg, scale, manifest):
    base = hdfs_base(cfg, scale)
    # Manifest tại Raw phải khớp với dữ liệu local trước khi xử lý.
    remote = json.loads(spark.read.text(base + '/manifest.json', wholetext=True).first()['value'])
    if remote != manifest:
        raise RuntimeError('Manifest HDFS khác manifest local.')
    refs, stats = {}, []
    for table in TABLES:
        stats.append(clean_table(spark, base, table, refs, manifest))
        if table in ('enrollment', 'assignment'):
            refs[table] = spark.read.parquet(base + '/clean/' + table)
    spark.createDataFrame(stats).write.mode('overwrite').parquet(base + '/serving/data_quality_metrics')
    result_dir = ROOT / 'results' / 'quality' / scale
    save_csv(stats, result_dir / 'data_quality_metrics.csv')
    comparison = compare_ground_truth(spark, base)
    comparison.write.mode('overwrite').parquet(base + '/serving/ground_truth_comparison')
    rows = [r.asDict() for r in comparison.orderBy('issue_type').collect()]
    if rows:
        save_csv(rows, result_dir / 'ground_truth_comparison.csv')
    comparison.show(truncate=False)
    if any(r['false_positive'] or r['false_negative'] for r in rows):
        raise RuntimeError('F01 không khớp ground truth. Kiểm tra bảng đối chiếu.')
    lms = stats[-1]
    if lms['clean'] != manifest['expected_clean_lms']:
        raise RuntimeError('Số LMS Clean không khớp kỳ vọng Generator.')
    print('PASS F01:', scale, lms)


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    spark = create_spark(cfg, 'Project27_F01_' + args.scale)
    try:
        run_clean(spark, cfg, args.scale, load_manifest(args.scale))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
