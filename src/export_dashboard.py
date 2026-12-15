"""Đọc Serving L trên HDFS và xuất trọn bộ dữ liệu F05 dùng tại máy cục bộ."""
import json
from datetime import datetime, timezone
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from uuid import uuid4

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from dashboard.data import (ROOT, EXPORT_DIR, FILES, ACTIVITY, ALERTS, ALERT_TOTALS,
                            PREDICTIONS, read_bundle, read_table)
from src.analytics import WEEK
from src.feature_engineering import cutoff_epoch
from src.spark_session import create_spark, hdfs_base, load_config, load_manifest


def ratio(numerator, denominator):
    return F.when(F.col(denominator) > 0, F.col(numerator) / F.col(denominator))


def activity_metrics(weekly):
    # Mỗi nhóm được tính trực tiếp từ toàn bộ dòng sinh viên–lớp–tuần.
    active = F.col('active_days') > 0
    totals = weekly.cube('section_id', 'week').agg(
        F.countDistinct('student_id').alias('students'),
        F.countDistinct('section_id').alias('sections'),
        F.countDistinct(F.when(active, F.col('student_id'))).alias('active_students'),
        F.count('*').alias('enrolled_slots'),
        F.count(F.when(active, 1)).alias('active_slots'),
        F.avg('active_days').alias('avg_active_days'),
        *[F.sum(col).alias(col) for col in
          ('total_events', 'total_duration', 'assignment_due', 'on_time_submissions')])
    return (totals.withColumn('participation_rate', ratio('active_slots', 'enrolled_slots'))
            .withColumn('on_time_rate', ratio('on_time_submissions', 'assignment_due'))
            .select(*ACTIVITY))


def alert_metrics(alerts):
    return (alerts.cube('student_id', 'section_id', 'week').agg(
        F.count('*').alias('alerts'),
        F.countDistinct('student_id').alias('students'),
        F.countDistinct('student_id', 'section_id').alias('pairs')).select(*ALERT_TOTALS))


def write_parquet(frame, path):
    # Chỉ ghi các nhóm KPI và cột chi tiết đã chọn; không đưa bảng gốc về driver.
    directory = path.parent.parent / (path.stem + '.parts')
    frame.coalesce(1).write.parquet(directory.as_uri())
    part, = directory.glob('part-*.parquet')
    part.rename(path)
    return pq.ParquetFile(path).metadata.num_rows


def check_f02(reference, activity):
    # So sánh toàn bộ nhóm lớp–tuần với F02 Serving đã ghi.
    keys = ['section_id', 'week']
    expected = activity.dropna(subset=keys).rename(
        columns={'enrolled_slots': 'enrolled_students', 'active_slots': 'active_students',
                 'active_students': 'distinct_active_students'})
    columns = [col for col in reference.columns if col in expected.columns]
    actual = reference.select(*columns).toPandas()
    try:
        pd.testing.assert_frame_equal(
            actual.sort_values(keys).reset_index(drop=True),
            expected[columns].sort_values(keys).reset_index(drop=True),
            check_dtype=False, rtol=1e-10)
    except AssertionError as exc:
        raise ValueError('KPI lớp–tuần khác weekly_section_metrics của F02.') from exc


def check_csv(spark, source, path, keys):
    # Đối chiếu các bảng kết quả nhỏ với CSV thực nghiệm đã lưu.
    csv = read_table(path, FILES[path.name])
    actual = spark.read.parquet(source).select(*csv.columns).toPandas()
    try:
        pd.testing.assert_frame_equal(csv.sort_values(keys).reset_index(drop=True),
                                      actual.sort_values(keys).reset_index(drop=True),
                                      check_dtype=False, rtol=1e-10)
    except AssertionError as exc:
        raise ValueError(f'{path.name} khác kết quả HDFS {source}.') from exc
    return len(csv)


def export(spark, cfg, root=EXPORT_DIR):
    scale = 'L'
    base = hdfs_base(cfg, scale)
    serving = base + '/serving/'
    manifest = load_manifest(scale)
    remote = json.loads(spark.read.text(base + '/manifest.json', wholetext=True).first()['value'])
    if remote != manifest or not manifest['synthetic']:
        raise ValueError('Manifest HDFS và local phải khớp, đồng thời xác nhận dữ liệu mô phỏng.')
    start = datetime.fromisoformat(manifest['start_utc'])
    end = datetime.fromisoformat(manifest['end_utc_exclusive'])
    weeks = int((end - start).total_seconds()) // WEEK

    def read(name):
        return spark.read.parquet(serving + name)

    export_id = uuid4().hex
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix='.export-', dir=root) as staging:
        temp = Path(staging).resolve()
        folder = temp / export_id
        folder.mkdir()
        rows = {}

        # Chụp lại các CSV/metadata đã đo để Streamlit chỉ đọc một phiên xuất.
        sources = {
            'data_quality_metrics.csv': (ROOT / 'results/quality/L', 'data_quality_metrics', ['table']),
            'model_metrics.csv': (ROOT / 'results/ml/L', 'model_metrics', ['model']),
            'split_stats.csv': (ROOT / 'results/ml/L', 'model_split_stats', ['split', 'label']),
            'split_totals.csv': (ROOT / 'results/ml/L', 'model_split_totals', ['split']),
        }
        for filename, (parent, table, keys) in sources.items():
            path = folder / filename
            copyfile(parent / filename, path)
            rows[filename] = check_csv(spark, serving + table, path, keys)

        benchmark_path = folder / 'benchmark_summary.csv'
        copyfile(ROOT / 'results/benchmark_summary.csv', benchmark_path)
        benchmark = read_table(benchmark_path, FILES[benchmark_path.name])
        expected = {(s, fmt) for s in ('S', 'M', 'L') for fmt in ('csv', 'parquet')}
        if (len(benchmark) != len(expected) or set(zip(benchmark['scale'], benchmark['format'])) != expected
                or not benchmark['records'].eq(benchmark['scale'].map(cfg['scales'])).all()
                or not benchmark['repeats'].ge(3).all()):
            raise ValueError('Benchmark thiếu kết quả S/M/L hoặc sai số lượt/quy mô.')
        rows[benchmark_path.name] = len(benchmark)

        model_path = folder / 'model_config.json'
        copyfile(ROOT / 'results/ml/L/model_config.json', model_path)
        model = json.loads(model_path.read_text(encoding='utf-8'))
        remote_model = spark.read.text(base + '/models/model_config', wholetext=True).first()['value']
        cutoff = cutoff_epoch(manifest)
        if (model != json.loads(remote_model) or model['scale'] != scale or model['cutoff_week'] != 6
                or datetime.fromisoformat(model['cutoff_utc_exclusive']).timestamp() != cutoff):
            raise ValueError('Metadata hoặc cutoff ML không khớp.')

        weekly = read('weekly_student_metrics')
        alerts = read('student_alerts').select(*ALERTS)
        predictions = read('model_predictions')
        data = read('model_dataset')
        overlap = (data.filter("split = 'train'").select('student_id').distinct()
                   .join(data.filter("split = 'test'").select('student_id').distinct(), 'student_id').count())
        if overlap or overlap != model['train_test_student_overlap']:
            raise ValueError('Kiểm tra student_id overlap không khớp metadata ML.')

        prediction_stats = predictions.groupBy('split').agg(
            F.count('*').alias('rows'), F.count('label').alias('labeled_rows'),
            F.countDistinct('student_id').alias('students'),
            F.min(F.col('prediction_cutoff').cast('long')).alias('min_cutoff'),
            F.max(F.col('prediction_cutoff').cast('long')).alias('max_cutoff')).collect()
        split_totals = pd.read_csv(folder / 'split_totals.csv').set_index('split')
        if {row['split'] for row in prediction_stats} != {'train', 'test'}:
            raise ValueError('Thiếu phân tập dự báo Train/Test.')
        for row in prediction_stats:
            counts = [row[key] for key in ('students', 'rows', 'labeled_rows')]
            if counts != split_totals.loc[row['split']].tolist() or row['min_cutoff'] != cutoff or row['max_cutoff'] != cutoff:
                raise ValueError('Danh sách dự báo sai phân tập, số dòng hoặc cutoff.')
        model_metrics = pd.read_csv(folder / 'model_metrics.csv')
        if (set(model_metrics['model']) != {'Logistic Regression', 'Baseline F03'} or len(model_metrics) != 2
                or not model_metrics['test_rows'].eq(split_totals.loc['test', 'labeled_rows']).all()
                or not model_metrics[['tp', 'fp', 'tn', 'fn']].sum(axis=1).eq(model_metrics['test_rows']).all()):
            raise ValueError('Kết quả đánh giá ML không khớp tập Test có nhãn.')

        for name, frame in (
            ('activity.parquet', activity_metrics(weekly)),
            ('alerts.parquet', alerts),
            ('alert_totals.parquet', alert_metrics(alerts)),
            ('predictions.parquet', predictions.select(*PREDICTIONS)),
        ):
            rows[name] = write_parquet(frame, folder / name)

        files = {name: {'bytes': (folder / name).stat().st_size, 'rows': count}
                 for name, count in rows.items()}
        files['model_config.json'] = {'bytes': model_path.stat().st_size}
        metadata = {
            'export_id': export_id, 'scale': scale, 'source': serving,
            'exported_at_utc': datetime.now(timezone.utc).isoformat(),
            'timezone': manifest['config']['display_timezone'], 'start_utc': start.isoformat(),
            'end_utc_exclusive': end.isoformat(), 'weeks': weeks, 'files': files,
        }
        tables, _ = read_bundle(folder, metadata)
        kpi = tables['activity.parquet']
        check_f02(read('weekly_section_metrics'), kpi)
        quality = tables['data_quality_metrics.csv'].set_index('table').loc['lms']
        overall, = kpi.loc[kpi['week'].isna() & kpi['section_id'].isna()].to_dict('records')
        weekly_total = kpi.loc[kpi['week'].notna() & kpi['section_id'].isna()]
        if (set(weekly_total['week']) != set(range(1, weeks + 1)) or
                overall['students'] != manifest['students'] or
                overall['sections'] != manifest['sections'] or
                overall['total_events'] != quality['clean'] or quality['raw'] != manifest['n'] or
                quality['raw'] != quality['clean'] + quality['invalid'] + quality['duplicate']):
            raise ValueError('KPI tổng quan không khớp dữ liệu F01/F02 hoặc lịch học.')
        alert_totals = tables['alert_totals.parquet']
        total = alert_totals.loc[alert_totals[['student_id', 'section_id', 'week']].isna().all(axis=1)]
        if total['alerts'].sum() != rows['alerts.parquet'] or rows['predictions.parquet'] != split_totals['rows'].sum():
            raise ValueError('Thiếu dòng trong danh sách cảnh báo hoặc dự báo.')

        # Công bố nguyên tử. Export lỗi giữ nguyên con trỏ đang phục vụ.
        (folder / 'manifest.json').write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding='utf-8')
        pointer = temp / 'current'
        pointer.write_text(export_id + '\n', encoding='utf-8')
        folder.rename(root / export_id)
        pointer.replace(root / 'current')
        print(f'PASS F05 Export L: {serving} → {root / export_id}')
        print(f"Đối soát F01/F02: {quality['raw']:,} đầu vào, {overall['total_events']:,} hợp lệ. "
              f"F03: {rows['alerts.parquet']:,} lượt. ML overlap: {overlap}.")
        for name, info in files.items():
            count = f"{info['rows']} dòng, " if 'rows' in info else ''
            print(f"{name}: {count}{info['bytes']:,} bytes")


def main():
    cfg = load_config()
    spark = create_spark(cfg, 'Project27_F05_Export_L')
    spark.sparkContext.setLogLevel('WARN')
    try:
        export(spark, cfg)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
