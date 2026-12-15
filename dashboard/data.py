"""Hợp đồng dữ liệu giữa Spark Export và Streamlit."""
import json
from pathlib import Path
from uuid import UUID

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
EXPORT_DIR = ROOT / 'results/dashboard_data'
ACTIVITY = ['section_id', 'week', 'students', 'sections', 'active_students', 'enrolled_slots',
            'active_slots', 'avg_active_days', 'total_events', 'total_duration',
            'assignment_due', 'on_time_submissions', 'participation_rate', 'on_time_rate']
ALERTS = ['student_id', 'section_id', 'week', 'active_days', 'on_time_rate']
ALERT_TOTALS = ['student_id', 'section_id', 'week', 'alerts', 'students', 'pairs']
PREDICTIONS = ['student_id', 'section_id', 'split', 'label', 'prediction',
               'risk_score', 'baseline_prediction', 'baseline_score']
QUALITY = ['table', 'raw', 'clean', 'invalid', 'duplicate', 'late_valid']
METRICS = ['model', 'test_rows', 'precision', 'recall', 'f1', 'pr_auc', 'roc_auc',
           'accuracy', 'tp', 'fp', 'tn', 'fn', 'score_type']
BENCHMARK = ['scale', 'format', 'records', 'storage_bytes', 'input_files', 'input_partitions',
             'output_equal', 'repeats', 'median_runtime_sec', 'median_records_per_sec',
             'speedup_vs_csv', 'platform', 'cpu_model', 'ram_gib', 'visible_cpu_threads',
             'spark_version', 'python_version', 'spark_master', 'driver_memory',
             'shuffle_partitions', 'aqe_enabled', 'parquet_codec', 'cache_policy', 'spark_startup_sec']

FILES = {
    'activity.parquet': ACTIVITY,
    'alerts.parquet': ALERTS,
    'alert_totals.parquet': ALERT_TOTALS,
    'predictions.parquet': PREDICTIONS,
    'data_quality_metrics.csv': QUALITY,
    'model_metrics.csv': METRICS,
    'split_stats.csv': ['split', 'label', 'rows', 'students'],
    'split_totals.csv': ['split', 'students', 'rows', 'labeled_rows'],
    'benchmark_summary.csv': BENCHMARK,
}


def read_table(path, columns):
    frame = pd.read_parquet(path) if path.suffix == '.parquet' else pd.read_csv(path)
    missing = set(columns) - set(frame.columns)
    if missing:
        raise ValueError(f'{path.name} thiếu cột {", ".join(sorted(missing))}')
    return frame


def read_bundle(folder, manifest):
    tables = {}
    for filename, columns in FILES.items():
        frame = read_table(folder / filename, columns)
        if len(frame) != manifest['files'][filename]['rows']:
            raise ValueError(f'{filename} có số dòng khác manifest.')
        tables[filename] = frame
    model = json.loads((folder / 'model_config.json').read_text(encoding='utf-8'))
    for key in ('cutoff_utc_exclusive', 'cutoff_week', 'threshold', 'train_test_student_overlap'):
        if key not in model:
            raise ValueError(f'model_config.json thiếu khóa {key}.')
    return tables, model


def current_bundle(root):
    # Đọc con trỏ một lần để các trang dùng chung một bộ dữ liệu.
    export_id = (root / 'current').read_text(encoding='utf-8').strip()
    if UUID(export_id).hex != export_id:
        raise ValueError('Mã phiên xuất không hợp lệ.')
    folder = root / export_id
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    if manifest['export_id'] != export_id or set(manifest['files']) != set(FILES) | {'model_config.json'}:
        raise ValueError('Manifest xuất thiếu file hoặc sai mã phiên.')
    signature = []
    for filename, info in manifest['files'].items():
        stat = (folder / filename).stat()
        if stat.st_size != info['bytes']:
            raise ValueError(f'{filename} có dung lượng khác manifest.')
        signature.append((filename, stat.st_mtime_ns, stat.st_size))
    return folder, manifest, tuple(signature)


def select_scope(frame, **filters):
    """None là nhóm tổng hợp; bảng chi tiết chỉ lọc các giá trị đã chọn."""
    for column, value in filters.items():
        mask = frame[column].isna() if value is None else frame[column].eq(value)
        frame = frame.loc[mask]
    return frame


def filter_details(frame, **filters):
    return select_scope(frame, **{key: value for key, value in filters.items() if value is not None})
