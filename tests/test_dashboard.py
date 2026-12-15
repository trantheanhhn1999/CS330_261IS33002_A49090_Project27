"""Kiểm tra hợp đồng dữ liệu, KPI Spark và giao diện F05."""
import json
import os
from uuid import uuid4

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.data import (EXPORT_DIR, FILES, ROOT, current_bundle, filter_details,
                            read_bundle, read_table, select_scope)
from src.export_dashboard import activity_metrics, alert_metrics


def test_activity_kpis(spark):
    rows = [(1, 10, 1, 3, 4, 120, 2, 1), (2, 10, 1, 0, 0, 0, 1, 0),
            (1, 10, 2, 1, 1, 30, 0, 0), (1, 20, 2, 0, 0, 0, 0, 0)]
    weekly = spark.createDataFrame(rows, 'student_id int, section_id int, week int, active_days long, '
                                   'total_events long, total_duration long, assignment_due long, on_time_submissions long')
    values = {(r.section_id, r.week): r for r in activity_metrics(weekly).collect()}
    whole = values[(None, None)]
    assert (whole.students, whole.active_students, whole.enrolled_slots) == (2, 1, 4)
    assert whole.participation_rate == 2 / 4
    assert whole.avg_active_days == 1
    assert whole.on_time_rate == pytest.approx(1 / 3)
    assert whole.total_events == 5 and whole.total_duration == 150
    assert values[(10, 1)].on_time_rate == pytest.approx(1 / 3)
    assert values[(None, 2)].on_time_rate is None


def test_alert_kpis(spark):
    alerts = spark.createDataFrame([(1, 10, 2), (1, 10, 3), (1, 20, 3), (2, 10, 3)],
                                   'student_id int, section_id int, week int')
    grouped = {(r.student_id, r.section_id, r.week): (r.alerts, r.students, r.pairs)
               for r in alert_metrics(alerts).collect()}
    assert grouped[None, None, None] == (4, 2, 3)
    assert grouped[1, None, None] == (3, 1, 2)
    assert grouped[None, 10, 3] == (2, 2, 2)


def test_filter_scope():
    frame = pd.DataFrame({'section_id': [10, 10, 10, 20], 'week': [1, 2, 2, 2],
                          'student_id': [1, 1, 2, 1]})
    assert filter_details(frame, section_id=10, week=2, student_id=1).index.tolist() == [1]
    assert len(filter_details(frame, section_id=None, week=2)) == 3
    summary = pd.DataFrame({'section_id': [None, 10], 'week': [2, 2]})
    assert select_scope(summary, section_id=None, week=2).index.tolist() == [0]


def test_missing_or_invalid_file(tmp_path):
    path = tmp_path / 'sample.csv'
    with pytest.raises(FileNotFoundError):
        read_table(path, ['week'])
    path.write_text('other\n1\n')
    with pytest.raises(ValueError, match='thiếu cột week'):
        read_table(path, ['week'])


def test_snapshot_selection(tmp_path):
    def make_bundle():
        name = uuid4().hex
        folder = tmp_path / name
        folder.mkdir()
        files = {}
        for filename in [*FILES, 'model_config.json']:
            (folder / filename).write_text('1')
            files[filename] = {'bytes': 1}
        manifest = {'export_id': name, 'files': files}
        (folder / 'manifest.json').write_text(json.dumps(manifest))
        return folder

    current = tmp_path / 'current'
    first = make_bundle()
    current.write_text(first.name)
    second = make_bundle()
    # Phiên xuất chưa công bố không tham gia đọc dữ liệu.
    assert current_bundle(tmp_path)[0] == first
    current.write_text(second.name)
    assert current_bundle(tmp_path)[0] == second
    (second / 'model_config.json').unlink()
    with pytest.raises(FileNotFoundError):
        current_bundle(tmp_path)


def test_app_missing_export(tmp_path, monkeypatch):
    monkeypatch.setattr('dashboard.data.EXPORT_DIR', tmp_path)
    app = AppTest.from_file(str(ROOT / 'dashboard/app.py')).run()
    assert not app.exception
    assert 'bị thiếu hoặc không hợp lệ' in app.error[0].value


@pytest.mark.skipif(os.environ.get('PROJECT27_TEST_DASHBOARD_L') != '1',
                    reason='Bật PROJECT27_TEST_DASHBOARD_L=1 sau khi Export L.')
def test_exported_l_bundle():
    folder, manifest, _ = current_bundle(EXPORT_DIR)
    tables, model = read_bundle(folder, manifest)
    quality = tables['data_quality_metrics.csv'].set_index('table').loc['lms']
    activity = tables['activity.parquet']
    overall = select_scope(activity, section_id=None, week=None).iloc[0]
    weekly = select_scope(activity, section_id=None).dropna(subset=['week'])
    assert list(sorted(weekly['week'])) == list(range(1, manifest['weeks'] + 1))
    assert overall['total_events'] == weekly['total_events'].sum() == quality['clean']
    assert overall['participation_rate'] == pytest.approx(weekly['active_slots'].sum() / weekly['enrolled_slots'].sum())
    assert activity.loc[activity['assignment_due'].eq(0), 'on_time_rate'].isna().all()
    for name, source in [('model_metrics.csv', ROOT / 'results/ml/L'), ('benchmark_summary.csv', ROOT / 'results')]:
        pd.testing.assert_frame_equal(tables[name], pd.read_csv(source / name))
    alerts = tables['alerts.parquet']
    scope = select_scope(tables['alert_totals.parquet'], student_id=None, section_id=None, week=None).iloc[0]
    assert (scope['alerts'], scope['students'], scope['pairs']) == (
        len(alerts), alerts['student_id'].nunique(), len(alerts[['student_id', 'section_id']].drop_duplicates()))
    predictions = tables['predictions.parquet']
    assert predictions.groupby('student_id')['split'].nunique().max() == 1
    assert model['train_test_student_overlap'] == 0
    assert set(predictions['split']) == {'train', 'test'}


@pytest.mark.skipif(os.environ.get('PROJECT27_TEST_DASHBOARD_L') != '1',
                    reason='Bật PROJECT27_TEST_DASHBOARD_L=1 sau khi Export L.')
def test_app_five_pages_and_filters():
    app = AppTest.from_file(str(ROOT / 'dashboard/app.py'), default_timeout=15).run()
    assert not app.exception and not app.error
    assert app.metric[2].label == 'Sự kiện LMS đầu vào'
    assert len(app.get('plotly_chart')) == 1

    app.radio(key='page').set_value('Hoạt động học tập').run()
    assert not app.exception and not app.error
    app.selectbox(key='activity_section').set_value(1)
    app.selectbox(key='activity_week').set_value(2).run()
    assert not app.exception and not app.error
    assert app.dataframe[0].value['Tuần'].tolist() == [2]
    assert len(app.get('plotly_chart')) == 1

    folder, manifest, _ = current_bundle(EXPORT_DIR)
    tables, _ = read_bundle(folder, manifest)
    alert = tables['alerts.parquet'].iloc[0]
    app.radio(key='page').set_value('Cảnh báo sớm').run()
    assert not app.exception and not app.error
    app.selectbox(key='alert_section').set_value(int(alert.section_id))
    app.selectbox(key='alert_week').set_value(int(alert.week))
    app.text_input(key='alert_student').set_value(str(int(alert.student_id))).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == '1'
    assert app.dataframe[0].value['Mã sinh viên'].tolist() == [alert.student_id]

    app.radio(key='page').set_value('Machine Learning').run()
    assert not app.exception and not app.error
    assert len(app.get('plotly_chart')) == 1
    app.selectbox(key='ml_split').set_value('train').run()
    assert not app.exception and not app.error
    assert set(app.dataframe[-1].value['Tập']) == {'train'}

    app.radio(key='page').set_value('Benchmark').run()
    assert not app.exception and not app.error
    assert len(app.get('plotly_chart')) == 4
    assert len(app.dataframe[0].value) == 6
