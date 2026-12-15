"""Kiểm tra Generator trên dữ liệu nhỏ, độc lập với Spark F01."""

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from generator.generate_data import generate


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope='module')
def sample(tmp_path_factory):
    cfg = json.loads((ROOT / 'configs/config.json').read_text(encoding='utf-8'))
    root = tmp_path_factory.mktemp('generator')
    out = root / 'first'
    manifest = generate(cfg, 42, 10000, cfg['start'], cfg['end'], 1000, out, 'DEV')
    return cfg, root, out, manifest


def read_table(out, name):
    return pd.concat([pd.read_csv(p) for p in sorted((out / name).glob('*.csv'))], ignore_index=True)


def test_counts_and_manifest(sample):
    cfg, root, out, manifest = sample
    lms = read_table(out, 'raw/lms')
    truth = read_table(out, 'ground_truth/lms_issues')
    assert len(lms) == 10000
    assert lms['_row_id'].is_unique
    assert lms['event_id'].nunique() == 9900
    assert len(truth) == 500
    assert truth['_row_id'].is_unique
    assert truth['issue_type'].value_counts().to_dict() == {
        'duplicate': 100, 'invalid_duration': 100, 'late': 200, 'invalid_enrollment': 100}
    assert manifest['expected_clean_lms'] == 9700
    assert manifest['file_count'] == len(list(out.rglob('*.csv')))
    for info in manifest['files']:
        path = out / info['path']
        assert path.stat().st_size == info['bytes']
        assert hashlib.sha256(path.read_bytes()).hexdigest() == info['sha256']


def test_lms_issues_and_enrollment(sample):
    cfg, root, out, manifest = sample
    lms = read_table(out, 'raw/lms').sort_values('_row_id')
    truth = read_table(out, 'ground_truth/lms_issues')
    truth = truth.set_index('_row_id')['issue_type']
    enrollment = read_table(out, 'raw/enrollment')
    for col in ['event_time', 'ingest_time']:
        lms[col] = pd.to_datetime(lms[col], utc=True)
    for col in ['enroll_time', 'withdraw_time']:
        enrollment[col] = pd.to_datetime(enrollment[col], utc=True)

    # Phát hiện từng loại lỗi từ dữ liệu thật, sau đó so sánh với ground truth.
    dup = lms.duplicated('event_id')
    bad_duration = lms['duration_sec'].isna() | (lms['duration_sec'] < 0)
    late = (lms['ingest_time'] - lms['event_time']).dt.total_seconds() >= cfg['late_delay_seconds']['min']
    joined = lms.merge(enrollment, on=['student_id', 'section_id'], how='left', validate='many_to_one')
    bad_enroll = (joined['enroll_time'].isna() | (joined['event_time'] < joined['enroll_time']) |
                  (joined['withdraw_time'].notna() & (joined['event_time'] >= joined['withdraw_time'])))
    found = {'duplicate': lms.loc[dup, '_row_id'],
             'invalid_duration': lms.loc[bad_duration, '_row_id'],
             'late': lms.loc[late, '_row_id'],
             'invalid_enrollment': joined.loc[bad_enroll, '_row_id']}
    for issue, ids in found.items():
        assert set(ids) == set(truth[truth == issue].index)
    assert len(set().union(*(set(ids) for ids in found.values()))) == sum(map(len, found.values()))
    assert len(lms) - len(found['duplicate']) - len(found['invalid_duration']) - len(found['invalid_enrollment']) == 9700
    assert lms['event_time'].between(pd.Timestamp(manifest['start_utc']), pd.Timestamp(manifest['end_utc_exclusive']), inclusive='left').all()
    assert (lms['ingest_time'] >= lms['event_time']).all()
    assert lms['duration_sec'].isna().any() and (lms['duration_sec'] < 0).any()
    # Bản sao phải giống bản gốc ở toàn bộ trường nghiệp vụ.
    cols = [c for c in lms.columns if c != '_row_id']
    originals = lms.loc[~dup, cols].set_index('event_id')
    copies = lms.loc[dup, cols].set_index('event_id')
    pd.testing.assert_frame_equal(copies, originals.loc[copies.index])


def test_academic_tables(sample):
    cfg, root, out, manifest = sample
    enroll = read_table(out, 'raw/enrollment')
    task = read_table(out, 'raw/assignment')
    sub = read_table(out, 'raw/submission')
    outcome = read_table(out, 'raw/outcome')
    labels = pd.read_csv(out / 'ground_truth/labels.csv')
    assert len(enroll) == 1200 and enroll['student_id'].nunique() == 300
    assert enroll['section_id'].nunique() == 30
    assert not enroll.duplicated(['student_id', 'section_id']).any()
    assert len(task) == 300 and task['assignment_id'].is_unique
    assert not sub.duplicated(['student_id', 'assignment_id']).any()
    assert not outcome.duplicated(['student_id', 'section_id']).any()
    assert sub['score'].between(0, 10).all() and outcome['final_score'].between(0, 10).all()
    joined = sub.merge(task, on='assignment_id', how='left', validate='many_to_one')
    joined = joined.merge(enroll, on=['student_id', 'section_id'], how='left', validate='many_to_one')
    for col in ['submitted_time', 'due_time', 'enroll_time', 'withdraw_time']:
        joined[col] = pd.to_datetime(joined[col], utc=True)
    assert joined['enroll_time'].notna().all()
    assert (joined['submitted_time'] >= joined['enroll_time']).all()
    assert (joined['withdraw_time'].isna() | (joined['submitted_time'] < joined['withdraw_time'])).all()
    assert (joined['submitted_time'] <= joined['due_time']).any()
    assert (joined['submitted_time'] > joined['due_time']).any()
    assert len(sub) < len(enroll) * 10
    result = outcome.merge(enroll, on=['student_id', 'section_id'], how='left', validate='one_to_one')
    assert result['enroll_time'].notna().all() and result['withdraw_time'].isna().all()
    result = outcome.merge(labels, on=['student_id', 'section_id'], validate='one_to_one')
    assert len(result) == len(outcome) == len(labels)
    assert (result['label'] == (result['final_score'] < 4).astype(int)).all()
    assert set(result['label']) == {0, 1}


def test_reproducibility(sample):
    cfg, root, out, manifest = sample
    second = generate(cfg, 42, 10000, cfg['start'], cfg['end'], 1000, root / 'second', 'DEV')
    assert second == manifest
    with pytest.raises(FileExistsError):
        generate(cfg, 42, 10000, cfg['start'], cfg['end'], 1000, out, 'DEV')
