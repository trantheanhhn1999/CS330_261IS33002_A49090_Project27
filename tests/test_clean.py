"""Kiểm thử F01 bằng dữ liệu có đáp án tính tay."""
from src.clean_data import classify
from src.schemas import SCHEMAS, normalize

MANIFEST = {'start_utc': '2026-09-06T17:00:00Z',
            'end_utc_exclusive': '2026-11-29T17:00:00Z',
            'late_delay_seconds': {'min': 600, 'max': 172800}}
START = '2026-09-06T17:00:00Z'
END = '2026-09-20T17:00:00Z'


def classify_rows(spark, table, rows, refs=None):
    columns = list(SCHEMAS[table]) + ['_corrupt_record']
    schema = ', '.join(c + ' string' for c in columns)
    raw = spark.createDataFrame([tuple(r) + (None,) for r in rows], schema)
    return classify(normalize(raw, table), table, refs or {}, MANIFEST)


def enrollment(spark):
    df = classify_rows(spark, 'enrollment', [('1', '1', START, END), ('2', '1', START, None)])
    return df.filter("status = 'clean'").select(*SCHEMAS['enrollment'])


def test_lms_errors(spark):
    t = '2026-09-07T08:00:00Z'
    late = '2026-09-07T09:00:00Z'
    after = '2026-09-21T08:00:00Z'
    rows = [
        ('1', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '100', '1'),
        ('1', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '100', '2'),
        ('3', '1', '1', t, t, 'VIEW_RESOURCE', '1001', '-1', '3'),
        ('4', '1', '1', t, t, 'VIEW_RESOURCE', '1001', None, '4'),
        ('5', '1', '1', t, late, 'VIEW_RESOURCE', '1001', '60', '5'),
        ('6', '1', '2', t, t, 'VIEW_RESOURCE', '2001', '60', '6'),
        ('7', '1', '1', after, after, 'VIEW_RESOURCE', '1001', '60', '7'),
        ('8', '2', '1', 'bad', t, 'VIEW_RESOURCE', '1001', '60', '8'),
        ('9', '2', '1', t, t, 'VIEW_RESOURCE', '1001', '60', '9'),
        ('9', '2', '1', t, t, 'VIEW_RESOURCE', '1001', '61', '10'),
    ]
    df = classify_rows(spark, 'lms', rows, {'enrollment': enrollment(spark)})
    found = {r['_row_id']: r for r in df.collect()}
    assert len(found) == len(rows)
    assert found[1]['status'] == 'clean'
    assert found[2]['reason'] == 'duplicate'
    assert found[3]['reason'] == found[4]['reason'] == 'invalid_duration'
    assert found[5]['status'] == 'clean' and found[5]['is_late']
    assert found[6]['reason'] == found[7]['reason'] == 'invalid_enrollment'
    assert found[8]['status'] == 'invalid'
    assert found[9]['reason'] == found[10]['reason'] == 'duplicate_conflict'
    counts = [r['status'] for r in found.values()]
    assert counts.count('clean') == 2 and counts.count('duplicate') == 1 and counts.count('invalid') == 7


def test_enrollment_bad_optional_timestamp(spark):
    df = classify_rows(spark, 'enrollment', [('1', '1', START, 'bad'), ('2', '1', START, None)])
    found = {r['student_id']: r['status'] for r in df.collect()}
    assert found == {1: 'invalid', 2: 'clean'}


def test_academic_validation(spark):
    refs = {'enrollment': enrollment(spark)}
    due = '2026-09-12T12:00:00Z'
    df = classify_rows(spark, 'assignment', [('1', '100', due), ('2', '200', due)], refs)
    refs['assignment'] = df.filter("status = 'clean'").select(*SCHEMAS['assignment'])
    assert refs['assignment'].count() == 1
    t = '2026-09-08T08:00:00Z'
    rows = [('1', '100', t, '11'), ('2', '100', t, '0'), ('1', '200', t, '8')]
    found = {(r['student_id'], r['assignment_id']): r['reason'] for r in classify_rows(spark, 'submission', rows, refs).collect()}
    assert found == {(1, 100): 'invalid_score', (2, 100): None, (1, 200): 'invalid_foreign_key'}
    df = classify_rows(spark, 'outcome', [('1', '1', '-1'), ('2', '1', '10')], refs)
    found = {r['student_id']: r['status'] for r in df.collect()}
    assert found == {1: 'invalid', 2: 'clean'}


def test_csv_schema(spark, tmp_path):
    from src.schemas import read_raw
    path = tmp_path / 'lms.csv'
    path.write_text('event_id,student_id,section_id,event_time,ingest_time,event_type,resource_id,duration_sec,_row_id\n'
                    '1,1,1,2026-09-07T08:00:00Z,2026-09-07T08:00:00Z,VIEW_RESOURCE,1001,60,1\n'
                    '2,1,1,2026-09-07T08:00:00Z,2026-09-07T08:00:00Z,VIEW_RESOURCE,1001,,2\n', encoding='utf-8')
    df = classify(normalize(read_raw(spark, path.as_uri(), 'lms'), 'lms'), 'lms',
                  {'enrollment': enrollment(spark)}, MANIFEST)
    found = {r['_row_id']: r['reason'] for r in df.collect()}
    assert found == {1: None, 2: 'invalid_duration'}
