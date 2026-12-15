"""Kiểm tra ngưỡng, NA, tuần liên tiếp và tách lớp."""
from src.alert import alert_status, student_alerts


def test_alert_rules(spark):
    rows = [
        (1, 1, 1, 1, 2, 0.0), (1, 1, 2, 0, 2, 0.0), (1, 1, 3, 1, 0, None),
        (1, 1, 4, 1, 2, 0.0), (1, 1, 5, 2, 2, 0.0), (1, 1, 6, 1, 2, 0.5),
        (1, 1, 7, 1, 2, 0.0), (1, 1, 9, 1, 2, 0.0),
        (1, 2, 10, 1, 2, 0.0), (2, 1, 2, 1, 2, 0.0),
        (3, 1, 1, 0, 1, 0.0), (3, 1, 2, 0, 1, 0.0), (3, 1, 3, 1, 1, 0.0),
    ]
    df = spark.createDataFrame(rows, 'student_id int, section_id int, week int, active_days int, assignment_due int, on_time_rate double')
    states = {(r['student_id'], r['section_id'], r['week']): r['alert_status'] for r in alert_status(df).collect()}
    assert states[1, 1, 3] == 'NA'
    assert states[1, 1, 4] == 'LOW'
    assert states[1, 1, 5] == states[1, 1, 6] == 'NORMAL'
    assert states[1, 1, 9] == states[1, 2, 10] == 'LOW'
    alerts = {(r['student_id'], r['section_id'], r['week']) for r in student_alerts(df).collect()}
    assert alerts == {(1, 1, 2), (3, 1, 2), (3, 1, 3)}
