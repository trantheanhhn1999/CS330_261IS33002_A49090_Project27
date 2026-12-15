"""F05 – Dashboard phân tích học tập trên LMS."""
from datetime import datetime
from math import ceil
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.data import EXPORT_DIR, current_bundle, filter_details, read_bundle, select_scope

PAGES = ['Tổng quan', 'Hoạt động học tập', 'Cảnh báo sớm', 'Machine Learning', 'Benchmark']
COLORS = ['#166787', '#339383', '#805fa8']
ALERT_COLOR = '#b35a25'


@st.cache_data(max_entries=2, show_spinner='Đang đọc dữ liệu Dashboard…')
def load_data(folder, manifest, signature):
    # signature đổi nếu file đã xuất bị thay thế; export_id đổi sau mỗi lần xuất.
    return read_bundle(folder, manifest)


def number(value, decimals=0):
    if pd.isna(value):
        return 'NA'
    return f'{value:,.{decimals}f}'.translate(str.maketrans(',.', '.,'))


def percent(value):
    return 'NA' if pd.isna(value) else number(value * 100, 1) + '%'


def local_time(value, zone):
    return datetime.fromisoformat(value).astimezone(ZoneInfo(zone)).strftime('%d/%m/%Y %H:%M:%S')


def metrics(items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value)


def chart(fig, key, integer_x=False):
    fig.update_layout(margin=dict(l=12, r=12, t=53, b=14), legend_title_text='')
    if integer_x:
        fig.update_xaxes(dtick=1)
    st.plotly_chart(fig, use_container_width=True, key=key)


def line(frame, y, title, unit, key):
    fig = px.line(frame.sort_values('week'), x='week', y=y, title=title, markers=True,
                  labels={'week': 'Tuần học', y: unit}, color_discrete_sequence=COLORS)
    chart(fig, key, integer_x=True)


def page_table(frame, labels, key, page_size=30):
    if frame.empty:
        st.info('Không có bản ghi trong phạm vi đã chọn.')
        return
    pages = ceil(len(frame) / page_size)
    page = 1
    if pages > 1:
        page = st.number_input(f'Trang (1–{pages})', min_value=1, max_value=pages, step=1,
                               key=f'{key}_{pages}')
    start = (page - 1) * page_size
    st.caption(f'Dòng {number(start + 1)}–{number(min(start + page_size, len(frame)))} / {number(len(frame))}')
    st.dataframe(frame.iloc[start:start + page_size][list(labels)].rename(columns=labels),
                 hide_index=True, use_container_width=True)


def section_week(activity, weeks, key):
    col1, col2 = st.columns(2)
    sections = sorted(int(v) for v in activity['section_id'].dropna().unique())
    section = col1.selectbox('Lớp học phần', [None, *sections], key=key + '_section',
                             format_func=lambda value: 'Tất cả lớp' if value is None else str(value))
    week = col2.selectbox('Tuần học', [None, *range(1, weeks + 1)], key=key + '_week',
                          format_func=lambda value: 'Tất cả tuần' if value is None else f'Tuần {value}')
    st.caption(f'Phạm vi • {f"Lớp {section}" if section else "Tất cả lớp"} · '
               f'{f"Tuần {week}" if week else f"Tuần 1–{weeks}"}')
    return section, week


def student_filter(key):
    student = st.text_input('Mã sinh viên ẩn danh', max_chars=12, key=key,
                            placeholder='Để trống để xem tất cả').strip()
    if student and not (student.isascii() and student.isdecimal()):
        st.warning('Nhập mã sinh viên dạng số.')
        st.stop()
    return int(student) if student else None


def overview(tables, weeks):
    st.header('Tổng quan học tập')
    st.caption(f'Phạm vi • Tất cả lớp, tuần 1–{weeks}')
    activity = tables['activity.parquet']
    kpi = select_scope(activity, section_id=None, week=None).iloc[0]
    quality = tables['data_quality_metrics.csv'].set_index('table').loc['lms']
    alerts = select_scope(tables['alert_totals.parquet'], section_id=None, week=None, student_id=None)
    metrics([('Sinh viên duy nhất', number(kpi['students'])),
             ('Lớp học phần', number(kpi['sections'])),
             ('Sự kiện LMS đầu vào', number(quality['raw'])),
             ('Tỷ lệ tham gia', percent(kpi['participation_rate']))])
    metrics([('Hợp lệ sau F01', number(quality['clean'])), ('Invalid', number(quality['invalid'])),
             ('Duplicate', number(quality['duplicate'])), ('Lượt cảnh báo', number(alerts['alerts'].sum())),
             ('Sinh viên được cảnh báo', number(alerts['students'].sum()))])
    st.caption('Tỷ lệ tham gia = lượt đăng ký có hoạt động / lượt đăng ký theo lớp và tuần.')
    weekly = select_scope(activity, section_id=None).dropna(subset=['week'])
    line(weekly, 'total_events', 'Tương tác qua các tuần', 'Sự kiện hợp lệ', 'overview_events')


def activity_page(activity, weeks):
    st.header('Hoạt động học tập')
    section, week = section_week(activity, weeks, 'activity')
    selection = select_scope(activity, section_id=section, week=week)
    if selection.empty:
        st.info('Không có KPI F02 trong phạm vi đã chọn.')
        return
    kpi = selection.iloc[0]
    metrics([('Sinh viên đăng ký', number(kpi['students'])),
             ('Sinh viên hoạt động', number(kpi['active_students'])),
             ('Ngày hoạt động trung bình', number(kpi['avg_active_days'], 2)),
             ('Sự kiện hợp lệ', number(kpi['total_events']))])
    metrics([('Thời lượng học', number(kpi['total_duration'] / 3600, 1) + ' giờ'),
             ('Tỷ lệ tham gia', percent(kpi['participation_rate'])),
             ('Tỷ lệ nộp đúng hạn', percent(kpi['on_time_rate']))])
    st.caption('Hai thẻ sinh viên đếm mã duy nhất trong phạm vi. Tỷ lệ tham gia và ngày hoạt động '
               'trung bình tính theo lượt sinh viên–lớp–tuần. NA biểu thị không có bài đến hạn.')

    weekly = select_scope(activity, section_id=section).dropna(subset=['week']).copy()
    st.caption(f'Biểu đồ so sánh tuần 1–{weeks} của phạm vi lớp đang chọn.')
    weekly['Tham gia'] = weekly['participation_rate'] * 100
    weekly['Nộp đúng hạn'] = weekly['on_time_rate'] * 100
    fig = px.line(weekly.sort_values('week'), x='week', y=['Tham gia', 'Nộp đúng hạn'],
                  markers=True, title='Tham gia và nộp bài theo tuần',
                  labels={'week': 'Tuần học', 'value': 'Tỷ lệ (%)'}, color_discrete_sequence=COLORS)
    chart(fig, 'activity_rates', integer_x=True)
    details = weekly if week is None else select_scope(weekly, week=week)
    details = details.sort_values('week').assign(
        participation=details['participation_rate'].map(percent),
        on_time=details['on_time_rate'].map(percent),
        hours=(details['total_duration'] / 3600).round(2), avg_days=details['avg_active_days'].round(2))
    page_table(details, {'week': 'Tuần', 'students': 'SV đăng ký', 'active_students': 'SV hoạt động',
                         'avg_days': 'Ngày HĐ TB', 'total_events': 'Sự kiện', 'hours': 'Thời lượng (giờ)',
                         'assignment_due': 'Bài đến hạn', 'on_time_submissions': 'Nộp đúng hạn',
                         'participation': 'Tham gia', 'on_time': 'Tỷ lệ đúng hạn'}, 'activity_table')


def alerts_page(tables, weeks):
    st.header('Cảnh báo sớm')
    st.caption('F03 ghi cảnh báo ở tuần thứ hai trở đi khi hai tuần liên tiếp cùng có dưới 2 ngày '
               'hoạt động và tỷ lệ đúng hạn dưới 50%. Tuần không có bài đến hạn (NA) làm ngắt chuỗi. '
               'Danh sách hỗ trợ cố vấn, quyết định kỷ luật và xếp loại nằm ngoài phạm vi.')
    section, week = section_week(tables['activity.parquet'], weeks, 'alert')
    student = student_filter('alert_student')
    if student is not None:
        st.caption(f'Mã sinh viên đang lọc • {student}')
    aggregate = select_scope(tables['alert_totals.parquet'], student_id=student)
    scoped = select_scope(aggregate, section_id=section, week=week)
    metrics([('Lượt cảnh báo', number(scoped['alerts'].sum())),
             ('Sinh viên duy nhất', number(scoped['students'].sum())),
             ('Cặp sinh viên–lớp', number(scoped['pairs'].sum()))])
    for axis, other, value, label in (('week', 'section_id', section, 'Tuần'),
                                       ('section_id', 'week', week, 'Lớp học phần')):
        frame = select_scope(aggregate, **{other: value}).dropna(subset=[axis]).sort_values(axis)
        target = week if axis == 'week' else section
        if target is not None:
            frame = select_scope(frame, **{axis: target})
        if not frame.empty:
            frame = frame.assign(**{axis: frame[axis].astype(int).astype(str)})
            fig = px.bar(frame, x=axis, y='alerts', title=f'Lượt cảnh báo theo {label.lower()}',
                         labels={axis: label, 'alerts': 'Lượt cảnh báo'},
                         color_discrete_sequence=[ALERT_COLOR])
            chart(fig, 'alerts_' + axis)
    details = filter_details(tables['alerts.parquet'], section_id=section, week=week, student_id=student)
    details = details.sort_values(['week', 'section_id', 'student_id'])
    page_table(details.assign(on_time=details['on_time_rate'].map(percent)),
               {'student_id': 'Mã sinh viên', 'section_id': 'Lớp', 'week': 'Tuần',
                'active_days': 'Ngày hoạt động', 'on_time': 'Tỷ lệ đúng hạn'}, 'alert_table')


def ml_page(tables, model, zone):
    st.header('Machine Learning')
    st.caption('Thực nghiệm hồi cứu trên dữ liệu mô phỏng. Đánh giá chỉ trên Test có nhãn. '
               'Danh sách dự báo bao phủ các cặp sinh viên–lớp còn đăng ký tại cutoff, gồm Train và Test.')
    metrics([(f'Cutoff cuối tuần {model["cutoff_week"]}', local_time(model['cutoff_utc_exclusive'], zone)),
             ('Ngưỡng Logistic Regression', number(model['threshold'], 2)),
             ('Student ID trùng Train/Test', number(model['train_test_student_overlap']))])
    scores = tables['model_metrics.csv']
    labels = {'precision': 'Precision', 'recall': 'Recall', 'f1': 'F1-score', 'pr_auc': 'PR-AUC',
              'roc_auc': 'ROC-AUC', 'accuracy': 'Accuracy'}
    plot = scores.rename(columns=labels).melt(id_vars='model', value_vars=list(labels.values()),
                                             var_name='Chỉ số', value_name='Giá trị')
    fig = px.bar(plot, x='Chỉ số', y='Giá trị', color='model', barmode='group', range_y=[0, 1],
                 title='So sánh trên tập Test có nhãn', color_discrete_sequence=COLORS)
    chart(fig, 'ml_scores')
    page_table(scores.round(4), {'model': 'Mô hình', **labels, 'test_rows': 'Dòng Test có nhãn'}, 'ml_scores_table')
    st.subheader('Ma trận nhầm lẫn')
    for col, row in zip(st.columns(2), scores.itertuples()):
        col.markdown(f'**{row.model}**')
        matrix = pd.DataFrame({'Dự báo 0': [row.tn, row.fn], 'Dự báo 1': [row.fp, row.tp]},
                              index=['Thực tế 0', 'Thực tế 1'])
        col.dataframe(matrix, use_container_width=True)
    st.subheader('Phân tập Train/Test')
    left, right = st.columns(2)
    with left:
        page_table(tables['split_totals.csv'], {'split': 'Tập', 'students': 'SV duy nhất', 'rows': 'Cặp SV–lớp',
                                                'labeled_rows': 'Cặp có nhãn'}, 'split_totals')
    with right:
        stats = tables['split_stats.csv']
        page_table(stats.assign(label=stats['label'].map(number)),
                   {'split': 'Tập', 'label': 'Nhãn', 'rows': 'Cặp SV–lớp', 'students': 'SV theo nhãn'}, 'split_labels')
    st.caption('Một sinh viên có thể có nhiều nhãn ở các lớp khác nhau. Nhãn 1 ứng với điểm cuối kỳ dưới 4.')
    st.subheader('Danh sách dự báo hỗ trợ')
    st.caption('Điểm LR là đầu ra lớp 1 chưa hiệu chỉnh. Điểm Baseline bằng 1 khi có ít nhất một '
               'cảnh báo F03 trong snapshot sáu tuần, và bằng 0 trong các trường hợp còn lại.')
    predictions = tables['predictions.parquet']
    left, mid, right = st.columns(3)
    sections = sorted(int(v) for v in predictions['section_id'].unique())
    section = left.selectbox('Lớp học phần', [None, *sections], key='ml_section',
                             format_func=lambda value: 'Tất cả lớp' if value is None else str(value))
    split = mid.selectbox('Tập dự báo', ['test', 'train', None], key='ml_split',
                          format_func=lambda value: 'Train và Test' if value is None else value.title())
    positive = right.checkbox('Chỉ dự báo nguy cơ LR', key='ml_positive')
    student = student_filter('ml_student')
    st.caption(f'Phạm vi • {f"Lớp {section}" if section else "Tất cả lớp"} · '
               f'{split.title() if split else "Train và Test"} · {f"Mã {student}" if student else "Tất cả mã"}')
    details = filter_details(predictions, section_id=section, split=split, student_id=student,
                             prediction=1 if positive else None)
    details = details.sort_values(['risk_score', 'section_id', 'student_id'], ascending=[False, True, True])
    page_table(details.round({'risk_score': 4}).assign(label=details['label'].map(number)),
               {'student_id': 'Mã sinh viên', 'section_id': 'Lớp', 'split': 'Tập', 'label': 'Nhãn',
                'prediction': 'Dự báo LR', 'risk_score': 'Điểm LR',
                'baseline_prediction': 'Dự báo F03', 'baseline_score': 'Điểm F03'}, 'predictions')


def benchmark_page(summary):
    st.header('Benchmark CSV và Parquet + Snappy')
    data = summary.assign(storage_mb=summary['storage_bytes'] / 1_000_000,
                          format=summary['format'].map({'csv': 'CSV', 'parquet': 'Parquet + Snappy'}))
    st.caption(f'Phạm vi • S/M/L · {number(data["repeats"].sum())} lượt đo. '
               'Speedup = median CSV / median định dạng. Dưới 1× nghĩa là chậm hơn CSV.')
    for column, title, unit in (
        ('median_runtime_sec', 'Median Runtime', 'Giây'),
        ('median_records_per_sec', 'Throughput', 'Bản ghi/giây'),
        ('storage_mb', 'Dung lượng lưu trữ', 'MB thập phân'),
        ('speedup_vs_csv', 'Speedup so với CSV', 'Lần (×)'),
    ):
        fig = px.bar(data, x='scale', y=column, color='format', barmode='group',
                     title=title, labels={'scale': 'Quy mô', column: unit},
                     category_orders={'scale': ['S', 'M', 'L'], 'format': ['CSV', 'Parquet + Snappy']},
                     color_discrete_sequence=COLORS)
        if column == 'speedup_vs_csv':
            fig.add_hline(y=1, line_dash='dot', line_color='#5f6771')
        chart(fig, 'benchmark_' + column)
    equivalent = data['output_equal'].map({True: 'Khớp', False: 'Khác'})
    page_table(data.round(3).assign(equivalent=equivalent),
               {'scale': 'Quy mô', 'format': 'Định dạng', 'records': 'LMS đầu vào',
                'median_runtime_sec': 'Median (giây)', 'median_records_per_sec': 'Bản ghi/giây',
                'storage_mb': 'Dung lượng (MB)', 'speedup_vs_csv': 'Speedup (×)',
                'input_files': 'File đọc', 'input_partitions': 'Partition đọc',
                'repeats': 'Lượt đo', 'equivalent': 'Đối chiếu'}, 'benchmark_table')
    st.subheader('Môi trường thực nghiệm')
    st.caption('Spark Local Mode và HDFS một DataNode trên WSL2.')
    env = ['platform', 'cpu_model', 'visible_cpu_threads', 'ram_gib', 'spark_version', 'python_version',
           'spark_master', 'driver_memory', 'shuffle_partitions', 'aqe_enabled', 'spark_startup_sec',
           'parquet_codec', 'cache_policy']
    page_table(data[env].drop_duplicates(), dict(zip(env, ['Nền tảng', 'CPU', 'Luồng CPU', 'RAM (GiB)',
               'Spark', 'Python', 'Master', 'Driver memory', 'Shuffle partitions', 'AQE',
               'Spark startup (giây)', 'Codec', 'Chính sách cache'])), 'benchmark_env')


def main():
    st.set_page_config(page_title='LMS | Project 27', layout='wide')
    st.sidebar.title('LMS · Project 27')
    page = st.sidebar.radio('Dashboard', PAGES, key='page')
    try:
        folder, manifest, signature = current_bundle(EXPORT_DIR)
        tables, model = load_data(folder, manifest, signature)
        zone = manifest['timezone']
        weeks = manifest['weeks']
        start = local_time(manifest['start_utc'], zone)
        end = local_time(manifest['end_utc_exclusive'], zone)
        exported = local_time(manifest['exported_at_utc'], zone)
        lms = tables['data_quality_metrics.csv'].set_index('table').loc['lms', 'raw']
        st.sidebar.caption(f'Quy mô {manifest["scale"]} · {number(lms)} sự kiện LMS đầu vào')
        st.sidebar.caption(f'Kỳ học từ {start} đến trước {end} ({zone}).')
        st.sidebar.caption(f'Xuất dữ liệu lúc {exported} ({zone}).')
        if page == PAGES[0]:
            overview(tables, weeks)
        elif page == PAGES[1]:
            activity_page(tables['activity.parquet'], weeks)
        elif page == PAGES[2]:
            alerts_page(tables, weeks)
        elif page == PAGES[3]:
            ml_page(tables, model, zone)
        else:
            benchmark_page(tables['benchmark_summary.csv'])
    except (OSError, KeyError, ValueError, IndexError) as exc:
        st.error('Bộ dữ liệu Dashboard bị thiếu hoặc không hợp lệ. Hãy kiểm tra kết quả Export L.')
        st.caption(str(exc))
        st.code('.venv/bin/python -m src.export_dashboard', language='bash')


if __name__ == '__main__':
    main()
