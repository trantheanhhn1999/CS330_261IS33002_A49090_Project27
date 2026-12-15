"""Sinh dữ liệu LMS mô phỏng theo lô cho Project 27."""

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
DAY = 86400
WEEK = 7 * DAY
GENERATOR_DEFAULTS = {
    'group_rates': [0.25, 0.35, 0.15, 0.15, 0.05, 0.05],
    'engagement_weights': [1.8, 1.0, 0.13, 1.45, 0.18, 1.65],
    'student_skew_sigma': 0.35,
    'section_skew_sigma': 0.25,
}
ISSUES = ['normal', 'invalid_duration', 'late', 'invalid_enrollment', 'duplicate']


def read_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/config.json')
    parser.add_argument('--seed', type=int)
    parser.add_argument('--n', type=int)
    parser.add_argument('--start')
    parser.add_argument('--end')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--batch-size', type=int)
    parser.add_argument('--profile', choices=['DEV', 'FULL'])
    return parser.parse_args()


def utc_text(seconds):
    # Epoch giây -> chuỗi UTC, dùng chung định dạng cho tất cả các bảng.
    return pd.to_datetime(seconds, unit='s', utc=True).strftime('%Y-%m-%dT%H:%M:%SZ')


def write_csv(df, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, lineterminator='\n')


def make_population(rng, cfg, profile, start, end):
    pop = cfg['population']
    prefix = 'dev_' if profile == 'DEV' else ''
    n_students = pop[prefix + 'students']
    n_sections = pop[prefix + 'sections']
    n_enroll = pop[prefix + 'enrollments']
    if not n_sections <= n_enroll or n_enroll < n_students:
        raise ValueError('Quy mô enrollment không đủ phủ sinh viên và lớp.')
    if (n_enroll + n_students - 1) // n_students >= n_sections:
        raise ValueError('Mỗi sinh viên phải còn ít nhất một lớp chưa đăng ký.')

    # Năng lực và nhóm hành vi chỉ dùng nội bộ, không ghi vào bảng feature.
    settings = GENERATOR_DEFAULTS.copy()
    settings.update(cfg.get('generator', {}))
    group = rng.choice(6, size=n_students, p=settings['group_rates'])
    ability_mean = np.array([7.6, 6.1, 4.0, 5.0, 8.0, 3.4])
    ability = np.clip(rng.normal(ability_mean[group], 1.3), 0, 10)
    personal_weight = rng.lognormal(0, settings['student_skew_sigma'], n_students)
    section_weight = rng.lognormal(0, settings['section_skew_sigma'], n_sections)

    counts = np.full(n_students, n_enroll // n_students)
    counts[:n_enroll % n_students] += 1
    student = np.repeat(np.arange(1, n_students + 1), counts)
    section = np.empty(n_enroll, dtype=np.int32)
    registered = np.zeros((n_students, n_sections), dtype=bool)
    pos = 0
    # Lớp đầu được luân phiên để bảo đảm đủ lớp; các lớp còn lại chọn ngẫu nhiên.
    for i, count in enumerate(counts):
        first = i % n_sections
        choices = rng.choice(n_sections - 1, size=count - 1, replace=False)
        choices += choices >= first
        selected = np.concatenate(([first], choices))
        section[pos:pos + count] = selected + 1
        registered[i, selected] = True
        pos += count
    if not registered.any(axis=0).all():
        raise ValueError('Có lớp chưa có sinh viên đăng ký; hãy điều chỉnh population.')

    enroll = np.full(n_enroll, start, dtype=np.int64)
    late_join = rng.random(n_enroll) < 0.05
    enroll[late_join] += rng.integers(1, 15, late_join.sum()) * DAY
    withdraw = np.full(n_enroll, end, dtype=np.int64)
    withdrawn = rng.random(n_enroll) < 0.04
    withdraw[withdrawn] = start + rng.integers(21, 78, withdrawn.sum()) * DAY

    # Trọng số theo nhóm, cá nhân, lớp và xu hướng giảm tương tác qua các tuần.
    g = group[student - 1]
    engagement = np.array(settings['engagement_weights'], dtype=float)[g]
    engagement *= personal_weight[student - 1]
    engagement *= section_weight[section - 1]
    weights = []
    for week in range(12):
        low = np.maximum(enroll, start + week * WEEK)
        high = np.minimum(withdraw, start + (week + 1) * WEEK)
        fraction = np.maximum(high - low, 0) / WEEK
        trend = np.where(g == 3, max(0.08, 1 - 0.10 * week), 1.0)
        weights.append(engagement * trend * fraction)

    return {
        'student': student, 'section': section, 'enroll': enroll,
        'withdraw': withdraw, 'withdrawn': withdrawn, 'registered': registered,
        'group': g, 'ability': ability[student - 1], 'weights': np.array(weights),
        'n_students': n_students, 'n_sections': n_sections,
    }


def make_academic_data(rng, pop, cfg, start, end, output):
    student, section = pop['student'], pop['section']
    enroll, withdraw = pop['enroll'], pop['withdraw']
    n_enroll = len(student)
    withdraw_text = np.asarray(utc_text(withdraw), dtype=object).copy()
    withdraw_text[~pop['withdrawn']] = ''
    enrollment = pd.DataFrame({'student_id': student, 'section_id': section,
                               'enroll_time': utc_text(enroll), 'withdraw_time': withdraw_text})
    write_csv(enrollment, output / 'raw/enrollment/part-00000.csv')

    n_tasks = cfg['population']['assignments_per_section']
    if not 1 <= n_tasks <= 12:
        raise ValueError('assignments_per_section phải từ 1 đến 12.')
    # Mặc định 10 bài/lớp; một số tuần không có bài đến hạn (NA).
    if n_tasks == 10:
        task_weeks = [0, 1, 2, 4, 5, 6, 7, 9, 10, 11]
    else:
        task_weeks = np.linspace(0, 11, n_tasks, dtype=int).tolist()
    sections = np.arange(1, pop['n_sections'] + 1)
    assignments = []
    for week in task_weeks:
        due = start + week * WEEK + (4 + (sections - 1) % 3) * DAY + DAY - 60
        assignments.append(pd.DataFrame({'section_id': sections,
                                        'assignment_id': sections * 100 + week + 1,
                                        'due_time': utc_text(due)}))
    write_csv(pd.concat(assignments, ignore_index=True), output / 'raw/assignment/part-00000.csv')

    due_count = np.zeros(n_enroll, dtype=np.int32)
    score_sum = np.zeros(n_enroll)
    n_submissions = 0
    base_submit = np.array([0.96, 0.84, 0.40, 0.88, 0.91, 0.66])
    base_on_time = np.array([0.94, 0.78, 0.31, 0.82, 0.90, 0.52])

    # Sinh bài nộp theo từng tuần, chỉ khi đăng ký còn hiệu lực.
    for week in task_weeks:
        due = start + week * WEEK + (4 + (section - 1) % 3) * DAY + DAY - 60
        eligible = (enroll <= due) & (due < withdraw)
        due_count += eligible
        decline = np.where(pop['group'] == 3, 1 - 0.065 * week, 1.0)
        prob = base_submit[pop['group']] * decline
        idx = np.flatnonzero(eligible & (rng.random(n_enroll) < prob))
        on_time = rng.random(len(idx)) < base_on_time[pop['group'][idx]] * decline[idx]
        early = due[idx] - rng.integers(0, 3 * DAY, len(idx))
        late = due[idx] + rng.integers(1, 2 * DAY + 1, len(idx))
        when = np.maximum(np.where(on_time, early, late), enroll[idx])
        keep = (when < withdraw[idx]) & (when < end)
        idx, when = idx[keep], when[keep]
        score = np.round(np.clip(rng.normal(pop['ability'][idx], 1.35), 0, 10), 2)
        score_sum[idx] += score
        n_submissions += len(idx)
        df = pd.DataFrame({'student_id': student[idx], 'assignment_id': section[idx] * 100 + week + 1,
                           'submitted_time': utc_text(when), 'score': score})
        write_csv(df, output / f'raw/submission/part-{week:05d}.csv')

    # Điểm cuối kỳ gồm năng lực/thi, điểm bài tập và nhiễu riêng.
    # Bài không nộp đóng góp 0 vào phần bài tập; không gán nhãn trực tiếp từ F03.
    coursework = score_sum / np.maximum(due_count, 1)
    exam = np.clip(rng.normal(pop['ability'], 1.6), 0, 10)
    final = np.round(np.clip(0.65 * exam + 0.35 * coursework + rng.normal(0, 0.55, n_enroll), 0, 10), 2)
    completed = ~pop['withdrawn']
    outcome = pd.DataFrame({'student_id': student[completed], 'section_id': section[completed],
                            'final_score': final[completed]})
    write_csv(outcome, output / 'raw/outcome/part-00000.csv')
    labels = outcome[['student_id', 'section_id']].copy()
    labels['label'] = (outcome['final_score'] < cfg['ml']['final_score_lt']).astype(int)
    write_csv(labels, output / 'ground_truth/labels.csv')
    return task_weeks, {'enrollment': n_enroll, 'assignment': len(sections) * n_tasks,
                        'submission': n_submissions, 'outcome': len(outcome), 'labels': len(labels)}


def make_events(rng, pop, start, task_weeks, size):
    # Chọn tuần và enrollment theo trọng số; không tạo event ngoài thời gian đăng ký.
    weights = pop['weights']
    week_weight = weights.sum(axis=1)
    week = rng.choice(12, size=size, p=week_weight / week_weight.sum())
    idx = np.empty(size, dtype=np.int64)
    for w in range(12):
        mask = week == w
        if mask.any():
            idx[mask] = rng.choice(len(pop['student']), size=mask.sum(), p=weights[w] / week_weight[w])

    section = pop['section'][idx].copy()
    day = rng.integers(0, 7, size)
    choose_day = rng.random(size)
    lecture = choose_day < 0.35
    day[lecture] = (section[lecture] - 1) % 5
    deadline = (choose_day >= 0.35) & (choose_day < 0.70) & np.isin(week, task_weeks)
    day[deadline] = 4 + (section[deadline] - 1) % 3 - rng.integers(0, 2, deadline.sum())
    event = start + week * WEEK + day * DAY + rng.integers(8 * 3600, 23 * 3600, size)
    event = np.clip(event, pop['enroll'][idx], pop['withdraw'][idx] - 1)

    kind = rng.choice(['VIEW_RESOURCE', 'WATCH_VIDEO', 'DOWNLOAD', 'ATTEMPT_QUIZ'], size=size,
                      p=[0.50, 0.25, 0.15, 0.10])
    duration = rng.integers(15, 301, size)
    video = kind == 'WATCH_VIDEO'
    download = kind == 'DOWNLOAD'
    quiz = kind == 'ATTEMPT_QUIZ'
    duration[video] = rng.integers(120, 1801, video.sum())
    duration[download] = rng.integers(0, 31, download.sum())
    duration[quiz] = rng.integers(60, 901, quiz.sum())
    # Mỗi lớp có tài nguyên riêng; một tài nguyên có thể được xem nhiều lần.
    resource = section.astype(np.int64) * 1000 + rng.integers(1, 21, size)
    return pop['student'][idx].copy(), section, event, kind, resource, duration


def make_lms(rng, pop, cfg, start, end, task_weeks, n, batch_size, output):
    rates = cfg['error_rates']
    counts = [round(n * rates[name]) for name in ISSUES[1:]]
    if any(not 0 <= rates[name] <= 1 for name in ISSUES[1:]) or sum(counts) >= n:
        raise ValueError('Tỷ lệ lỗi phải hợp lệ và phải còn dòng normal.')
    remaining = np.array([n - sum(counts)] + counts, dtype=np.int64)
    expected = dict(zip(ISSUES, remaining.tolist()))
    row_start = 1
    last_normal = None
    withdraw_idx = np.flatnonzero(pop['withdrawn'])
    late_cfg = cfg['late_delay_seconds']
    if not 5 < late_cfg['min'] <= late_cfg['max']:
        raise ValueError('Khoảng late phải lớn hơn độ trễ thông thường (5 giây).')

    for part, offset in enumerate(range(0, n, batch_size)):
        size = min(batch_size, n - offset)
        # Phân bổ lỗi chính xác trên toàn bộ N, không cần giữ N nhãn trong RAM.
        # Dành một dòng normal đầu tiên để luôn có nguồn tạo duplicate.
        if part == 0:
            remaining[0] -= 1
            selected = rng.multivariate_hypergeometric(remaining, size - 1)
            remaining -= selected
            selected[0] += 1
        else:
            selected = rng.multivariate_hypergeometric(remaining, size)
            remaining -= selected
        normal, bad_duration, late, bad_enroll, dup = map(int, selected)
        unique = size - dup
        issues = np.repeat(ISSUES[:4], selected[:4])
        student, section, event, kind, resource, duration = make_events(rng, pop, start, task_weeks, unique)

        # Sai enrollment: sai lớp hoặc hoạt động sau khi đã rút học phần.
        bad = np.flatnonzero(issues == 'invalid_enrollment')
        after = bad[:len(bad) // 2] if len(withdraw_idx) else bad[:0]
        wrong = bad[len(after):]
        if len(after):
            picked = rng.choice(withdraw_idx, size=len(after))
            student[after] = pop['student'][picked]
            section[after] = pop['section'][picked]
            event[after] = rng.integers(pop['withdraw'][picked], end)
        if len(wrong):
            sec = rng.integers(1, pop['n_sections'] + 1, len(wrong))
            collision = pop['registered'][student[wrong] - 1, sec - 1]
            while collision.any():
                sec[collision] = rng.integers(1, pop['n_sections'] + 1, collision.sum())
                collision = pop['registered'][student[wrong] - 1, sec - 1]
            section[wrong] = sec
        resource[bad] = section[bad].astype(np.int64) * 1000 + rng.integers(1, 21, len(bad))

        delay = rng.integers(0, 6, unique)
        late_mask = issues == 'late'
        delay[late_mask] = rng.integers(late_cfg['min'], late_cfg['max'] + 1, late)
        duration = pd.array(duration, dtype='Int64')
        invalid = np.flatnonzero(issues == 'invalid_duration')
        duration[invalid[::2]] = -1
        duration[invalid[1::2]] = pd.NA
        row_ids = np.arange(row_start, row_start + unique, dtype=np.int64)
        df = pd.DataFrame({'event_id': row_ids, 'student_id': student, 'section_id': section,
                           'event_time': utc_text(event), 'ingest_time': utc_text(event + delay),
                           'event_type': kind, 'resource_id': resource, 'duration_sec': duration,
                           '_row_id': row_ids})
        if normal:
            last_normal = df.iloc[[normal - 1]].copy()
        if dup:
            pool = df.iloc[:normal] if normal else last_normal
            copies = pool.iloc[rng.integers(0, len(pool), dup)].copy()
            copies['_row_id'] = np.arange(row_start + unique, row_start + size)
            df = pd.concat([df, copies], ignore_index=True)
            issues = np.concatenate([issues, np.repeat('duplicate', dup)])
        truth = df.loc[issues != 'normal', ['_row_id', 'event_id']].copy()
        truth['issue_type'] = issues[issues != 'normal']
        # Ground truth lưu riêng; Spark F01 phải tự phát hiện lỗi từ dữ liệu Raw.
        write_csv(df, output / f'raw/lms/part-{part:05d}.csv')
        write_csv(truth, output / f'ground_truth/lms_issues/part-{part:05d}.csv')
        row_start += size
        if (part + 1) % 10 == 0 or row_start == n + 1:
            print(f'LMS: {row_start - 1:,}/{n:,} dòng', flush=True)
    assert not remaining.any()
    return expected


def file_info(output):
    # Checksum theo từng file, đọc từng khối nhỏ thay vì nạp cả file.
    files = []
    for path in sorted(output.rglob('*.csv')):
        digest = hashlib.sha256()
        with path.open('rb') as f:
            block = f.read(1024 * 1024)
            while block:
                digest.update(block)
                block = f.read(1024 * 1024)
        files.append({'path': path.relative_to(output).as_posix(),
                      'bytes': path.stat().st_size, 'sha256': digest.hexdigest()})
    return files


def generate(cfg, seed, n, start_text, end_text, batch_size, output, profile):
    if seed < 0 or n <= 0 or batch_size <= 0:
        raise ValueError('seed phải >= 0; n và batch-size phải > 0.')
    tz = ZoneInfo(cfg['display_timezone'])
    start = int(datetime.strptime(start_text, '%Y-%m-%d').replace(tzinfo=tz).timestamp())
    end = int(datetime.strptime(end_text, '%Y-%m-%d').replace(tzinfo=tz).timestamp())
    if end - start != 12 * WEEK:
        raise ValueError('Khoảng mô phỏng phải đúng 12 tuần, end không bao gồm.')
    if output.exists() and any(output.iterdir()):
        raise FileExistsError(f'Thư mục đã có dữ liệu: {output}. Hãy dùng thư mục output khác.')
    output.mkdir(parents=True, exist_ok=True)

    # Hai luồng RNG độc lập: dữ liệu nghiệp vụ không đổi khi đổi N LMS.
    academic_rng = np.random.default_rng(seed)
    event_rng = np.random.default_rng(seed + 1)
    pop = make_population(academic_rng, cfg, profile, start, end)
    task_weeks, rows = make_academic_data(academic_rng, pop, cfg, start, end, output)
    issues = make_lms(event_rng, pop, cfg, start, end, task_weeks, n, batch_size, output)
    rows['lms'] = n
    rows['lms_issues'] = n - issues['normal']
    files = file_info(output)
    settings = GENERATOR_DEFAULTS.copy()
    settings.update(cfg.get('generator', {}))
    manifest = {
        'synthetic': True, 'seed': seed, 'n': n, 'n_definition': 'physical LMS rows including duplicates',
        'profile': profile, 'start_local': start_text, 'end_local_exclusive': end_text,
        'start_utc': utc_text([start])[0], 'end_utc_exclusive': utc_text([end])[0],
        'batch_size': batch_size, 'students': pop['n_students'], 'sections': pop['n_sections'],
        'rows': rows, 'error_rates': cfg['error_rates'], 'issue_counts': issues,
        'expected_clean_lms': issues['normal'] + issues['late'],
        'late_delay_seconds': cfg['late_delay_seconds'], 'generator_settings': settings,
        'numpy_version': np.__version__, 'pandas_version': pd.__version__,
        'assignment_weeks': [w + 1 for w in task_weeks], 'config': cfg,
        'file_count': len(files), 'bytes': sum(f['bytes'] for f in files), 'files': files,
    }
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    print(json.dumps({'rows': rows, 'issue_counts': issues, 'expected_clean_lms': manifest['expected_clean_lms'],
                      'bytes': manifest['bytes']}, indent=2, ensure_ascii=False))
    print('Manifest:', output / 'manifest.json')
    return manifest


def main():
    args = read_args()
    cfg = json.loads(args.config.read_text(encoding='utf-8'))
    seed = cfg['seed'] if args.seed is None else args.seed
    n = cfg['scales']['DEV'] if args.n is None else args.n
    batch_size = cfg['batch_size'] if args.batch_size is None else args.batch_size
    profile = args.profile or ('DEV' if n <= cfg['scales']['DEV'] else 'FULL')
    generate(cfg, seed, n, args.start or cfg['start'], args.end or cfg['end'],
             batch_size, args.output, profile)


if __name__ == '__main__':
    main()
