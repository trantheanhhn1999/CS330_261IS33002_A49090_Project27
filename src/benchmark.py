"""B.7: đo cùng truy vấn F01 LMS + tổng hợp theo lớp/tuần trên CSV và Parquet."""
import argparse
import os
import platform
import statistics
from datetime import datetime
from time import perf_counter

from pyspark.sql import functions as F
from src.analytics import week_number
from src.clean_data import classify, save_csv
from src.ingest_data import ingest
from src.schemas import read_raw, normalize, SCHEMAS
from src.spark_session import ROOT, create_spark, load_config, hdfs_base


FORMATS = ('csv', 'parquet')


def read_lms(spark, path, fmt):
    if fmt == 'csv':
        return read_raw(spark, path, 'lms')
    return spark.read.parquet(path)


def benchmark_query(raw, enrollment, manifest):
    # Cả hai định dạng đều thực hiện chuẩn hóa và F01 giống nhau.
    df = classify(normalize(raw, 'lms'), 'lms', {'enrollment': enrollment}, manifest)
    start = int(datetime.fromisoformat(manifest['start_utc'].replace('Z', '+00:00')).timestamp())
    valid = F.col('status') == 'clean'
    df = (df.withColumn('section_id', F.when(valid, F.col('section_id')))
          .withColumn('week', F.when(valid, week_number('event_time', start))))
    # Gộp các dòng lỗi theo trạng thái để kiểm tra cân bằng; KPI chỉ tính trên Clean.
    return (df.groupBy('status', 'section_id', 'week').agg(
        F.count('*').alias('records'),
        F.countDistinct(F.when(valid, F.col('student_id'))).alias('active_students'),
        F.countDistinct(F.when(valid, F.col('resource_id'))).alias('resource_count'),
        F.sum(F.when(valid, F.col('duration_sec')).otherwise(0)).alias('total_duration'))
        .orderBy('status', 'section_id', 'week'))


def validate_output(rows, manifest):
    counts = {'clean': 0, 'invalid': 0, 'duplicate': 0}
    for row in rows:
        counts[row['status']] += row['records']
    issues = manifest['issue_counts']
    expected = {'clean': manifest['expected_clean_lms'],
                'invalid': issues['invalid_duration'] + issues['invalid_enrollment'],
                'duplicate': issues['duplicate']}
    if counts != expected or sum(counts.values()) != manifest['n']:
        raise RuntimeError(f'Kết quả benchmark không cân bằng: {counts}, kỳ vọng: {expected}')
    return counts


def storage_info(spark, path, fmt):
    df = read_lms(spark, path, fmt)
    # Đo đúng các file dữ liệu Spark đọc, không tính _SUCCESS hoặc manifest.
    files = df.inputFiles()
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    size = 0
    for name in files:
        file = jvm.org.apache.hadoop.fs.Path(name)
        size += file.getFileSystem(conf).getFileStatus(file).getLen()
    return {'storage_bytes': size, 'input_files': len(files),
            'input_partitions': df.rdd.getNumPartitions()}


def prepare_data(spark, base, manifest):
    # Chuyển Raw LMS nguyên trạng (chuỗi + corrupt_record), không làm sạch trước Parquet.
    start = perf_counter()
    paths = {'csv': base + '/raw/lms', 'parquet': base + '/benchmark/raw_parquet/lms'}
    raw = read_lms(spark, paths['csv'], 'csv')
    raw.write.mode('overwrite').option('compression', 'snappy').parquet(paths['parquet'])
    parquet = read_lms(spark, paths['parquet'], 'parquet')
    if raw.dtypes != parquet.dtypes or parquet.count() != manifest['n']:
        raise RuntimeError('Raw Parquet khác schema hoặc số dòng Raw CSV.')
    conversion_sec = perf_counter() - start

    # Cùng một bảng enrollment đã kiểm tra cho cả hai định dạng.
    start = perf_counter()
    raw_enrollment = read_raw(spark, base + '/raw/enrollment', 'enrollment')
    clean = classify(normalize(raw_enrollment, 'enrollment'), 'enrollment', {}, manifest)
    ref_path = base + '/benchmark/reference/enrollment'
    (clean.filter("status = 'clean'").select(*SCHEMAS['enrollment'])
     .write.mode('overwrite').parquet(ref_path))
    reference_sec = perf_counter() - start
    return paths, ref_path, conversion_sec, reference_sec


def machine_info(spark):
    mem = 0.0
    cpu = platform.processor() or platform.machine()
    # Thông số tài nguyên nhìn từ Linux/WSL, không phải RAM toàn bộ Windows.
    if os.path.exists('/proc/meminfo'):
        with open('/proc/meminfo', encoding='utf-8') as f:
            for line in f:
                if line.startswith('MemTotal:'):
                    mem = round(int(line.split()[1]) / 1024 ** 2, 3)
                    break
    if os.path.exists('/proc/cpuinfo'):
        with open('/proc/cpuinfo', encoding='utf-8') as f:
            for line in f:
                if line.startswith('model name'):
                    cpu = line.split(':', 1)[1].strip()
                    break
    return {'cpu_model': cpu, 'visible_cpu_threads': os.cpu_count(), 'ram_gib': mem,
            'platform': platform.platform(), 'spark_version': spark.version,
            'python_version': platform.python_version(), 'spark_master': spark.sparkContext.master,
            'spark_default_parallelism': spark.sparkContext.defaultParallelism,
            'driver_memory': spark.sparkContext.getConf().get('spark.driver.memory', 'default'),
            'shuffle_partitions': spark.conf.get('spark.sql.shuffle.partitions'),
            'aqe_enabled': spark.conf.get('spark.sql.adaptive.enabled'),
            'parquet_codec': 'snappy', 'cache_policy': 'no Spark cache; OS/HDFS cache not flushed'}


def summarize(runs):
    summary = []
    for scale in dict.fromkeys(row['scale'] for row in runs):
        medians = {}
        for fmt in FORMATS:
            group = [r for r in runs if r['scale'] == scale and r['format'] == fmt]
            if not group:
                raise ValueError('Thiếu lượt đo: ' + scale + '/' + fmt)
            medians[fmt] = statistics.median(r['runtime_sec'] for r in group)
        for fmt in FORMATS:
            group = [r for r in runs if r['scale'] == scale and r['format'] == fmt]
            row = dict(group[0])
            for col in ('repeat', 'order_in_repeat', 'runtime_sec', 'records_per_sec'):
                row.pop(col)
            median = medians[fmt]
            row.update(repeats=len(group), median_runtime_sec=round(median, 6),
                       median_records_per_sec=round(row['records'] / median, 2),
                       speedup_vs_csv=round(medians['csv'] / median, 6))
            summary.append(row)
    return summary


def measure_scale(spark, cfg, scale, manifest, startup_sec, ingestion_sec, out, runs):
    base = hdfs_base(cfg, scale)
    paths, ref_path, conversion_sec, reference_sec = prepare_data(spark, base, manifest)
    info = {fmt: storage_info(spark, paths[fmt], fmt) for fmt in FORMATS}
    machine = machine_info(spark)
    repeats = cfg['benchmark']['repeats']
    reference = None
    scale_dir = out / scale
    scale_dir.mkdir(parents=True, exist_ok=True)
    for repeat in range(1, repeats + 1):
        # Đảo thứ tự để giảm thiên lệch do lượt trước làm nóng cache hệ điều hành.
        order = FORMATS if (repeat + ('DEV', 'S', 'M', 'L').index(scale)) % 2 == 1 else FORMATS[::-1]
        for position, fmt in enumerate(order, 1):
            spark.catalog.clearCache()
            spark.sparkContext.setJobGroup(f'{scale}_{fmt}_{repeat}', f'Benchmark {scale} {fmt} repeat {repeat}')
            start = perf_counter()
            raw = read_lms(spark, paths[fmt], fmt)
            enrollment = spark.read.parquet(ref_path)
            query = benchmark_query(raw, enrollment, manifest)
            # Kết quả chỉ gồm tối đa 300 x 12 KPI và hai nhóm lỗi, không collect Raw.
            rows = [r.asDict() for r in query.collect()]
            elapsed = perf_counter() - start
            counts = validate_output(rows, manifest)
            if reference is None:
                reference = rows
                save_csv(rows, scale_dir / 'query_output.csv')
            if rows != reference:
                raise RuntimeError(f'Kết quả không tương đương: {scale} {fmt} lượt {repeat}')
            if repeat == 1:
                # Lưu Explain Plan sau action, bên ngoài thời gian benchmark.
                plan = query._jdf.queryExecution().toString()
                (scale_dir / f'explain_{fmt}.txt').write_text(plan, encoding='utf-8')
            row = {'scale': scale, 'format': fmt, 'repeat': repeat, 'order_in_repeat': position,
                   'records': manifest['n'], **info[fmt], **machine,
                   'spark_startup_sec': round(startup_sec, 6), 'ingestion_sec': round(ingestion_sec, 6),
                   'parquet_preparation_sec': round(conversion_sec, 6),
                   'reference_preparation_sec': round(reference_sec, 6),
                   'runtime_sec': round(elapsed, 6), 'records_per_sec': round(manifest['n'] / elapsed, 2),
                   'clean': counts['clean'], 'invalid': counts['invalid'], 'duplicate': counts['duplicate'],
                   'output_rows': len(rows), 'output_equal': True}
            runs.append(row)
            save_csv(runs, out / 'benchmark_runs.csv')
            print(f'PASS {scale} {fmt} #{repeat}: {elapsed:.3f}s | {row["records_per_sec"]:,.0f} records/s', flush=True)
    spark.sparkContext.setLocalProperty('spark.jobGroup.id', None)
    spark.sparkContext.setLocalProperty('spark.job.description', None)
    save_csv(summarize([r for r in runs if r['scale'] == scale]), scale_dir / 'benchmark_summary.csv')


def make_charts(summary, out):
    import plotly.express as px
    import pandas as pd
    # Pandas chỉ đọc bảng tổng hợp 6 dòng, không xử lý dữ liệu LMS.
    df = pd.DataFrame(summary)
    df['storage_mb'] = df['storage_bytes'] / 1_000_000
    for col, title, name in [
        ('median_runtime_sec', 'Median runtime (giây)', 'runtime'),
        ('median_records_per_sec', 'Throughput (records/s)', 'throughput'),
        ('storage_mb', 'Dung lượng Raw LMS (MB)', 'storage'),
        ('speedup_vs_csv', 'Speedup so với CSV (lần)', 'speedup')]:
        fig = px.bar(df, x='scale', y=col, color='format', barmode='group',
                     title=title, category_orders={'scale': ['DEV', 'S', 'M', 'L'], 'format': list(FORMATS)})
        fig.write_html(out / f'{name}.html', include_plotlyjs=True)


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', choices=['ALL', *cfg['scales']], default='ALL')
    args = parser.parse_args()
    if cfg['benchmark']['repeats'] < 3:
        raise ValueError('B.7 yêu cầu ít nhất 3 lượt cho mỗi cấu hình.')
    scales = ['S', 'M', 'L'] if args.scale == 'ALL' else [args.scale]
    # Mỗi lần chạy có thư mục minh chứng riêng; DEV không ghi đè kết quả chính thức.
    run_id = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    out = ROOT / 'results' / 'benchmark' / args.scale / run_id
    out.mkdir(parents=True)
    print('Benchmark output:', out, flush=True)
    start = perf_counter()
    spark = create_spark(cfg, 'Project27_Benchmark_' + args.scale)
    runs = []
    try:
        spark.sparkContext.setLogLevel('WARN')
        spark.range(1).count()  # Khởi tạo JVM/executor bằng action nhỏ, ngoài thời gian query.
        startup_sec = perf_counter() - start
        for scale in scales:
            start = perf_counter()
            manifest = ingest(scale, cfg)
            ingestion_sec = perf_counter() - start
            measure_scale(spark, cfg, scale, manifest, startup_sec, ingestion_sec, out, runs)
    finally:
        spark.stop()
    summary = summarize(runs)
    save_csv(summary, out / 'benchmark_summary.csv')
    make_charts(summary, out)
    if args.scale == 'ALL':
        save_csv(runs, ROOT / 'results/benchmark.csv')
        save_csv(summary, ROOT / 'results/benchmark_summary.csv')
    for row in summary:
        print(row['scale'], row['format'], 'median =', row['median_runtime_sec'],
              'seconds; speedup =', row['speedup_vs_csv'])
    print('PASS Benchmark:', len(runs), 'lượt đo; mọi kết quả tương đương. Output:', out)


if __name__ == '__main__':
    main()
