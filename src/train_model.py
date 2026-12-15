"""F04: huấn luyện, đánh giá và lưu Logistic Regression + Baseline F03."""
import argparse
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.functions import vector_to_array
from src.spark_session import ROOT, load_config, load_manifest, hdfs_base, create_spark
from src.feature_engineering import FEATURES, KEYS, build_features, attach_labels, assign_split, cutoff_epoch
from src.evaluate_model import evaluate
from src.clean_data import save_csv


def split_statistics(df):
    return df.groupBy('split', 'label').agg(F.count('*').alias('rows'),
                                           F.countDistinct('student_id').alias('students'))


def fit_model(train, threshold):
    # Chỉ fit imputer và mô hình trên tập Train có nhãn.
    stages = []
    inputs = FEATURES.copy()
    if train.filter(F.col('on_time_rate').isNotNull()).limit(1).count():
        stages.append(Imputer(strategy='median', inputCols=['on_time_rate'], outputCols=['rate_filled']))
        inputs[inputs.index('on_time_rate')] = 'rate_filled'
    else:
        # Trường hợp toàn bộ train không có bài đến hạn: bỏ feature tỷ lệ.
        # no_assignment_due vẫn biểu diễn trạng thái thiếu dữ liệu.
        inputs.remove('on_time_rate')
    stages.append(VectorAssembler(inputCols=inputs, outputCol='features'))
    stages.append(LogisticRegression(maxIter=50, regParam=0.01, threshold=threshold,
                                     standardization=True, family='binomial'))
    return Pipeline(stages=stages).fit(train)


def run_ml(spark, cfg, scale, manifest):
    base = hdfs_base(cfg, scale)
    remote = json.loads(spark.read.text(base + '/manifest.json', wholetext=True).first()['value'])
    if remote != manifest:
        raise RuntimeError('Manifest HDFS khác local.')
    ml = cfg['ml']
    if ml['cutoff_week'] != 6 or ml['final_score_lt'] != 4:
        raise ValueError('Không được thay đổi cutoff và ngưỡng điểm của đề bài.')
    seed = manifest['seed']
    serving = base + '/serving/'
    result_dir = ROOT / 'results' / 'ml' / scale
    result_dir.mkdir(parents=True, exist_ok=True)

    tables = [spark.read.parquet(base + '/clean/' + t)
              for t in ('lms', 'enrollment', 'assignment', 'submission')]
    features = build_features(spark, *tables, manifest, weeks=ml['cutoff_week'])
    # Materialize X trước khi nối nhãn, tránh tính lại hàng triệu sự kiện khi fit.
    features.write.mode('overwrite').parquet(serving + 'student_features')
    features = spark.read.parquet(serving + 'student_features')
    outcome = spark.read.parquet(base + '/clean/outcome')
    data = assign_split(attach_labels(features, outcome), seed, ml['train_fraction'])
    data.write.mode('overwrite').parquet(serving + 'model_dataset')
    data = spark.read.parquet(serving + 'model_dataset')
    stats = split_statistics(data)
    stats.orderBy('split', 'label').show(truncate=False)
    stats.write.mode('overwrite').parquet(serving + 'model_split_stats')
    save_csv([r.asDict() for r in stats.orderBy('split', 'label').collect()], result_dir / 'split_stats.csv')
    # Tổng số sinh viên duy nhất mỗi tập (không cộng các nhóm nhãn vì một SV có nhiều lớp).
    totals = data.groupBy('split').agg(F.countDistinct('student_id').alias('students'),
                                      F.count('*').alias('rows'), F.count('label').alias('labeled_rows'))
    totals.show()
    totals.write.mode('overwrite').parquet(serving + 'model_split_totals')
    save_csv([r.asDict() for r in totals.orderBy('split').collect()], result_dir / 'split_totals.csv')

    overlap = (data.filter("split = 'train'").select('student_id').distinct()
               .join(data.filter("split = 'test'").select('student_id').distinct(), 'student_id').count())
    if overlap:
        raise RuntimeError('Student_id xuất hiện đồng thời trong Train và Test.')
    print('PASS: Train/Test student overlap =', overlap)
    train = data.filter("split = 'train' AND label IS NOT NULL")
    test = data.filter("split = 'test' AND label IS NOT NULL")
    for name, frame in [('Train', train), ('Test', test)]:
        if frame.select('label').distinct().count() != 2:
            raise RuntimeError(name + ' không có đủ hai lớp nhãn.')

    model = fit_model(train, ml['threshold'])
    model_path = base + '/models/logistic_regression'
    model.write().overwrite().save(model_path)
    # Đọc lại model đã lưu, dùng cho dự báo tất cả đăng ký tại cutoff.
    model = PipelineModel.load(model_path)
    predictions = model.transform(data)
    predictions = predictions.withColumn('risk_score', vector_to_array('probability')[1])
    predictions = predictions.withColumn('baseline_score', F.col('baseline_prediction').cast('double'))
    predictions = predictions.withColumn('prediction', F.col('prediction').cast('int'))
    predictions = predictions.select(*KEYS, 'prediction_cutoff', 'split', 'label', 'prediction',
                                     'risk_score', 'baseline_prediction', 'baseline_score')
    predictions.write.mode('overwrite').parquet(serving + 'model_predictions')
    predictions = spark.read.parquet(serving + 'model_predictions')
    evaluation = predictions.filter("split = 'test' AND label IS NOT NULL")
    metrics = [evaluate(evaluation, 'Logistic Regression', 'prediction', 'risk_score'),
               evaluate(evaluation, 'Baseline F03', 'baseline_prediction', 'baseline_score')]
    if metrics[0]['test_rows'] != test.count():
        raise RuntimeError('Số mẫu đánh giá không khớp tập Test.')
    metric_df = spark.createDataFrame(metrics)
    metric_df.write.mode('overwrite').parquet(serving + 'model_metrics')
    save_csv(metrics, result_dir / 'model_metrics.csv')
    metric_df.select('model', 'precision', 'recall', 'f1', 'pr_auc', 'roc_auc', 'accuracy').show(truncate=False)
    metric_df.select('model', 'tp', 'fp', 'tn', 'fn', 'test_rows').show(truncate=False)
    predictions.groupBy('split', 'prediction').count().show()
    predictions.filter('prediction = 1').orderBy(F.desc('risk_score'), *KEYS).show(10, truncate=False)

    assembler = model.stages[-2]
    classifier = model.stages[-1]
    metadata = {'scale': scale, 'seed': seed, 'cutoff_week': 6,
                'cutoff_utc_exclusive': datetime.fromtimestamp(cutoff_epoch(manifest), timezone.utc).isoformat(),
                'feature_columns': FEATURES, 'assembler_inputs': assembler.getInputCols(),
                'threshold': ml['threshold'], 'train_fraction_target': ml['train_fraction'],
                'max_iter': classifier.getMaxIter(), 'reg_param': classifier.getRegParam(),
                'train_test_student_overlap': overlap, 'baseline': 'Any F03 ALERT before cutoff',
                'evaluation': 'Labeled test only; retrospective simulation, not a prospective deployment.',
                'score_note': 'LR score not calibrated; baseline PR-AUC uses only 0/1 score.',
                'imputation': 'Train median' if len(model.stages) == 3 else 'Rate excluded: all train values null'}
    text = json.dumps(metadata, ensure_ascii=False, indent=2)
    (result_dir / 'model_config.json').write_text(text, encoding='utf-8')
    spark.createDataFrame([(text,)], ['value']).write.mode('overwrite').text(base + '/models/model_config')
    print('PASS F04:', scale, 'model =', model_path)


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    spark = create_spark(cfg, 'Project27_F04_' + args.scale)
    try:
        run_ml(spark, cfg, args.scale, load_manifest(args.scale))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
