"""Đánh giá lớp dương (label = 1) trên tập Test có nhãn."""
from pyspark.sql import functions as F
from pyspark.ml.evaluation import BinaryClassificationEvaluator


def safe_div(a, b):
    return a / b if b else 0.0


def evaluate(df, name, prediction_col, score_col):
    # df phải là tập test có đủ hai lớp; không dùng các mẫu thiếu nhãn.
    actual, pred = F.col('label'), F.col(prediction_col)
    counts = df.agg(
        F.count(F.when((actual == 1) & (pred == 1), 1)).alias('tp'),
        F.count(F.when((actual == 0) & (pred == 1), 1)).alias('fp'),
        F.count(F.when((actual == 0) & (pred == 0), 1)).alias('tn'),
        F.count(F.when((actual == 1) & (pred == 0), 1)).alias('fn'),
        F.count('*').alias('n')).first()
    tp, fp, tn, fn, n = [counts[c] for c in ['tp', 'fp', 'tn', 'fn', 'n']]
    if tp + fp + tn + fn != n or not (tp + fn and tn + fp):
        raise ValueError('Tập đánh giá thiếu lớp hoặc có nhãn/dự báo không hợp lệ.')
    precision, recall = safe_div(tp, tp + fp), safe_div(tp, tp + fn)
    evaluator = BinaryClassificationEvaluator(labelCol='label', rawPredictionCol=score_col, numBins=0)
    return {'model': name, 'test_rows': n, 'tp': tp, 'fp': fp, 'tn': tn, 'fn': fn,
            'precision': precision, 'recall': recall, 'f1': safe_div(2 * precision * recall, precision + recall),
            'pr_auc': evaluator.setMetricName('areaUnderPR').evaluate(df),
            'roc_auc': evaluator.setMetricName('areaUnderROC').evaluate(df),
            'accuracy': safe_div(tp + tn, n), 'positive_rate': safe_div(tp + fn, n),
            'score_type': 'continuous' if name == 'Logistic Regression' else 'binary_rule'}
