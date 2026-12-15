"""F03: cảnh báo ít tương tác trong hai tuần liên tiếp."""
import argparse
from pyspark.sql import Window, functions as F
from src.spark_session import load_config, hdfs_base, create_spark


def alert_status(weekly):
    # Không biến NA thành 0; ngưỡng đề bài là <2 và <50%.
    df = weekly.withColumn('low_engagement', F.when(F.col('assignment_due') > 0,
                        (F.col('active_days') < 2) & (F.col('on_time_rate') < 0.5)))
    window = Window.partitionBy('student_id', 'section_id').orderBy('week')
    df = (df.withColumn('previous_week', F.lag('week').over(window))
          .withColumn('previous_low', F.lag('low_engagement').over(window)))
    alert = (F.col('low_engagement') & F.col('previous_low') &
             (F.col('week') - F.col('previous_week') == 1))
    return (df.withColumn('alert_status', F.when(F.col('low_engagement').isNull(), 'NA')
                          .when(alert, 'ALERT').when(F.col('low_engagement'), 'LOW').otherwise('NORMAL'))
            .drop('previous_low'))


def student_alerts(weekly):
    return (alert_status(weekly).filter("alert_status = 'ALERT'")
            .withColumn('reason', F.lit('Hai tuần liên tiếp: active_days < 2 và on_time_rate < 50%')))


def run_alert(spark, cfg, scale):
    base = hdfs_base(cfg, scale)
    weekly = spark.read.parquet(base + '/serving/weekly_student_metrics')
    status = alert_status(weekly)
    status.write.mode('overwrite').parquet(base + '/serving/weekly_alert_status')
    alerts = (spark.read.parquet(base + '/serving/weekly_alert_status').filter("alert_status = 'ALERT'")
              .withColumn('reason', F.lit('Hai tuần liên tiếp: active_days < 2 và on_time_rate < 50%')))
    alerts.write.mode('overwrite').parquet(base + '/serving/student_alerts')
    print('PASS F03:', scale, 'Số lượt cảnh báo =', alerts.count())
    alerts.select('student_id', 'section_id', 'week', 'active_days', 'on_time_rate').show(10)


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    spark = create_spark(cfg, 'Project27_F03_' + args.scale)
    try:
        run_alert(spark, cfg, args.scale)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
