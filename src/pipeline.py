"""Pipeline batch Giai đoạn 4: Ingestion -> F01 -> F02 -> F03."""
import argparse
from src.spark_session import load_config, create_spark
from src.ingest_data import ingest
from src.clean_data import run_clean
from src.analytics import run_analytics
from src.alert import run_alert


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    manifest = ingest(args.scale, cfg)
    spark = create_spark(cfg, 'Project27_Pipeline_' + args.scale)
    try:
        run_clean(spark, cfg, args.scale, manifest)
        run_analytics(spark, cfg, args.scale, manifest)
        run_alert(spark, cfg, args.scale)
        print('PASS: Giai đoạn 4 hoàn thành:', args.scale)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
