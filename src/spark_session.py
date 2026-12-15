"""Cấu hình dùng chung cho pipeline Spark."""
import json
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
TABLES = ('enrollment', 'assignment', 'submission', 'outcome', 'lms')


def load_config():
    return json.loads((ROOT / 'configs/config.json').read_text(encoding='utf-8'))


def load_manifest(scale):
    return json.loads((ROOT / 'data' / scale / 'manifest.json').read_text(encoding='utf-8'))


def hdfs_base(cfg, scale):
    if scale not in cfg['scales']:
        raise ValueError('Quy mô không hợp lệ.')
    uri = cfg['hdfs_uri'].rstrip('/')
    if not uri.startswith('hdfs://'):
        raise ValueError('Pipeline yêu cầu HDFS.')
    return uri + cfg['hdfs_root'].rstrip('/') + '/' + scale


def create_spark(cfg, name):
    s = cfg['spark']
    return (SparkSession.builder.appName(name).master(s['master'])
            .config('spark.driver.memory', s['driver_memory'])
            .config('spark.sql.shuffle.partitions', s['shuffle_partitions'])
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.ansi.enabled', 'false')
            .config('spark.sql.csv.parser.columnPruning.enabled', 'false')
            .getOrCreate())
