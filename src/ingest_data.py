"""Kiểm chứng manifest rồi đưa dữ liệu gốc lên HDFS Raw."""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path
from src.spark_session import ROOT, load_config, hdfs_base, TABLES


def hdfs(*args, capture=False):
    return subprocess.run(['hdfs', 'dfs', *args], check=True, text=True,
                          capture_output=capture)


def exists(path):
    result = subprocess.run(['hdfs', 'dfs', '-test', '-e', path])
    return result.returncode == 0


def verify_local(folder, manifest):
    listed = {x['path'] for x in manifest['files']}
    actual = {p.relative_to(folder).as_posix() for p in folder.rglob('*.csv')}
    if listed != actual or len(listed) != manifest['file_count']:
        raise ValueError('Danh sách file CSV không khớp manifest.')
    for info in manifest['files']:
        path = folder / info['path']
        if path.stat().st_size != info['bytes']:
            raise ValueError(f'Sai dung lượng: {path}')
        with path.open('rb') as f:
            digest = hashlib.file_digest(f, 'sha256').hexdigest()
        if digest != info['sha256']:
            raise ValueError(f'Sai checksum: {path}')


def ingest(scale, cfg):
    folder = ROOT / 'data' / scale
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    if manifest['n'] != cfg['scales'][scale]:
        raise ValueError('Số dòng LMS không đúng quy mô đã chọn.')
    verify_local(folder, manifest)
    base = hdfs_base(cfg, scale)
    if exists(base + '/manifest.json'):
        remote = json.loads(hdfs('-cat', base + '/manifest.json', capture=True).stdout)
        if remote != manifest:
            raise ValueError('Raw trên HDFS khác manifest. Không tự ghi đè dữ liệu gốc.')
        for table in TABLES:
            if not exists(base + '/raw/' + table):
                raise RuntimeError('Thiếu bảng Raw trên HDFS: ' + table)
        print('Raw đã tồn tại và manifest khớp; tái sử dụng:', base)
        return manifest
    if exists(base):
        raise RuntimeError('Thư mục HDFS đã tồn tại nhưng chưa có manifest: ' + base)
    staging = base + '_ingesting'
    if exists(staging):
        raise RuntimeError('Có thư mục ingestion dở dang: ' + staging)
    hdfs('-mkdir', '-p', staging)
    # Ground truth tách riêng, không được dùng trong logic F01 hoặc F04.
    for name in ('raw', 'ground_truth', 'manifest.json'):
        hdfs('-put', str(folder / name), staging + '/')
    hdfs('-mv', staging, base)
    print('PASS: Ingestion hoàn thành:', base)
    hdfs('-du', '-h', base)
    return manifest


def main():
    cfg = load_config()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', required=True, choices=cfg['scales'])
    args = parser.parse_args()
    ingest(args.scale, cfg)


if __name__ == '__main__':
    main()
