"""annotate_tszoo.py — 把分片标注走 cesnet-tszoo 官方标注体系校验一遍

路线（见 docs/protocol.md §9）：
  生成 CSV → import_annotations(identifier=...) → get_annotations() 检查
          → save_annotations() 导出

用法：
  python scripts/annotate_tszoo.py --config configs/filtered.yaml
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

import pandas as pd
import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

TSZOO_ROOT = ROOT / "tszoo_root"


def latest(out_root: Path, pat: str):
    files = sorted(out_root.glob(pat), key=lambda p: p.stat().st_mtime)
    if not files:
        raise SystemExit(f"no {pat} in {out_root}")
    return files[-1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/filtered.yaml")
    args = ap.parse_args()
    cfg = yaml.safe_load(open(ROOT / args.config, encoding="utf-8"))
    out_root = ROOT / cfg["output"]["root"]

    point_csv = latest(out_root, "annotations-*-point.csv")
    series_csv = latest(out_root, "annotations-*-series.csv")
    sid = latest(out_root, "shard-*.parquet").stem.replace("shard-", "")
    print(f"[tszoo] shard={sid}")

    anno_dir = TSZOO_ROOT / "tszoo" / "annotations"
    anno_dir.mkdir(parents=True, exist_ok=True)
    pid = f"{sid}-point"
    sidf = f"{sid}-series"
    shutil.copyfile(point_csv, anno_dir / f"{pid}.csv")
    shutil.copyfile(series_csv, anno_dir / f"{sidf}.csv")
    print(f"[tszoo] copied -> {anno_dir}")

    from cesnet_tszoo.datasets import CESNET_TimeSeries24
    from cesnet_tszoo.utils.enums import AnnotationType, SourceType, AgreggationType, DatasetType

    data_root = str(TSZOO_ROOT) + os.sep
    ds = CESNET_TimeSeries24.get_dataset(
        data_root,
        source_type=SourceType.IP_ADDRESSES_SAMPLE,
        aggregation=AgreggationType.AGG_10_MINUTES,
        dataset_type=DatasetType.TIME_BASED,
        check_errors=False,
    )
    print("[tszoo] dataset loaded:", type(ds).__name__)

    ds.import_annotations(identifier=pid, enforce_ids=True)
    print("[tszoo] imported point annotations")
    ds.import_annotations(identifier=sidf, enforce_ids=True)
    print("[tszoo] imported series annotations")

    a = ds.get_annotations(on=AnnotationType.BOTH)
    print("[tszoo] get_annotations(BOTH): rows=%d cols=%s" % (len(a), list(a.columns)))
    print(a.head(5).to_string())

    b = ds.get_annotations(on=AnnotationType.TS_ID)
    print("[tszoo] get_annotations(TS_ID): rows=%d cols=%s" % (len(b), list(b.columns)))
    print(b.head(5).to_string())

    out_id = f"{sid}-roundtrip"
    ds.save_annotations(identifier=out_id, on=AnnotationType.BOTH, force_write=True)
    saved = anno_dir / f"{out_id}.csv"
    print("[tszoo] save_annotations ->", saved, saved.exists())

    df = pd.read_csv(saved)
    summary = {
        "shard_id": sid,
        "tszoo_roundtrip_csv": str(saved),
        "rows_BOTH": int(len(a)),
        "rows_TS_ID": int(len(b)),
        "columns_BOTH": list(a.columns),
        "columns_TS_ID": list(b.columns),
        "anomaly_values": sorted(map(str, df.iloc[:, 2].dropna().unique()))[:12] if df.shape[1] > 2 else [],
        "n_points_roundtrip": int(len(df)),
    }
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    (out_root / f"tszoo-{sid}.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
