"""baseline_zscore.py — 最小 baseline：滚动窗口 30 步 + 3σ 阈值

在注入数据上输出 precision / recall / F1（README 放这份数字，证明数据集可评估）。
评估默认排除 cooldown（与 protocol §4.2 一致）。

用法：
  python scripts/baseline_zscore.py --config configs/filtered.yaml
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent

WINDOW = 30
THRESHOLD = 3.0


def rolling_zflag(x: np.ndarray, window: int = WINDOW, thr: float = THRESHOLD) -> np.ndarray:
    """对单实体单列做滚动 z-score 判定（只用历史窗口，不含当前点）"""
    n = len(x)
    flag = np.zeros(n, dtype=bool)
    if n < window + 1:
        return flag
    xx = x.astype(np.float64)
    c1 = np.concatenate(([0.0], np.cumsum(xx)))
    c2 = np.concatenate(([0.0], np.cumsum(xx * xx)))
    # 对位置 i，窗口为 [i-window, i-1]
    i = np.arange(window, n)
    hi = i
    lo = i - window
    s1 = c1[hi] - c1[lo]
    s2 = c2[hi] - c2[lo]
    mean = s1 / window
    var = np.maximum(s2 / window - mean * mean, 0.0)
    sd = np.sqrt(var)
    with np.errstate(divide="ignore", invalid="ignore"):
        z = np.abs(xx[i] - mean) / sd
    z = np.nan_to_num(z, nan=0.0, posinf=0.0, neginf=0.0)
    flag[i] = z > thr
    return flag


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/filtered.yaml")
    args = ap.parse_args()
    cfg = yaml.safe_load(open(ROOT / args.config, encoding="utf-8"))
    out_root = ROOT / cfg["output"]["root"]
    shard = sorted(out_root.glob("shard-*.parquet"), key=lambda p: p.stat().st_mtime)[-1]
    sid = shard.stem.replace("shard-", "")
    cols = cfg["injectable_columns"]

    df = pq.read_table(
        shard, columns=["entity_id", "id_time", "split", "phase", "injection_mask",
                        "anomaly_subtype"] + cols).to_pandas()
    print(f"[baseline] shard={sid} rows={len(df)} window={WINDOW} thr={THRESHOLD}")

    pred = np.zeros(len(df), dtype=bool)
    for eid, idx in df.groupby("entity_id", sort=False).indices.items():
        sub = df.iloc[idx]
        order = np.argsort(sub["id_time"].to_numpy())
        idx_sorted = idx[order]
        for c in cols:
            x = df[c].to_numpy()[idx_sorted]
            pred[idx_sorted] |= rolling_zflag(x)

    y = df["injection_mask"].to_numpy()
    phase = df["phase"].to_numpy()
    split = df["split"].to_numpy()
    keep = phase != "cooldown"           # 评估排除 cooldown
    print(f"[baseline] eval rows={int(keep.sum())} "
          f"(excluded cooldown={int((~keep).sum())})")

    def metrics(mask, yy=None):
        y_ = y if yy is None else yy
        tp = int((pred[mask] & y_[mask]).sum())
        fp = int((pred[mask] & ~y_[mask]).sum())
        fn = int((~pred[mask] & y_[mask]).sum())
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        return {"tp": tp, "fp": fp, "fn": fn, "precision": round(prec, 4),
                "recall": round(rec, 4), "f1": round(f1, 4)}

    res = {"shard_id": sid, "window": WINDOW, "threshold": THRESHOLD,
           "eval_excludes": ["cooldown"], "overall": metrics(keep)}
    for sp in ("train", "val", "test"):
        m = keep & (split == sp)
        if m.sum():
            res[sp] = metrics(m)

    sub = df["anomaly_subtype"].to_numpy()
    per_sub = {}
    for s in sorted(set(sub) - {"none"}):
        ys = (sub == s)
        per_sub[s] = metrics(keep, ys)      # 该子类型当正类，在全体评估行上算
    res["per_subtype"] = per_sub
    res["prevalence_eval"] = round(float(y[keep].mean()), 6)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    (out_root / f"baseline-{sid}.json").write_text(
        json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
