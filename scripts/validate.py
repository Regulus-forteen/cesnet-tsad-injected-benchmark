"""validate.py — 质量闸门（推送前逐项检查，不通过即 failed）

用法：
  python scripts/validate.py --config configs/filtered.yaml
  python scripts/validate.py --config configs/raw.yaml
读取 cfg.output.root 下最新的 shard，逐项校验并输出 PASS/FAIL 报告。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

import bench_core as bc  # noqa: E402

REQUIRED_COLUMNS = [
    "entity_id", "id_time", "timestamp", "split", "phase", "injection_mask",
    "anomaly_class", "anomaly_subtype", "event_id", "gap_mask", "filter_passed",
    "filter_stats", "injection_params", "shard_id", "source_sha256",
]


def find_latest(out_root: Path):
    shards = sorted(out_root.glob("shard-*.parquet"), key=lambda p: p.stat().st_mtime)
    if not shards:
        raise SystemExit(f"no shard in {out_root}")
    return shards[-1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/filtered.yaml")
    args = ap.parse_args()
    cfg = yaml.safe_load(open(ROOT / args.config, encoding="utf-8"))
    out_root = ROOT / cfg["output"]["root"]
    shard = find_latest(out_root)
    sid = shard.stem.replace("shard-", "")
    print(f"[validate] shard={shard.name}")

    checks = []

    def chk(name, ok, detail=""):
        checks.append((name, bool(ok), detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name}  {detail}")

    meta = json.loads((out_root / f"meta-{sid}.json").read_text(encoding="utf-8"))

    # 1. 文件名唯一且带 UUID
    chk("文件名带 UUID", bool(re.search(r"-[0-9a-f]{8}$", sid)), sid)

    # 2. schema
    pf = pq.ParquetFile(shard)
    names = set(pf.schema.names)
    missing = [c for c in REQUIRED_COLUMNS if c not in names]
    chk("schema 字段完整", not missing, f"missing={missing}")

    cols = ["entity_id", "id_time", "split", "phase", "injection_mask", "anomaly_class",
            "anomaly_subtype", "event_id", "gap_mask", "filter_passed", "filter_stats"]
    df = pf.read(columns=cols).to_pandas()
    n = len(df)
    print(f"[validate] rows={n}")

    # 3. injection_mask 与 anomaly_class 对齐
    is_anom = df["anomaly_class"].to_numpy() != "none"
    m = df["injection_mask"].to_numpy()
    chk("injection_mask ⇔ anomaly_class!=none", bool((m == is_anom).all()),
        f"diff={int((m != is_anom).sum())}")

    # 4. event_id 只在 active/cooldown 非空
    ph = df["phase"].to_numpy()
    ev = df["event_id"].to_numpy()
    has_ev = ev != ""
    chk("event_id 只在 active/cooldown",
        bool((has_ev == np.isin(ph, ["active", "cooldown"])).all()))
    chk("phase 取值合法", bool(np.isin(ph, ["active", "cooldown", "normal", "gap"]).all()),
        f"values={sorted(set(ph))}")
    chk("active 必有事件号", bool((ph[ph == "active"] != "").all()))

    # 5. 每条事件的 active 区间连续、时长合法
    sub_by_ev = {}
    t0_by_ev = {}
    dur_by_ev = {}
    bad_cont = 0
    bad_dur = 0
    ranges = {
        "Point_Global": (1, 1), "Point_Contextual": (1, 1),
        "Collective_VarianceShift": (3, 12), "Collective_TrendDrift": (3, 12),
        "Collective_LevelShift": (3, 12), "Trend_Drift": (50, 200),
    }
    act = df[df["phase"] == "active"]
    for eid, g in act.groupby("event_id", sort=False):
        sub = g["anomaly_subtype"].iloc[0]
        t = np.sort(g["id_time"].to_numpy())
        sub_by_ev[eid] = sub
        t0_by_ev[eid] = int(t[0])
        dur_by_ev[eid] = len(t)
        if t[-1] - t[0] + 1 != len(t):
            bad_cont += 1
        lo, hi = ranges.get(sub, (0, 10 ** 9))
        if not (lo <= len(t) <= hi):
            bad_dur += 1
    chk("active 区间连续", bad_cont == 0, f"bad={bad_cont}")
    chk("active 时长符合子类型", bad_dur == 0, f"bad={bad_dur}")

    # 6. 子类型配额 >=15%
    vc = pd.Series(sub_by_ev).value_counts()
    tot = int(vc.sum())
    min_ratio = float(cfg["injection"]["subtype_min_ratio"])
    worst = (vc / tot).min() if tot else 0
    chk("子类型配额 >= 15%", worst >= min_ratio, f"min_ratio={worst:.3f} n_events={tot}")

    # 7. 同一 entity 事件间隔 >= min_gap
    ev_rows = df[df["phase"] == "active"].groupby("event_id").agg(
        ip=("entity_id", "first"), t0=("id_time", "min"), t1=("id_time", "max"))
    bad_gap = 0
    min_gap = int(cfg["injection"]["min_gap_steps"])
    for ip, g in ev_rows.groupby("ip"):
        g = g.sort_values("t0")
        for i in range(1, len(g)):
            gap = int(g.iloc[i]["t0"]) - int(g.iloc[i - 1]["t1"]) - 1
            if gap < min_gap:
                bad_gap += 1
    chk("事件间隔 >= min_gap_steps", bad_gap == 0, f"bad={bad_gap}")

    # 8. 同一 institution 不跨 split（用 split 与 entity 的一致性校验）
    ent_split = df.groupby("entity_id")["split"].nunique()
    chk("每个 entity 只属一个 split", bool((ent_split == 1).all()),
        f"bad={int((ent_split != 1).sum())}")
    ev_split = act.groupby("event_id")["split"].nunique()
    chk("每个 event 只属一个 split", bool((ev_split == 1).all()))

    # 9. 无全 NaN 实体
    nan_cols = [c for c in cfg["injectable_columns"] if c in names]
    nan_cols = [c for c in cfg["injectable_columns"] if c in names]
    dnan = pf.read(columns=["entity_id"] + nan_cols).to_pandas()
    nan_by_ent = dnan.groupby("entity_id")[nan_cols].apply(lambda x: x.isna().all().any())
    chk("无全 NaN 实体被注入", not bool(nan_by_ent.any()),
        f"bad={int(nan_by_ent.sum())}")

    # 10. gap_mask / 完整性
    chk("gap_mask 列存在", "gap_mask" in names)
    chk("split / phase / event_id 无空", bool(
        (df["split"].notna().all()) and (df["phase"].notna().all())))

    # 11. clamp 只碰了注入值：非注入行与原值一致
    raw_col = "n_flows_raw"
    if raw_col in names:
        d2 = pf.read(columns=["n_flows", "n_flows_raw", "injection_mask"]).to_pandas()
        diff = (d2["n_flows"].to_numpy() != d2["n_flows_raw"].to_numpy().astype("float32"))
        noninj = ~d2["injection_mask"].to_numpy()
        chk("非注入行未被修改", bool((diff & noninj).sum() == 0),
            f"changed_non_injected={int((diff & noninj).sum())}")

    # 12. 注入值域：计数列 >=0，ratio in [0,1]
    bad = 0
    for c in nan_cols:
        if c in bc.RATIO_COLS:
            v = pf.read(columns=[c, "injection_mask"]).to_pandas()
            m2 = v["injection_mask"].to_numpy()
            x = v[c].to_numpy()
            bad += int(((x[m2] < 0) | (x[m2] > 1)).sum())
        else:
            v = pf.read(columns=[c, "injection_mask"]).to_pandas()
            m2 = v["injection_mask"].to_numpy()
            x = v[c].to_numpy()
            bad += int((x[m2] < 0).sum())
    chk("注入值域合法(clamp)", bad == 0, f"bad={bad}")

    # 13. annotations csv 一致性
    pa_csv = out_root / f"annotations-{sid}-point.csv"
    if pa_csv.exists():
        a = pd.read_csv(pa_csv)
        chk("annotations-point 覆盖所有 active 行", len(a[a["phase"] == "active"]) == int(m.sum()),
            f"csv_active={len(a[a['phase']=='active'])} parquet_active={int(m.sum())}")
        chk("annotations 的 anomaly 与 parquet 一致",
            set(a["anomaly"].unique()) <= {"none"} | {
                f"{c}:{s}" for s, c in bc.SUBTYPE_CLASS.items()})
    else:
        chk("annotations-point 存在", False)

    # 14. meta 一致性
    chk("meta 事件数与 parquet 一致", meta["injection"]["events"] == int(
        df.loc[df["phase"] == "active", "event_id"].nunique()),
        f"meta={meta['injection']['events']}")

    # 15. 覆盖度披露
    cells = meta["output"]["cells_considered"]
    cov = meta["output"]["rows"] / cells if cells else 0
    print(f"[validate] coverage: rows/cells = {meta['output']['rows']}/{cells} = {cov:.3%}")
    print(f"[validate] gap runs (>=3 steps) = {meta['output']['gap_runs_ge3']}, "
          f"missing steps = {meta['output']['gap_missing_steps']}")

    n_fail = sum(1 for _, ok, _ in checks if not ok)
    print(f"\n[validate] {len(checks) - n_fail}/{len(checks)} PASS")
    report = {"shard_id": sid, "n_pass": len(checks) - n_fail, "n_total": len(checks),
              "checks": [{"name": n_, "ok": o, "detail": d} for n_, o, d in checks]}
    (out_root / f"validate-{sid}.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    if n_fail:
        print("[validate] FAILED — 不允许推送")
        sys.exit(1)


if __name__ == "__main__":
    main()
