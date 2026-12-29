"""pipeline.py — 分片流水线：读取 → 连续性 → 底噪筛选 → 注入 → 输出

用法：
  python scripts/pipeline.py --config configs/filtered.yaml [--max-entities N] [--seed S]
  python scripts/pipeline.py --config configs/raw.yaml

输出（cfg.output.root）：
  shard-<shard_id>.parquet
  annotations-<shard_id>-point.csv
  annotations-<shard_id>-series.csv
  gaps-<shard_id>.csv
  meta-<shard_id>.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

import bench_core as bc  # noqa: E402
import h5io  # noqa: E402

log = logging.getLogger("pipeline")


# --------------------------------------------------------------------------- #
# 工具
# --------------------------------------------------------------------------- #
def cfg_hash(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()[:16]


def load_cfg(p: Path) -> dict:
    with open(p, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def jdump(o) -> str:
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"))


def pilot_metrics(dense: np.ndarray, valid_idx: np.ndarray, W: int, col: int,
                  rng: np.random.Generator, per_entity: int = 100):
    """从某实体的合格窗口中随机抽样，计算稳定性指标（用于分位数阈值）"""
    n = min(len(valid_idx), per_entity)
    idx = valid_idx[rng.choice(len(valid_idx), size=n, replace=False)]
    sel = idx[:, None] + np.arange(W)[None, :]
    x = dense[sel, col].astype(np.float64)
    mu = x.mean(axis=1)
    sd = x.std(axis=1)
    cv = sd / np.maximum(np.abs(mu), 1e-9)
    dr = np.abs(np.diff(x, axis=1)).mean(axis=1) / np.maximum(np.abs(mu), 1e-9)
    ac = bc._autocorr1(x)
    return cv, dr, ac


def span_pass(dense: np.ndarray, t0: int, d: int, W: int, gmean, gstd,
              stability_col: int, cfg: dict, n_check: int = 5) -> bool:
    """Trend_Drift 长跨度：在跨度内抽查 n_check 个 W 步子窗口，全部通过才算合格"""
    starts = np.unique(np.linspace(t0, t0 + d - W, num=n_check).astype(int))
    wins = np.empty((len(starts), dense.shape[1], W), dtype=np.float32)
    for i, s in enumerate(starts):
        wins[i] = dense[s:s + W].T
    stats = bc.window_stats(wins, gmean, gstd, stability_col)
    ok, _ = bc.filter_mask(stats, cfg)
    return bool(ok.all())


# --------------------------------------------------------------------------- #
# 主流程
# --------------------------------------------------------------------------- #
def run(cfg_path: Path, seed: int = 20261229, max_entities: int = 0, skip_sha: bool = False):
    cfg = load_cfg(cfg_path)
    mode = cfg["mode"]
    W = int(cfg["continuity"]["window_len_steps"])
    guard = int(cfg["continuity"]["guard_steps"])
    cols = list(cfg["injectable_columns"])
    stability_col = cols.index("n_flows")
    rng = np.random.default_rng(seed)

    out_root = ROOT / cfg["output"]["root"]
    out_root.mkdir(parents=True, exist_ok=True)
    shard_id = f"{cfg['shard_tag']}-{uuid.uuid4().hex[:8]}"

    h5 = ROOT / cfg["source"]["h5_path"]
    log.info("h5=%s", h5)
    if cfg["source"].get("verify_sha256", True) and not skip_sha:
        ok = h5io.verify_sha256(str(h5), cfg["source"]["expected_sha256"])
        log.info("sha256 verify: %s", ok)
        if not ok:
            raise SystemExit("SHA256 校验失败，不进入处理")
    source_sha = cfg["source"]["expected_sha256"]

    id_time_axis, times = h5io.read_time_axis(str(h5))
    n_times = int(len(id_time_axis))
    src_type = cfg["source"]["source_type"]
    id_name = h5io.id_name_for(src_type)
    ids = h5io.read_identifiers(str(h5), src_type)
    ranges = h5io.read_id_ranges(str(h5), src_type)
    rel = h5io.read_ids_relationship(str(h5))
    table = h5io.read_table(str(h5), source_type=src_type)
    log.info("source_type=%s id_name=%s n_times=%d n_entities=%d n_rows=%d",
             src_type, id_name, n_times, len(ids), len(table))

    rng_by_ip = {int(r[id_name]): (int(r["start"]), int(r["end"])) for r in ranges}
    if src_type in ("institutions", "institution_subnets"):
        # 实体本身就是分组键（ids_relationship 只有 ip -> institution 的映射，用不上）
        inst_by_ip = {int(x): int(x) for x in ids}
    elif rel is not None:
        inst_by_ip = {int(r["id_ip"]): int(r["id_institution"]) for r in rel}
    else:
        inst_by_ip = {int(x): int(x) for x in ids}

    ent_ids = [int(x) for x in ids]
    if max_entities:
        ent_ids = ent_ids[:max_entities]

    # ---------------- 连续性筛选 ----------------
    continuity = {"eligible": [], "ineligible": {}, "n_entities": len(ent_ids)}
    for ip in ent_ids:
        st, en = rng_by_ip[ip]
        obs, dense, _ = bc.project_entity(table, st, en, cols, n_times)
        runs = bc.runs_of(obs)
        max_run = max([l for _, l in runs], default=0)
        if max_run < W:
            continuity["ineligible"][ip] = "max_run_lt_W"
        else:
            continuity["eligible"].append(ip)
    log.info("continuity eligible=%d / %d", len(continuity["eligible"]), len(ent_ids))

    # ---------------- 稳定性阈值（pilot 分位数） ----------------
    stab_cfg = cfg["filter"]["stability"]
    fixed = stab_cfg.get("fixed") or {}
    need_pilot = cfg["filter"]["enabled"] and any(
        (fixed.get(m) or [None, None])[0] is None for m in stab_cfg["metrics"]
    )
    if need_pilot:
        samples = {"cv": [], "diff_ratio": [], "autocorr1": []}
        pilot_ents = continuity["eligible"]
        if len(pilot_ents) > 120:
            pilot_ents = list(rng.choice(pilot_ents, size=120, replace=False))
        for ip in pilot_ents:
            st, en = rng_by_ip[ip]
            obs, dense, _ = bc.project_entity(table, st, en, cols, n_times)
            valid_idx, _ = bc.window_arrays(dense, obs, W)
            if len(valid_idx) == 0:
                continue
            cv, dr, ac = pilot_metrics(dense, valid_idx, W, stability_col, rng)
            samples["cv"].append(cv)
            samples["diff_ratio"].append(dr)
            samples["autocorr1"].append(ac)
        lo_q = float(stab_cfg["percentile_low"])
        hi_q = float(stab_cfg["percentile_high"])
        thr = {}
        for m in stab_cfg["metrics"]:
            arr = np.concatenate(samples[m])
            arr = arr[np.isfinite(arr)]
            thr[m] = [float(np.percentile(arr, lo_q)), float(np.percentile(arr, hi_q))]
        cfg["filter"]["stability"]["fixed"] = thr
        stab_cfg["fixed"] = thr
        log.info("stability thresholds (p%.0f/p%.0f): %s", lo_q, hi_q, thr)

    # ---------------- 逐实体筛选 ----------------
    cands: dict = {}
    rej_total = {}
    for n_done, ip in enumerate(continuity["eligible"]):
        st, en = rng_by_ip[ip]
        obs, dense, _ = bc.project_entity(table, st, en, cols, n_times)
        runs = bc.runs_of(obs)
        # 全局统计（仅观测点）
        obs_vals = dense[obs]
        gmean = np.nanmean(obs_vals, axis=0).astype(np.float64)
        gstd = np.nanstd(obs_vals, axis=0).astype(np.float64)
        valid_idx, wins = bc.window_arrays(dense, obs, W)
        if wins is None:
            continue
        stats = bc.window_stats(wins, gmean, gstd, stability_col)
        if cfg["filter"]["enabled"]:
            ok, reasons = bc.filter_mask(stats, cfg)
        else:
            ok = np.ones(len(valid_idx), dtype=bool)
            reasons = {}
        n_pass = int(ok.sum())
        rec = {
            "gmean": gmean,
            "gstd": gstd,
            "n_valid": int(len(valid_idx)),
            "n_pass": n_pass,
            "reject": {k: int(v.sum()) for k, v in reasons.items()},
            "runs": [(int(s), int(l)) for s, l in runs],
            "max_run": int(max([l for _, l in runs], default=0)),
        }
        for k, v in rec["reject"].items():
            rej_total[k] = rej_total.get(k, 0) + v

        if n_pass > 0:
            pidx = valid_idx[ok]
            mu = stats["mu"][ok]
            sd = stats["sd"][ok]
            m = min(50, len(pidx))
            sel = rng.choice(len(pidx), size=m, replace=False)
            rec["windows"] = [
                (int(pidx[i]), mu[i].astype(np.float64), sd[i].astype(np.float64)) for i in sel
            ]
        else:
            rec["windows"] = []

        # Trend_Drift 长跨度候选（默认 50–200 步，需完整连续）
        spans = []
        trend_lo, trend_hi = cfg["injection"]["trend_duration_steps"]
        for rs, rl in runs:
            if rl < trend_lo + 2:
                continue
            for _ in range(2):
                d = int(rng.integers(trend_lo, min(trend_hi, rl - 2) + 1))
                if d < trend_lo:
                    continue
                hi_t0 = rs + rl - 1 - d - 1
                if hi_t0 <= rs:
                    continue
                t0 = int(rng.integers(rs + 1, hi_t0 + 1))
                if cfg["filter"]["enabled"]:
                    if not span_pass(dense, t0, d, W, gmean, gstd, stability_col, cfg):
                        continue
                seg = dense[t0:t0 + d]
                spans.append((t0, d, np.nanmean(seg, axis=0), np.nanstd(seg, axis=0)))
        rec["spans"] = spans
        cands[ip] = rec
        if (n_done + 1) % 100 == 0:
            log.info("scanned %d entities, eligible with windows=%d",
                     n_done + 1, sum(1 for v in cands.values() if v["windows"]))

    usable = [ip for ip, v in cands.items() if v["windows"]]
    npass = np.array([cands[ip]["n_pass"] for ip in cands], dtype=np.int64)
    log.info("usable entities (>=1 passing window): %d", len(usable))
    log.info("n_pass per entity: min=%d p25=%d med=%d p75=%d max=%d ; "
             ">=1:%d >=3:%d >=10:%d >=30:%d",
             int(npass.min()), int(np.percentile(npass, 25)), int(np.median(npass)),
             int(np.percentile(npass, 75)), int(npass.max()),
             int((npass >= 1).sum()), int((npass >= 3).sum()),
             int((npass >= 10).sum()), int((npass >= 30).sum()))
    log.info("rejections: %s", rej_total)

    # ---------------- 事件分配 ----------------
    inj = cfg["injection"]
    cap = len(usable) * int(inj["events_per_entity"][1])
    if inj.get("event_cap", "auto") != "auto":
        cap = min(cap, int(inj["event_cap"]))
    # 每个实体的事件槽位
    slots = []
    for ip in rng.permutation(usable):
        k = int(rng.integers(inj["events_per_entity"][0], inj["events_per_entity"][1] + 1))
        slots.extend([(int(ip), i) for i in range(k)])
    rng.shuffle(slots)
    slots = slots[:cap]

    assigned = {s: 0 for s in bc.SUBTYPES}
    events = []
    ev_by_ip: dict = {}
    cooldown_fn = bc.cooldown_steps
    min_gap = int(inj["min_gap_steps"])

    def can_place(ip, t0, d):
        t1 = t0 + d - 1
        for (a, b, _) in ev_by_ip.get(ip, []):
            if t1 < a:                       # 新事件在前
                if a - t1 - 1 < max(min_gap, cooldown_fn(d)):
                    return False
            elif t0 > b:                     # 新事件在后
                if t0 - b - 1 < max(min_gap, cooldown_fn(b - a + 1)):
                    return False
            else:                            # 与已有事件重叠
                return False
        return True



    def pick_dims(n_dim):
        return np.sort(rng.choice(len(cols), size=n_dim, replace=False))

    for (ip, k_idx) in slots:
        rec = cands[ip]
        # 候选子类型：按"还欠多少"排序
        order = sorted(bc.SUBTYPES, key=lambda s: assigned[s])
        placed = False
        for sub in order:
            if sub == "Trend_Drift":
                if not rec["spans"]:
                    continue
                for _ in range(8):
                    t0, d, mu_s, sd_s = rec["spans"][int(rng.integers(len(rec["spans"])))]
                    if not can_place(ip, t0, d):
                        continue
                    break
                else:
                    continue
                sigma_basis = rec["gstd"]
                k_lo, k_hi = inj["trend_sigma"]
                n_dim = int(rng.integers(inj["collective_min_dimensions"],
                                         inj["perturbed_dimensions"][1] + 1))
                dims = pick_dims(n_dim)
                sign = int(rng.choice([-1, 1]))
                mag = float(rng.uniform(k_lo, k_hi))
                params = dict(subtype=sub, duration=int(d), offset_in_window=0, sign=sign,
                              magnitude=mag, dims=[int(x) for x in dims],
                              sigma_basis=[float(x) for x in sigma_basis],
                              window_mean=[float(x) for x in mu_s],
                              window_start=int(t0), clamp_model="injected_only")
            else:
                if not rec["windows"]:
                    continue
                done = False
                for _ in range(12):
                    s, mu_w, sd_w = rec["windows"][int(rng.integers(len(rec["windows"])))]
                    if sub.startswith("Point_"):
                        d = 1
                    else:
                        d = int(rng.integers(inj["collective_duration_steps"][0],
                                             inj["collective_duration_steps"][1] + 1))
                    lo_t0 = s + guard
                    hi_t0 = s + W - 1 - d
                    if hi_t0 < lo_t0:
                        continue
                    t0 = int(rng.integers(lo_t0, hi_t0 + 1))
                    if not can_place(ip, t0, d):
                        continue
                    done = True
                    break
                if not done:
                    continue
                if sub == "Point_Global":
                    sigma_basis = rec["gstd"]
                    k_lo, k_hi = inj["point_global_sigma"]
                    n_dim = int(rng.integers(inj["perturbed_dimensions"][0],
                                             inj["perturbed_dimensions"][1] + 1))
                elif sub == "Point_Contextual":
                    sigma_basis = sd_w
                    k_lo, k_hi = inj["point_contextual_sigma"]
                    n_dim = int(rng.integers(inj["perturbed_dimensions"][0],
                                             inj["perturbed_dimensions"][1] + 1))
                else:
                    sigma_basis = sd_w
                    k_lo, k_hi = inj["collective_sigma"]
                    n_dim = int(rng.integers(inj["collective_min_dimensions"],
                                             inj["perturbed_dimensions"][1] + 1))
                dims = pick_dims(n_dim)
                sign = int(rng.choice([-1, 1]))
                mag = float(rng.uniform(k_lo, k_hi))
                params = dict(subtype=sub, duration=int(d), offset_in_window=int(t0 - s),
                              sign=sign, magnitude=mag, dims=[int(x) for x in dims],
                              sigma_basis=[float(x) for x in sigma_basis],
                              window_mean=[float(x) for x in mu_w],
                              window_start=int(s), clamp_model="injected_only")
                if sub == "Collective_VarianceShift":
                    lo_f, hi_f = inj["collective_variance_factor"]
                    params["factor"] = float(rng.uniform(lo_f, hi_f))
            ev = {
                "ip": ip,
                "subtype": sub,
                "cls": bc.SUBTYPE_CLASS[sub],
                "t0": int(t0),
                "duration": int(d),
                "params": params,
            }
            ev["event_id"] = f"{cfg['shard_tag']}-e{len(events)+1:05d}"
            events.append(ev)
            ev_by_ip.setdefault(ip, []).append((int(t0), int(t0 + d - 1), sub))
            assigned[sub] += 1
            placed = True
            break
        if not placed:
            continue

    log.info("events=%d  per subtype=%s", len(events), assigned)

    # ---------------- split（id_institution × event_id 双重分组） ----------------
    split_cfg = cfg["split"]
    ev_per_inst: dict = {}
    for ev in events:
        inst = inst_by_ip[ev["ip"]]
        ev_per_inst[inst] = ev_per_inst.get(inst, 0) + 1
    insts = sorted(ev_per_inst)
    n_total = sum(ev_per_inst.values())
    ratio = split_cfg["ratios"]
    want = {
        "train": int(round(n_total * ratio["train"])),
        "val": int(round(n_total * ratio["val"])),
        "test": 0,
    }
    want["test"] = max(0, n_total - want["train"] - want["val"])

    def assign_split(sd):
        r = np.random.default_rng(sd)
        perm = list(r.permutation(insts))
        n_train = int(round(len(perm) * ratio["train"]))
        n_val = int(round(len(perm) * ratio["val"]))
        m = {}
        for i, inst in enumerate(perm):
            m[inst] = "train" if i < n_train else ("val" if i < n_train + n_val else "test")
        counts = {k: 0 for k in ("train", "val", "test")}
        for inst, c in ev_per_inst.items():
            counts[m[inst]] += c
        return m, counts

    split_map, split_counts = assign_split(seed)
    tries = 0
    while min(split_counts.values()) < int(split_cfg["min_events_per_split"]) and tries < int(
        inj.get("max_seed_retry", 20)
    ):
        tries += 1
        split_map, split_counts = assign_split(seed + 1000 * tries)
    log.info("split counts: %s (seed retries=%d)", split_counts, tries)
    if min(split_counts.values()) < int(split_cfg["min_events_per_split"]):
        log.warning("split 事件数不足 %s：%s", split_cfg["min_events_per_split"], split_counts)

    # ---------------- 输出 ----------------
    import pyarrow as pa
    import pyarrow.parquet as pq

    table_fields = set(table.dtype.names or ())
    all_metrics = [c for c in h5io.METRIC_COLUMNS if c in table_fields]
    entity_rows = sorted(ev_by_ip)
    log.info("entities to output: %d", len(entity_rows))

    writer = None
    schema = None
    rows_total = 0
    gaps_records = []
    anno_point_records = []
    anno_series_records = []
    meta_events = []
    clamp_total = 0

    for ip in entity_rows:
        st, en = rng_by_ip[ip]
        obs, dense, _ = bc.project_entity(table, st, en, cols, n_times)
        rec = cands[ip]
        # 应用注入：只改 active 区间
        for ev in [e for e in events if e["ip"] == ip]:
            s = ev["params"]["window_start"]
            d = ev["duration"]
            off = ev["params"]["offset_in_window"]
            seg_start = s + off
            win = dense[seg_start:seg_start + d].T.copy()      # (ncols, d)
            p = dict(ev["params"])
            p["offset_in_window"] = 0                          # 已按 active 区间切片
            if win.shape[1] != d:
                raise RuntimeError(
                    f"bad window ip={ip} ev={ev['event_id']} sub={ev['subtype']} "
                    f"seg_start={seg_start} d={d} s={s} off={off} win={win.shape} n_times={n_times}")
            new, n_clamped = bc.inject_into_window(
                win, cols, ev["params"]["dims"], ev["subtype"], p)
            clamp_total += n_clamped
            ev["params"]["clamp_count"] = int(n_clamped)
            dense[seg_start:seg_start + d] = new.T

        sl = table[st:en]
        idt = sl["id_time"].astype(np.int64)
        order = np.argsort(idt)
        idt = idt[order]
        ts = np.asarray(times, dtype="int64")[idt]
        n = len(idt)

        # 标签
        mask = np.zeros(n, dtype=bool)
        cls = np.full(n, "none", dtype=object)
        sub = np.full(n, "none", dtype=object)
        evid = np.full(n, "", dtype=object)
        phase = np.full(n, "normal", dtype=object)
        inj_params = np.full(n, "", dtype=object)
        for ev in [e for e in events if e["ip"] == ip]:
            a, b = ev["t0"], ev["t0"] + ev["duration"] - 1
            cd = bc.cooldown_steps(ev["duration"])
            hit = (idt >= a) & (idt <= b)
            mask |= hit
            cls[hit] = ev["cls"]
            sub[hit] = ev["subtype"]
            evid[hit] = ev["event_id"]
            phase[hit] = "active"
            inj_params[hit] = jdump(ev["params"])
            ch = (idt > b) & (idt <= b + cd)
            evid[ch] = ev["event_id"]
            phase[ch] = "cooldown"

        d = {
            "entity_id": np.full(n, ip, dtype=np.int32),
            "id_time": idt.astype(np.int32),
            "timestamp": pd.to_datetime(ts, unit="s").values,
            "injection_mask": mask,
            "anomaly_class": cls,
            "anomaly_subtype": sub,
            "event_id": evid,
            "phase": phase,
            "gap_mask": np.zeros(n, dtype=bool),
            "filter_passed": (np.full(n, bool(rec["n_pass"] > 0), dtype=bool)
                              if cfg["filter"]["enabled"] else np.full(n, None, dtype=object)),
            "filter_stats": np.full(n, jdump({k: rec[k] for k in
                                              ("n_valid", "n_pass", "reject", "max_run")}),
                                    dtype=object),
            "injection_params": inj_params,
            "shard_id": np.full(n, shard_id, dtype=object),
            "source_sha256": np.full(n, source_sha, dtype=object),
            "split": np.full(n, split_map.get(inst_by_ip[ip], "train"), dtype=object),
        }
        for j, c in enumerate(cols):
            vals = dense[idt, j].astype(np.float32)   # idt 已按时间排序
            d[c] = vals
        for c in all_metrics:
            if c in cols:
                continue
            d[c] = sl[c].astype(np.float32)[order]
        for c in all_metrics:
            d[c + "_raw"] = sl[c][order]

        df = pd.DataFrame(d)
        cols_order = (
            ["entity_id", "id_time", "timestamp", "split", "phase", "injection_mask",
             "anomaly_class", "anomaly_subtype", "event_id", "gap_mask", "filter_passed"]
            + cols + [c for c in all_metrics if c not in cols]
            + [c + "_raw" for c in all_metrics]
            + ["filter_stats", "injection_params", "shard_id", "source_sha256"]
        )
        df = df[cols_order]
        tbl = pa.Table.from_pandas(df, preserve_index=False)
        if writer is None:
            schema = tbl.schema
            writer = pq.ParquetWriter(out_root / f"shard-{shard_id}.parquet", schema,
                                      compression="zstd")
        writer.write_table(tbl)
        rows_total += n

        # gaps（连续缺失 >=3 步）
        obs_full = obs
        rr = bc.runs_of(~obs_full)
        for gs, gl in rr:
            if gl >= 3:
                gaps_records.append((ip, int(gs), int(gs + gl - 1), int(gl)))

        # 标注（逐点）active + cooldown 行
        for ev in [e for e in events if e["ip"] == ip]:
            a, b = ev["t0"], ev["t0"] + ev["duration"] - 1
            cd = bc.cooldown_steps(ev["duration"])
            for t in range(a, b + 1):
                anno_point_records.append((ip, t, f"{ev['cls']}:{ev['subtype']}", "active",
                                           ev["event_id"]))
            for t in range(b + 1, b + cd + 1):
                anno_point_records.append((ip, t, "none", "cooldown", ev["event_id"]))
        anno_series_records.append((ip, split_map.get(inst_by_ip[ip], "train")))

        for ev in events:
            if ev["ip"] == ip:
                meta_events.append({k: ev[k] for k in ("event_id", "ip", "cls", "subtype",
                                                       "t0", "duration")})

    if writer is not None:
        writer.close()

    # gaps csv
    pd.DataFrame(gaps_records, columns=["id_ip", "start_id_time", "end_id_time", "n_steps"]).to_csv(
        out_root / f"gaps-{shard_id}.csv", index=False)
    # 标注 csv（tszoo BOTH 型）
    pd.DataFrame(anno_point_records,
                 columns=["id_ip", "id_time", "anomaly", "phase", "event_id"]).to_csv(
        out_root / f"annotations-{shard_id}-point.csv", index=False)
    # 标注 csv（tszoo TS_ID 型）
    pd.DataFrame(anno_series_records, columns=["id_ip", "split"]).to_csv(
        out_root / f"annotations-{shard_id}-series.csv", index=False)

    # meta
    total_cells = len(entity_rows) * n_times
    meta = {
        "shard_id": shard_id,
        "mode": mode,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "config_path": str(cfg_path.relative_to(ROOT)),
        "config_sha256_16": cfg_hash(cfg_path),
        "seed": seed,
        "source": {
            "h5": str(cfg["source"]["h5_path"]),
            "sha256": source_sha,
            "n_times": n_times,
            "n_entities_total": int(len(ids)),
        },
        "continuity": {
            "window_len_steps": W,
            "guard_steps": guard,
            "eligible_entities": len(continuity["eligible"]),
            "ineligible": len(continuity["ineligible"]),
            "usable_entities": len(usable),
        },
        "filter": {
            "enabled": bool(cfg["filter"]["enabled"]),
            "thresholds": (cfg["filter"]["stability"].get("fixed") or {}),
            "rejections": rej_total,
        },
        "injection": {
            "events": len(events),
            "event_cap": cap,
            "per_subtype": assigned,
            "clamp_total": clamp_total,
            "subtype_min_ratio": inj["subtype_min_ratio"],
        },
        "split": {
            "by": split_cfg["by"],
            "event_counts": split_counts,
            "institution_counts": {k: sum(1 for i, s in split_map.items() if s == k)
                                   for k in ("train", "val", "test")},
            "seed_retries": tries,
        },
        "output": {
            "entities": len(entity_rows),
            "rows": rows_total,
            "cells_considered": total_cells,
            "dense_ratio": rows_total / total_cells if total_cells else None,
            "gap_runs_ge3": len(gaps_records),
            "gap_missing_steps": int(sum(g[3] for g in gaps_records)),
        },
        "events": meta_events,
    }
    with open(out_root / f"meta-{shard_id}.json", "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    log.info("shard_id=%s rows=%d events=%d", shard_id, rows_total, len(events))
    print(json.dumps({"shard_id": shard_id, "rows": rows_total, "events": len(events),
                      "per_subtype": assigned, "split": split_counts,
                      "usable_entities": len(usable)}, ensure_ascii=False))
    return meta


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/filtered.yaml")
    ap.add_argument("--seed", type=int, default=20261229)
    ap.add_argument("--max-entities", type=int, default=0)
    ap.add_argument("--skip-sha", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    run(ROOT / args.config, seed=args.seed, max_entities=args.max_entities,
        skip_sha=args.skip_sha)


if __name__ == "__main__":
    main()
