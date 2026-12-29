"""bench_core.py — 基准构建核心：稀疏投影、连续性、窗口筛选、注入

约定（见 docs/protocol.md）：
  * 源数据是稀疏表（没有 NaN）。project_entity() 把它投影回全长时间轴，
    得到 obs(bool) 与 dense(float32, 缺失处 NaN)。
  * 连续性筛选（两个版本都做）→ 候选窗口 = 连续观测 >= W 的窗口
  * 底噪筛选（仅 filtered）→ 全局 z / 局部 z / 稳定性
  * 注入统一在 float32 上做，clamp 只作用于注入产生的值
"""

from __future__ import annotations

from typing import Dict, List, Tuple

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

COUNT_COLS = (
    "n_flows", "n_packets", "n_bytes", "n_dest_ip", "n_dest_ports", "n_dest_asn",
    # institutions / institution_subnets 的等价列（sum_/avg_/std_ 前缀）
    "sum_n_dest_ip", "avg_n_dest_ip", "std_n_dest_ip",
    "sum_n_dest_ports", "avg_n_dest_ports", "std_n_dest_ports",
    "sum_n_dest_asn", "avg_n_dest_asn", "std_n_dest_asn",
)
RATIO_COLS = (
    "tcp_udp_ratio_packets",
    "tcp_udp_ratio_bytes",
    "dir_ratio_packets",
    "dir_ratio_bytes",
)

SUBTYPES = (
    "Point_Global",
    "Point_Contextual",
    "Collective_VarianceShift",
    "Collective_TrendDrift",
    "Collective_LevelShift",
    "Trend_Drift",
)
SUBTYPE_CLASS = {
    "Point_Global": "point",
    "Point_Contextual": "point",
    "Collective_VarianceShift": "collective",
    "Collective_TrendDrift": "collective",
    "Collective_LevelShift": "collective",
    "Trend_Drift": "trend",
}


# --------------------------------------------------------------------------- #
# 稀疏 -> 稠密投影
# --------------------------------------------------------------------------- #
def project_entity(
    table: np.ndarray,
    start: int,
    end: int,
    columns: List[str],
    n_times: int,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """返回 (obs bool[n_times], dense float32[n_times, ncols], id_time int32[nrows])"""
    sl = table[start:end]
    id_time = sl["id_time"].astype(np.int64)
    obs = np.zeros(n_times, dtype=bool)
    obs[id_time] = True
    dense = np.full((n_times, len(columns)), np.nan, dtype=np.float32)
    for j, c in enumerate(columns):
        dense[id_time, j] = sl[c].astype(np.float32)
    return obs, dense, id_time.astype(np.int32)


def runs_of(obs: np.ndarray) -> List[Tuple[int, int]]:
    """返回连续观测段列表 [(start, length), ...]"""
    n = obs.shape[0]
    d = np.diff(np.concatenate(([0], obs.view(np.int8), [0])))
    starts = np.where(d == 1)[0]
    ends = np.where(d == -1)[0]
    return [(int(s), int(e - s)) for s, e in zip(starts, ends)]


# --------------------------------------------------------------------------- #
# 窗口统计与底噪筛选
# --------------------------------------------------------------------------- #
def window_arrays(dense: np.ndarray, obs: np.ndarray, W: int):
    """返回 (valid_idx int[], win=(n_valid, W, ncols))：只含「整窗连续观测」的窗口"""
    n = obs.shape[0]
    csum = np.concatenate(([0], np.cumsum(obs.view(np.int8))))
    full = (csum[W:] - csum[:-W]) == W          # 长度 n-W+1
    valid_idx = np.where(full)[0]
    if valid_idx.size == 0:
        return valid_idx, None
    wins = np.stack(
        [sliding_window_view(dense[:, j], W)[valid_idx] for j in range(dense.shape[1])],
        axis=1,
    )  # (n_valid, ncols, W)
    return valid_idx, wins


def _autocorr1(x: np.ndarray) -> np.ndarray:
    """x: (n, W) → lag-1 自相关 (n,)"""
    xm = x - x.mean(axis=1, keepdims=True)
    num = (xm[:, :-1] * xm[:, 1:]).sum(axis=1) / (x.shape[1] - 1)
    den = xm.var(axis=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        r = num / den
    return np.nan_to_num(r, nan=0.0, posinf=0.0, neginf=0.0)


def window_stats(wins: np.ndarray, gmean: np.ndarray, gstd: np.ndarray,
                 stability_col: int):
    """wins: (n, ncols, W)。返回 dict of arrays，长度 n。"""
    n, nc, W = wins.shape
    mu = wins.mean(axis=2)                      # (n, nc)
    sd = wins.std(axis=2)                       # (n, nc)
    z_local = np.abs(wins - mu[:, :, None]) / np.maximum(sd[:, :, None], 1e-9)
    z_global = np.abs(wins - gmean[None, :, None]) / np.maximum(gstd[None, :, None], 1e-9)
    out = {
        "mu": mu,
        "sd": sd,
        "local_z_max": z_local.max(axis=(1, 2)),
        "global_z_max": z_global.max(axis=(1, 2)),
    }
    x = wins[:, stability_col, :]               # 稳定性参考列（默认 n_flows）
    mu_s = mu[:, stability_col]
    sd_s = sd[:, stability_col]
    out["cv"] = sd_s / np.maximum(np.abs(mu_s), 1e-9)
    out["diff_ratio"] = np.abs(np.diff(x, axis=1)).mean(axis=1) / np.maximum(np.abs(mu_s), 1e-9)
    out["autocorr1"] = _autocorr1(x)
    return out


def filter_mask(stats: Dict[str, np.ndarray], cfg: dict) -> Tuple[np.ndarray, Dict[str, np.ndarray]]:
    """返回 (pass bool[], 原因 dict)"""
    f = cfg["filter"]
    ok_global = stats["global_z_max"] <= float(f["global_z_threshold"])
    ok_local = stats["local_z_max"] <= float(f["local_z_threshold"])
    stab = f["stability"]
    reasons = {"global_z": ~ok_global, "local_z": ~ok_local}
    ok = ok_global & ok_local
    if f.get("stability_check", True):
        fixed = stab.get("fixed") or {}
        for m in stab["metrics"]:
            lo_hi = fixed.get(m) or [None, None]
            lo, hi = lo_hi[0], lo_hi[1]
            if lo is None or hi is None:
                continue
            good = (stats[m] >= float(lo)) & (stats[m] <= float(hi))
            reasons["stability_" + m] = ~good
            ok &= good
    return ok, reasons


# --------------------------------------------------------------------------- #
# 注入操作
# --------------------------------------------------------------------------- #
def _clamp(col: str, x: np.ndarray) -> Tuple[np.ndarray, int]:
    y = x.copy()
    n_clamped = 0
    if col in COUNT_COLS:
        bad = y < 0
        n_clamped = int(bad.sum())
        y[bad] = 0.0
    elif col in RATIO_COLS:
        bad = (y < 0) | (y > 1)
        n_clamped = int(bad.sum())
        y = np.clip(y, 0.0, 1.0)
    return y, n_clamped


def inject_into_window(
    win: np.ndarray,          # (ncols, W) float32 该窗口的值
    cols: List[str],
    dims: np.ndarray,         # 被扰动的列下标
    subtype: str,
    params: dict,
) -> Tuple[np.ndarray, int]:
    """在窗口内注入（返回新数组与 clamp 次数）。只改 active 区间，原数据不动。"""
    out = win.copy()
    d = int(params["duration"])
    t0 = int(params["offset_in_window"])       # active 区间在窗口内的起点
    sl = slice(t0, t0 + d)
    sign = params["sign"]
    k = params["magnitude"]
    clamp_total = 0

    for j in dims:
        col = cols[j]
        sig = float(params["sigma_basis"][j])
        seg = out[j, sl].astype(np.float64)
        if subtype in ("Point_Global", "Point_Contextual", "Collective_LevelShift"):
            seg = seg + sign * k * sig
        elif subtype == "Collective_VarianceShift":
            mu = float(params["window_mean"][j])
            factor = params["factor"] if sign > 0 else 1.0 / params["factor"]
            seg = mu + (seg - mu) * factor
        elif subtype in ("Collective_TrendDrift", "Trend_Drift"):
            seg = seg + np.linspace(0.0, 1.0, d) * (sign * k * sig)
        else:
            raise ValueError(subtype)
        y = seg.astype(np.float32)
        y, n_clamped = _clamp(col, y)
        clamp_total += n_clamped
        out[j, sl] = y
    return out, clamp_total


def cooldown_steps(duration: int) -> int:
    return min(60, max(10, 2 * int(duration)))
