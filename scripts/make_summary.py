import json, glob
from pathlib import Path

ROOT = Path(r"D:\项目工程\数据集\CESNET-TimeSeries24")
out = []
for mode in ("filtered", "raw"):
    d = ROOT / "work" / "out" / mode
    meta = json.loads(sorted(d.glob("meta-*.json"))[-1].read_text(encoding="utf-8"))
    base = json.loads(sorted(d.glob("baseline-*.json"))[-1].read_text(encoding="utf-8"))
    val = json.loads(sorted(d.glob("validate-*.json"))[-1].read_text(encoding="utf-8"))
    tz = json.loads(sorted(d.glob("tszoo-*.json"))[-1].read_text(encoding="utf-8"))
    out.append({
        "mode": mode,
        "shard_id": meta["shard_id"],
        "rows": meta["output"]["rows"],
        "entities": meta["output"]["entities"],
        "continuity_eligible": meta["continuity"]["eligible_entities"],
        "usable_entities": meta["continuity"]["usable_entities"],
        "events": meta["injection"]["events"],
        "per_subtype": meta["injection"]["per_subtype"],
        "clamp_total": meta["injection"]["clamp_total"],
        "split_events": meta["split"]["event_counts"],
        "split_institutions": meta["split"]["institution_counts"],
        "coverage_rows_over_cells": round(meta["output"]["rows"] / meta["output"]["cells_considered"], 4),
        "gap_runs_ge3": meta["output"]["gap_runs_ge3"],
        "gap_missing_steps": meta["output"]["gap_missing_steps"],
        "filter_enabled": meta["filter"]["enabled"],
        "filter_thresholds": meta["filter"]["thresholds"],
        "filter_rejections": meta["filter"]["rejections"],
        "validate": f'{val["n_pass"]}/{val["n_total"]}',
        "baseline_overall": base["overall"],
        "baseline_test": base.get("test"),
        "prevalence_eval": base["prevalence_eval"],
        "tszoo_roundtrip_points": tz["n_points_roundtrip"],
        "tszoo_series_rows": tz["rows_TS_ID"],
    })

txt = json.dumps(out, ensure_ascii=False, indent=1)
(ROOT / "logs" / "summary_sample.json").write_text(txt, encoding="utf-8")
print(txt)
