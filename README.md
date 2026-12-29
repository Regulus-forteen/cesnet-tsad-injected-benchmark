# CESNET-TimeSeries24 Injected Morphological Anomaly Benchmark

Code, configs and protocol for an injection-based morphological anomaly benchmark built on
CESNET-TimeSeries24. **The data itself is not hosted here** — it lives on:

- HuggingFace: https://huggingface.co/datasets/Regulus-fortheen/cesnet-tsad-injected-benchmark
- ModelScope: https://modelscope.cn/datasets/Regulus14/cesnet-tsad-injected-benchmark
- DOI: https://doi.org/10.5281/zenodo.25763146
CESNET-TimeSeries24. **The data itself is not hosted here** — it lives on:

- HuggingFace: https://huggingface.co/datasets/Regulus-fortheen/cesnet-tsad-injected-benchmark
- ModelScope: https://modelscope.cn/datasets/Regulus14/cesnet-tsad-injected-benchmark

## What this is

Known-shape anomalies (point / collective / trend) injected into CESNET-TimeSeries24
network-traffic time series under a public protocol, with point-level labels and injection
masks. Two versions share one protocol: `filtered` (noise-floor filtered, main benchmark) and
`raw` (no filtering, control). Two sources: `ip_addresses_sample` (1000 IP addresses, sparse)
and `institutions` (283 institutions, dense).

## Layout

```
configs/   filtered.yaml, raw.yaml,
           filtered-institutions.yaml, raw-institutions.yaml
scripts/   pipeline.py, h5io.py, bench_core.py, validate.py,
           annotate_tszoo.py, baseline_zscore.py, make_summary.py
docs/      protocol.md (full protocol), limitations.md
```

## Reproduce

```bash
python scripts/pipeline.py       --config configs/filtered.yaml
python scripts/validate.py       --config configs/filtered.yaml
python scripts/annotate_tszoo.py --config configs/filtered.yaml
python scripts/baseline_zscore.py --config configs/filtered.yaml
```

The pipeline downloads nothing itself: put the source HDF5 under
`tszoo_root/tszoo/databases/CESNET-TimeSeries24/` (see `docs/protocol.md` §1 for the exact
files, sizes and SHA-256).

## Citation

This benchmark (v1.0.0):

```
Regulus-十四. CESNET-TimeSeries24 Injected Morphological Anomaly Benchmark.
Zenodo (2026). https://doi.org/10.5281/zenodo.25763146
```

Concept DOI (all versions): https://doi.org/10.5281/zenodo.25763145

Derived from CESNET-TimeSeries24 (CC BY 4.0), which must be cited as well:

> Koumar, J., Hynek, K., Čejka, T., Šiška, P. *CESNET-TimeSeries24: Time series dataset for
> network traffic anomaly detection and forecasting.* Scientific Data 12, 338 (2025).
> https://doi.org/10.1038/s41597-025-04603-x

Dataset DOI: https://doi.org/10.5281/zenodo.13382427

Derived from CESNET-TimeSeries24 (CC BY 4.0):

> Koumar, J., Hynek, K., Čejka, T., Šiška, P. *CESNET-TimeSeries24: Time series dataset for
> network traffic anomaly detection and forecasting.* Scientific Data 12, 338 (2025).
> https://doi.org/10.1038/s41597-025-04603-x

Dataset DOI: https://doi.org/10.5281/zenodo.13382427

## Docs

- Protocol: `docs/protocol.md`
- Known limitations: `docs/limitations.md`
