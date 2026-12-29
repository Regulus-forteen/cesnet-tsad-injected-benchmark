# 注入式形态异常基准 · 协议（protocol.md）

项目：CESNET-TimeSeries24 注入式形态异常基准
版本：v1（2026-12 实测修订版）
状态：sample 分片跑通；institutions 待跑

本文件是**执行口径的唯一权威来源**。`configs/*.yaml` 是本文件的机器可读形式；
两者冲突时以本文件为准，并必须回改 config。

---

## 0. 本项目做什么 / 不做什么

- 做：在 CESNET-TimeSeries24 的真实网络流量时间序列上**注入**已知形态的异常，
  产出带**精确标签**、**可复现**、**注入协议公开**的时间序列异常检测基准数据集。
- 不做：不做真实事件标注，不重新分发原始数据，不训练大模型。

两个版本共用同一套注入协议、事件定义、标签体系、评估纪律：

| 版本 | 底噪筛选 | 连续性筛选 | 定位 |
|---|---|---|---|
| `filtered/` | 做 | 做 | 主基准 |
| `raw/` | **不做** | **做** | 压力测试 / 对照 |

**关键区分（2026-12 修订）**

- **连续性筛选**（continuity）= 判断「这段序列是否连续观测、能不能承载一次注入」。
  这是注入的**前提条件**，`raw/` 版也必须做。没有它，上下文类异常会被注到断断续续的序列上，
  注入本身就不成立。
- **底噪筛选**（filter）= 判断「这段底噪干不干净、能不能当干净背景」。
  只有 `filtered/` 版做。`raw/` 版跳过的是这一项，不是连续性筛选。

---

## 1. 数据源规格（2026-12 实测）

| 项 | 值 |
|---|---|
| 数据集 | CESNET-TimeSeries24 |
| 论文 | Koumar, J., Hynek, K., Čejka, T., Šiška, P. *Scientific Data* 12, 338 (2025) https://doi.org/10.1038/s41597-025-04603-x |
| DOI | https://doi.org/10.5281/zenodo.13382427 （原始 CSV 记录）|
| 许可 | CC BY 4.0，必须署名 + 引用 |
| 分发格式 | HDF5（cesnet-tszoo 分发版），Zenodo 镜像 record **23296228 / 23296251 / 23296272** |
| 下载主源 | `https://liberouter.org/datazoo/download?bucket=cesnet-timeseries24&file=<文件名>.h5` |

**实测体积（Range 请求校验，2026-12）**

| 文件 | 字节 | 说明 |
|---|---|---|
| `ip_addresses_sample-minutes.h5` | 395,465,320 (377 MiB) | 单文件，1000 个 IP —— **sample 分片用它** |
| `institutions-minutes.h5` | 850,450,953 (811 MiB) | 2 个 part 拼成 |
| `ip_addresses_full-minutes.h5` | 94,281,957,021 (87.8 GiB) | **189 个 part 是同一个文件的字节切片**，不是 189 个可独立处理的实体分片 |

> ⚠️ 更正：早期文档写的「ip_addresses_full-minutes 约 189 个分片，单分片约 500 MB」
> 指的是**同一个 87.8 GB HDF5 文件的 189 个字节切片**（`.h5.001 … .h5.189`），
> 单独一个 `.h5.001` 无法打开。要处理就必须整文件下载。
> 本机磁盘约束下 `ip_addresses_full-minutes` 不可行，**不使用**。

**SHA256 校验**：官方校验值在 `cesnet_tszoo/datasets/databases/cesnet_timeseries24/constants.py` 的 `CHECKSUMS`
（每个完整文件一个，part 级没有独立 SHA 文件）。sample 分片实测：

```
sha256 = 876d38d3287cb0e04995f637d2e20086c15a1018e377d27f58ea8432fccfa47d  ✅ 与官方一致
```

**sample 分片的结构（h5py 实测）**

```
/ids_relationship                              (275124,)  id_ip, id_institution, id_institution_subnet
/ip_addresses_sample/identifiers               (1000,)    id_ip
/ip_addresses_sample/id_ranges_agg_10_minutes  (1000,)    id_ip, start, end  ← 每个 IP 在表里的 [start,end) 行区间
/ip_addresses_sample/agg_10_minutes            (6863540,) 稀疏表，14 个字段
/times/times_10_minutes                        (40298,)   id_time(int32), time(HDF5 time 类型)
/weekends_and_holidays                         (91,)      Date, Type
/ip_addresses_sample/_i_agg_10_minutes/...     PyTables 索引结构，忽略
```

**时间轴（实测）**：`id_time` = 0 … 40297 连续无缺号，共 **40298** 步，步长 600 s，
起点 1696809829 = 2023-10-09 00:03:49 UTC，终点 1720993852 ≈ 2024-07-15。

> ⚠️ 更正：40 周推算应为 40320 步，实际只有 **40298** 步。一律以 h5 里的 `times_10_minutes` 为准（`time_axis: auto`）。

**12 个度量列（实测 dtype）**

| 列 | 类型 | 说明 |
|---|---|---|
| n_flows | int32 | 流数 |
| n_packets | int64 | 包数 |
| n_bytes | int64 | 字节数 |
| n_dest_asn | int32 | 目的 ASN 数 |
| n_dest_ports | int32 | **复数**（官方文档页写 `n_dest_port` 单数，h5 里是复数）|
| n_dest_ip | int32 | 目的 IP 数 |
| tcp_udp_ratio_packets | **float16** | TCP/UDP 包比例 [0,1] |
| tcp_udp_ratio_bytes | float16 | TCP/UDP 字节比例 [0,1] |
| dir_ratio_packets | float16 | 方向比 [0,1] |
| dir_ratio_bytes | float16 | 方向比 [0,1] |
| avg_duration | float32 | 平均流时长（**原数据自带 -0.06 的负值**）|
| avg_ttl | float32 | 平均 TTL |

> ⚠️ 更正：白名单原写 `tcp_udp_ratio`，该列**不存在**，实际是 `tcp_udp_ratio_packets` 与 `tcp_udp_ratio_bytes`。
> 本基准白名单取 `tcp_udp_ratio_packets`（见 §5.1）。

**稀疏性（实测，sample 分片）**

- 源数据是**稀疏表**：只存「有观测」的行。6,863,540 行 / (1000 IP × 40298 步) = **17.03% 的格子有值**，83% 连行都没有。
- 因此 **文件里没有 NaN**，缺口 = 那一行不存在。`gap_mask` 必须由「稀疏表投影回全长时间轴」得到。
- cesnet-tszoo 的 `default_values`（n_flows=0、ratio=0.5 …）会把缺口**填平**，
  所以 gap 判定必须在 tszoo 填充之前、走 h5py 直读。

| 稀疏度统计（1000 IP） | 值 |
|---|---|
| 每 IP 观测数 | min 106 / p25 771 / 中位 2213 / p75 6255 / max 40298 |
| 每 IP 最长连续段 | min 1 / 中位 28 / p75 60 / p90 293 / max 40298 |
| 全程无缺口的 IP | 2 |

| 窗口长度 W | 有可用窗口的 IP | 可用窗口总数 |
|---|---|---|
| 30 | **484 / 1000** | 2,146,068 |
| 60 | 253 | 1,802,537 |
| 100 | 163 | 1,604,167 |
| 200 | 111 | 1,408,144 |
| 500 | 78 | 1,184,914 |

**HDF5 time 类型读取**：`time` 字段是 HDF5 `H5T_TIME`，h5py 直接索引会抛
`TypeError: No NumPy equivalent for TypeTimeID exists`。统一走已跑通的**低层裸字节路线**：

```python
tid   = dsid.get_type()                     # TypeCompoundID
offs  = {tid.get_member_name(i).decode(): tid.get_member_offset(i) ...}
buf   = np.zeros(nrows * tid.get_size(), dtype=np.uint8)
dsid.read(mem_space, file_space, buf, mtype=tid)   # 裸字节
# 再按 offset/size 切出 id_time(int32) 与 time(int32 epoch seconds)
```

---

## 2. 标签体系

**大类**（对齐论文形态学分类）：`point` / `collective` / `trend`，加 `none`。

**子类型**（**本基准自定义**，仅大类对齐论文）：

| 本基准子类型 | 大类 | 论文对应（operational mapping） |
|---|---|---|
| `Point_Global` | point | Point: Global |
| `Point_Contextual` | point | Point: Contextual |
| `Collective_VarianceShift` | collective | Collective: Subsequence |
| `Collective_LevelShift` | collective | Collective: Subsequence |
| `Collective_TrendDrift` | collective | Trend: Trend Anomaly（**短尺度**，3–12 步）|
| `Trend_Drift` | trend | Trend: Trend Anomaly（**长尺度**，50–200 步）|

> ⚠️ 论文（Scientific Data 12, 338，4.2 节）只定义了
> Point: Global / Contextual、Collective: Subsequence / Pattern、Trend（=Drift）。
> `VarianceShift` / `LevelShift` / `Collective_TrendDrift` **不是论文原文的子类型**。
> 上表是 **operational mapping（操作映射）**，表达「本基准这个注入操作对应论文哪一类形态」，
> **不是论文原文的等价定义**。README 与 protocol 必须同时披露这两句。

LLM 不参与标注核心链路（若后续加自然语言描述，作为独立可选元数据层）。
LLM 不参与标注核心链路（若后续加自然语言描述，作为独立可选元数据层）。

**输出字段**

| 字段 | 类型 | 含义 |
|---|---|---|
| anomaly_class | str | point / collective / trend / none |
| anomaly_subtype | str | 上表子类型 / none |
| injection_mask | bool | 仅 active-fault 区间为 true |
| event_id | str | 一次注入运行唯一 ID（`<shard_tag>-e00001`）|
| phase | str | active / cooldown / normal / gap |
| gap_mask | bool | 缺口为 true（稀疏输出的语义见 §7）|
| filter_passed | bool | filtered 版用；raw 版恒为 null |
| filter_stats | str(JSON) | 窗口筛选统计量 |
| injection_params | str(JSON) | 注入类型、幅度、维度、持续、clamp 计数 |
| shard_id | str | `<shard_tag>-<uuid8>` |
| source_sha256 | str | 源 h5 的 SHA256 |
| split | str | train / val / test（§4.2）|

---

## 3. 连续性筛选（两个版本都做）

1. 把稀疏表按 `id_ranges_agg_10_minutes` 的 `[start,end)` 取出该实体的行，投影到 `0..40297` 全长。
2. 求**连续观测段**（run）：连续 `observed==True` 的最长区间。
3. **候选窗口**：在长度 ≥ `window_len_steps`（W=30）的 run 内，所有 `[s, s+W-1]` 子窗口。
4. **注入资格**：`window_len_steps` 与 `min_run_steps` 同为 30 —— 只有存在 ≥30 步连续观测窗口的实体才能被注入。
   `raw/` 版同样执行本步骤（否则上下文类异常会被注到断续序列上）。
5. 注入区间必须落在窗口内并留 `guard_steps=1` 的边界：
   `s+1 <= t0` 且 `t0+d-1 <= s+W-2`，即单次事件最长 `d <= W-2 = 28` 步。
   → 这约束了 `Collective_*`（3–12 步）与点异常（1 步），均满足。
6. **`Trend_Drift` 例外（长跨度）**：d ∈ [50,200] 无法放进 30 步窗口。
   处理：要求事件跨度本身**完整连续**（run 长度 ≥ d + 2），并在跨度内**抽查 `trend_window_check=5`
   个 30 步子窗口**做底噪筛选（filtered 版）；raw 版只要求完整连续。
   → 这仍满足「所在窗口连续 ≥30 步」的约束（跨度内必然存在 ≥30 步连续段）。
   ⚠️ 代价：`Trend_Drift` 的可注入实体池小于其他子类型（见 §9 日志摘要）。

> **实测结果**：W=30 时可用实体 **484 / 1000**。

---

## 4. 事件定义与评估纪律

### 4.1 事件（episode）

- 一次注入 = 一个 `event_id`。
- **active-fault phase**：实际注入的连续区间，标签**只**在这里标异常。
- **cooldown phase**：注入结束后系统恢复期，`cooldown_steps = min(60, max(10, 2*duration_steps))`，
  属同一事件、**不标异常**，默认排除出主评估。
- **事件最小间隔**：`min_gap_steps = 50`（同一实体内，两次 active 区间之间的间隔）。
- 每个实体注入 `1–3` 个事件（`events_per_entity: [1,3]`）。
- **事件总数上限**：`event_cap = 可用实体数 × 3`（sample: 484×3 = **1452**）。
- **子类型配额**：每个子类型 ≥ `15%`（按分片内统计）；不足则**换随机种子重跑**，不跨数据源凑。

### 4.2 划分纪律

- 按 **`id_institution` × `event_id` 双重分组**划分 train/val/test（0.7 / 0.15 / 0.15）。
  sample 分片 1000 个 IP 分布在 **49 个 institution / 75 个 subnet**。
- 同一 institution 下、同一 `event_id` 下的所有行**必须整体进同一个 split**；
  **禁止**按窗口或按行随机拆。
- **normal 点跟着所属实体走**，不单独按时间切。
- 任一 split 事件数 < 100：记录 warning，换机构分配种子重试（`max_seed_retry: 20`）；
  **不降级到事件级分组**。
- 评估默认排除 cooldown 与 gap；README 必须披露排除后的异常占比（prevalence）。

### 4.3 缺口与稀疏

- `gap_mask`：该格无观测一律 True（覆盖约 **83%** 的格子，有效评估空间约 **17%**）。
- **缺口事件** 按连续缺失 ≥3 步（30 分钟）统计，写入 gaps CSV 与 meta。
- 缺口窗口**不注入**上下文异常（由 §3 的连续性筛选保证）；不做长缺口插补。

---

## 5. 注入协议

### 5.1 可注入列白名单（写死在 config，不得自行扩展；按数据源分层）

两个数据源（10 分钟粒度）的列结构不同，白名单按数据源分层：

| 数据源（source_type）| 可注入列白名单 |
|---|---|
| `ip_addresses_sample` / `ip_addresses_full`（10 分钟原始聚合，12 列）| `n_flows, n_packets, n_bytes, n_dest_ip, n_dest_ports, tcp_udp_ratio_packets` |
| `institutions` / `institution_subnets`（更粗粒度重聚合列）| `n_flows, n_packets, n_bytes, avg_n_dest_ip, avg_n_dest_ports, tcp_udp_ratio_packets` |

> institutions 类数据源的表结构里**没有** `n_dest_ip` / `n_dest_ports`，
> 其等价列是重聚合产生的 `sum_ / avg_ / std_` 前缀变体。本基准取语义对应的
> `avg_n_dest_ip` / `avg_n_dest_ports` 作为白名单列。

**clamp 计数列集合**：两个数据源各自的可注入计数列 + 对应的 `sum_/avg_/std_n_dest_*` 变体
（即 `n_flows, n_packets, n_bytes, n_dest_ip, n_dest_ports, n_dest_asn` 与
`sum_/avg_/std_n_dest_ip`, `sum_/avg_/std_n_dest_ports`, `sum_/avg_/std_n_dest_asn`）。

取值域约束（clamp **只作用于注入产生的值**）：

- 计数列：`>= 0`
- ratio 列：`[0, 1]`
- `avg_*` 中只有 `avg_n_dest_ip` / `avg_n_dest_ports` 在 institutions 版白名单里
- **不修正原数据自带的越界**（例如 `avg_duration` 的 -0.06 保持原样，也不注入该列）

`n_flows`、`n_packets`、`n_bytes`、`n_dest_ip`、`n_dest_ports`、`tcp_udp_ratio_packets`

取值域约束（clamp **只作用于注入产生的值**）：

- 计数列：`>= 0`
- ratio 列：`[0, 1]`
- `avg_*` 不在白名单，不注入
- **不修正原数据自带的越界**（例如 `avg_duration` 的 -0.06 保持原样，也不注入该列）

### 5.2 参数区间

| 参数 | 值 |
|---|---|
| 全局点异常幅度 | `3–8 × σ_global`（σ 取该实体全部观测点）|
| 上下文点异常幅度 | `2–5 × σ_local`（局部窗口 30 步）|
| 集体异常持续 | `3–12` 个连续步 |
| 趋势异常持续 | `50–200` 个连续步 |
| 每次扰动维度 | `1–3` 个（**集体/趋势类强制执行 ≥2 维**，点异常允许 1 维）|
| 每实体事件数 | `1–3` |
| 事件最小间隔 | `50` 步 |
| cooldown | `min(60, max(10, 2*duration))` |
| 子类型配额 | 各 ≥ `15%` |

> 说明：文档原文写「扰动维度 1–3，禁止只做单变量突刺」。二者若同时按字面执行会冲突，
> 本协议按「**点异常允许 1 维，集体/趋势类强制 ≥2 维**」收敛，并在 README 披露。

### 5.3 注入操作

| 子类型 | 操作 |
|---|---|
| `Point_Global` | 单点加 `±k·σ_global`（k∈[3,8]）|
| `Point_Contextual` | 单点加 `±k·σ_local`（k∈[2,5]，σ 取所在 30 步窗口、剔除该点）|
| `Collective_VarianceShift` | 区间内 `x' = μ_w + (x-μ_w)·factor`，factor∈[2,4] |
| `Collective_LevelShift` | 区间内整体加 `±k·σ_local`（k∈[2,5]）|
| `Collective_TrendDrift` | 区间内加线性斜率，首末差 `= k·σ_local`（k∈[2,5]）|
| `Trend_Drift` | 长跨度（50–200 步）加线性斜率，首末差 `= k·σ_global`（k∈[3,6]）|

**所有列在注入前统一转 float32**（源 ratio 列是 float16，`clamp` 与扰动精度不够）。

`injection_params` 记录：`subtype / dims / duration / magnitude / sigma_basis / sign / clamp_count / window_start / seed`。

---

## 6. 底噪筛选（仅 filtered 版）

一个候选窗口「通过」需同时满足：

1. **全局极端值**：窗口内任一白名单列的 `|x-μ_g|/σ_g > 5` → 该窗口剔除（疑似残留异常）。
2. **局部突变**：窗口内局部 `|x-μ_w|/σ_w > 4` → 剔除。
3. **稳定性**：窗口的 `cv = σ_w/μ_w`、`diff_ratio = mean(|Δx|)/μ_w`、`autocorr1` 三项都要落在合理区间。
   阈值取自**全量候选窗口的分位数**（`percentile_low=1`，`percentile_high=99`），
   首次运行后把算出的绝对阈值回填 `configs/filtered.yaml` 的 `stability.fixed`，保证后续可复现。
4. 缺口窗口（无观测）直接排除（由 §3 保证）。

输出每分片筛选统计摘要：`pilot 窗口数 / 通过数 / 排除数 / 排除原因分布`。

`raw/` 版跳过本节的 1–3，只做 §3。

---

## 7. 输出与分发

### 7.1 输出文件（每个分片）

```
work/out/<mode>/
├── shard-<shard_id>.parquet      行级数据（float32 + *_raw 原列 + 标签列 + split）
├── annotations-<shard_id>-point.csv    逐点标注（tszoo BOTH 型：id_ip, id_time, anomaly, phase, event_id）
├── annotations-<shard_id>-series.csv   逐序列标注（tszoo TS_ID 型：id_ip, split）
├── gaps-<shard_id>.csv           缺口区间表（id_ip, start_id_time, end_id_time, n_steps）
└── meta-<shard_id>.json          分片 ID / SHA / 实体数 / 事件数 / 类型分布 / 筛选统计 / 配置哈希 / 生成时间
```

**稀疏输出语义（重要）**：源数据是稀疏表，parquet **只输出有观测的行**（不把 4000 万格稠密化）。
因此 `gap_mask` 列在 parquet 中恒为 False（有观测的行不可能是缺口），
**缺口信息的权威表达是 `gaps-<shard>.csv` + 「行缺席即 gap」**。
需要稠密视图时用 gaps CSV 展开。`phase='gap'` 只在稠密视图中出现。

### 7.2 推送纪律

- 文件名必须带 `shard_id + UUID`，**绝不复用历史文件名**；只追加，不覆盖远端。
- HuggingFace 单文件 < 5 GB；保持分片独立。
- ModelScope 显式指定本轮新增文件，不传整个父目录；失败只补缺失文件。
- 推送前必须生成 README / LICENSE / 引用条目，且通过质量闸门。
- 本地删除**只在推送成功且远端校验通过后**执行。
- Zenodo 只放轻量 DOI 锚点（README + 代码链接 + HF/ModelScope 地址）。
- GitHub 只放脚本 / 配置 / 文档，数据本体不进 GitHub。

### 7.3 目录结构（远端）

```
cesnet-tsad-injected-benchmark/
├── README.md
├── LICENSE
├── data/
│   ├── filtered/
│   └── raw/
├── configs/
├── scripts/
└── docs/
```

---

## 8. 质量闸门（推送前逐项检查，不通过则 failed 不推送）

- [ ] SHA256 校验通过（源 h5）
- [ ] 输出 schema 字段完整（§2 全部列）
- [ ] `injection_mask` 与 `anomaly_class` 对齐（mask=True ⇔ class≠none；mask=True 的行都在 active 区间）
- [ ] `event_id` 只在 active/cooldown 非空
- [ ] active 区间连续、`d` 在子类型允许范围
- [ ] 缺口窗口未注入上下文异常（事件区间全部 `observed`)
- [ ] 事件间隔 ≥ `min_gap_steps`
- [ ] 子类型配额 ≥ 15%
- [ ] 无全 NaN 实体被注入
- [ ] `gap_mask` / `phase` / `event_id` / `split` 完整
- [ ] 同一 institution 不跨 split；同一 event_id 不跨 split
- [ ] 文件名唯一且带 UUID
- [ ] README / LICENSE / 引用条目存在
- [ ] 远端未覆盖历史文件

---

## 9. 标注写入路线（cesnet-tszoo）

逐点 `add_annotation()` 几十万次太慢，**改用 CSV 导入路线**（仍走 tszoo 标注体系）：

```
生成 CSV → import_annotations(identifier=...) 导入校验
         → get_annotations() 检查
         → save_annotations() 导出
```

`add_annotation()` 只用于少量点的接口验证。标注列名与 tszoo 一致：
逐点 CSV 用 `id_ip` + `id_time`（`AnnotationType.BOTH`），
逐序列 CSV 用 `id_ip`（`AnnotationType.TS_ID`，`split` 分组）。
`annotation` 字符串写 `class:subtype`，如 `point:Point_Global`。

---

## 10. 最小 baseline

`baseline_zscore.py`：滚动窗口 30 步、阈值 3σ，在注入数据上输出 precision / recall / F1。
README 放 baseline 数字，证明数据集可评估。不训练大模型。

---

## 11. 已知局限（同步写进 limitations.md 与 README）

- 底噪可能残留未标注异常（filtered 版只是降低概率，不是消除）。
- filtered 版的筛选偏差：稳定性筛选会偏向「平稳」的窗口，可能排除掉本身有趣的低流量段。
- raw 版标签污染风险：未做底噪筛选，注入标签可能与原始真实异常重叠。
- 数据稀疏：83% 的格子无观测，有效评估空间仅 17%；`Trend_Drift` 可用实体更少。
- 子类型是本基准自定义的操作性分类，仅大类对齐论文（operational mapping，非论文原文等价）。
- 不声称覆盖真实异常全集。
