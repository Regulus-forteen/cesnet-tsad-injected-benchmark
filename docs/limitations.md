# Known Limitations / 已知局限

本文件与 README 的「Known Limitations」一节内容一致，随版本更新。

## 1. 底噪可能残留未标注异常（两个版本都有，filtered 版较轻）

原始 CESNET-TimeSeries24 含真实异常（论文 §4.2 明确）。本基准只做**注入**，
原始真实异常没有被标注；`filtered/` 的底噪筛选把「z>5 / 局部 z>4 / 稳定性越界」
的窗口剔掉，只能**降低**残留概率，不能消除。`raw/` 版完全不筛，污染风险最高。

## 2. filtered 版的筛选偏差

稳定性筛选（cv / diff_ratio / autocorr1 落在 p1–p99）会偏向**平稳、量级中等**的窗口，
因而系统性排除掉：

- 本身流量极低或极高的实体/时段（低流量段方差大，cv 高）
- 本身具有强波动/强周期性的时段

所以 filtered 版的「正常背景」是有偏样本，不能当成真实分布的无偏代表。

## 3. raw 版标签污染风险

未做底噪筛选，注入异常与原始真实异常可能落在同一时段，
导致「标签正确但样本被污染」（一个窗口里同时有真实异常与注入异常）。
这是 raw 版的定位（压力测试/对照），使用者需自行承担。

## 4. 极端稀疏（这不是小问题）

- 10 分钟粒度下，**只有 17.03% 的 (实体, 时间) 格子有观测**（实测，与论文
  「active datapoints < 20%」一致）。
- 1000 个 IP 里只有 **484 个**存在连续 ≥30 步（W=30）的观测窗口；
  经过底噪筛选后仅 **374 个**可用。
- 每 IP 最长连续段的中位数只有 **28 步**；全程无缺口的 IP 只有 2 个。
- 因此 `gap_mask` 覆盖约 83% 的格子，**有效评估空间只有约 17%**；
  本数据集只适合「窗口内有观测」的场景，不适合把整条序列当连续信号处理。
- `Trend_Drift`（50–200 步）可用实体池更小（需要 ≥52 步的连续段）。

## 5. 子类型是自定义的操作性分类

大类 `point / collective / trend` 对齐论文（Chandola 等的形态学分类）；
但 `Collective_VarianceShift` / `Collective_LevelShift` / `Collective_TrendDrift`
**不是论文原文的子类型**（论文 collective 只有 Subsequence / Pattern）。
本基准给出的是 **operational mapping（操作映射）**，不是论文原文等价定义：

| 本基准 | 论文 |
|---|---|
| Collective_VarianceShift | Collective: Subsequence |
| Collective_LevelShift | Collective: Subsequence |
| Collective_TrendDrift（3–12 步）| Trend: Trend Anomaly |
| Trend_Drift（50–200 步）| Trend: Trend Anomaly |

## 6. 不覆盖真实异常全集

本数据集是注入式形态异常基准，不代表真实世界异常分布。

## 7. 稀疏输出的表意限制

源数据是稀疏表，parquet 只输出「有观测」的行，
因此 `gap_mask` 列在 parquet 里恒为 False，`phase='gap'` 不出现在稀疏输出中。
缺口信息的权威表达是 `gaps-*.csv`（连续缺失 ≥3 步的区间表）与「行缺席即缺口」的语义。

## 8. 底噪阈值是按分片分位数定的

`filtered` 的稳定性阈值来自该分片候选窗口的 p1/p99 分位数，
**换数据源（如 institutions）会不同**；每次运行都把实际阈值记进
`meta-*.json` 与 `configs/filtered.yaml` 的 `stability.fixed`，跨分片比较须注意。

## 9. baseline 很弱，这是事实

协议规定的最小 baseline（滚动窗口 30 + 3σ）在本数据集上
**precision 约 0.002–0.003 / recall 约 0.13–0.14**。
原因是真实流量本身重尾，3σ 阈值会标出大量正常点；这正说明数据集有难度、
且「一条简单阈值线」不足以做异常检测。README 如实披露，不做调参美化。

## 10. institutions 版 val/test 事件数低于经验阈值

institutions 数据源只有 283 个实体（sample 是 1000 个 IP），按 `id_institution × event_id`
分组、0.7/0.15/0.15 划分后，**val / test 事件数为 82–89（filtered 82/85，raw 89/85）**，
低于 100 的经验阈值；已重试 20 个划分种子仍不可达（270–271 个可用实体 × 每实体 1–3 事件
= 543–546 事件的物理上限）。

**影响**：institutions 版 val / test 的训练与评估统计稳定性受限（置信区间较宽）。

**处理**：不调整 split 比例（0.7/0.15/0.15 为标准口径，改了会让 sample 与 institutions 不可比），
不提高每实体事件数（同样会破坏两个数据源的可比性）。**sample 版 val/test 事件数为 197 / 117，
可作主评估参照**；institutions 版建议用于「稠密场景」的补充评估而非主结论。

## 11. 两个数据源的稀疏程度差异

- sample（1000 IP）：覆盖率约 38%，缺口约 83%（稀疏、带缺口场景）
- institutions（283 机构）：覆盖率约 95%，缺口约 5%（接近稠密连续序列）

两者覆盖不同的稀疏场景，不能互相替代，也不应把 sample 的结论直接套到 institutions 上。

