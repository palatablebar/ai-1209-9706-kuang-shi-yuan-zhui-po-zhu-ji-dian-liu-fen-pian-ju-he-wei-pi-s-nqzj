# 架构与数值设计说明

## 系统目标

`cone_crush_align` 面向露天采矿多台圆锥破碎机（如中碎/细碎排矿段）的闭边排料口（CSS）、主机驱动电流、液压缸压与给矿量遥测流，在多机分片采集、微批切分、乱序到达与策略版本演进场景下，保证逐条、微批、全批、乱序重排与多分片归约产生等价的过载预警模型参数。

## 子包分层（单向依赖图）

1. `quarry_batch_split`：遥测样本接入、时间窗边界校验（拦截超前未来窗口与过期迟到样本）、微批切片与可选填充槽位标记。
2. `ore_pad_filter`：传感器缺失哨兵与非有限读数隔离、填充槽位零贡献掩码、锚点平移方差统计，以及基于锁定特征尺度的特征归一化。
3. `crusher_canonical_red`：基于双双精度（high-low 误差补偿对）与规范样本键排序的确定性分片及微批归约累加器。
4. `liner_wear_accum`：衬板磨损期特征尺度指数加权锁定（仅在提交边界更新）、未归一化微批梯度累积、L2 范数裁剪与学习率衰减步进。
5. `tramp_iron_gate`：过铁瞬时电流尖峰重尾降权与异常损坏分片隔离裁决、跨批数值等价对拍、版本一致性与冻结批次阻断门控。
6. `crusher_wal_repo`：SQLite WAL 参数账本、策略/尺度版本快照、检查点保存、`BEGIN IMMEDIATE` 乐观锁修订校验、幂等提交、版本回滚与迟到批次撤回冻结。
7. `crush_parity_cli`：五态等价验证器（逐条 / 微批 / 全批 / 乱序 / 分片）、故障样本回放器与 `tracemalloc` 线性复杂度基准测试。
8. `window_reconcile`（兼容别名 `window_continuation`、`batch_window_reconcile`）：上报窗口接续协议——开窗绑定不可变策略快照、分段乱序/重试/重连补报持久化、整窗粒度 `(shard_id, sample_key)` 去重、空槽与超窗拦截、分段双精度累加器归并与整窗单遍对账、系统侧早预警/终结算发布时机决策与发布留痕、回滚后窗口与旧分段冻结失效；`replay.py` 提供全叙事回放与千条读数预算基准。

## 跨模块状态与版本传播

- `crusher_wal_repo` 维护当前生效的 `policy_version`、`scale_version`、乐观锁 `revision`、模型权重及冻结批次集合。
- 每次批处理执行前，`ore_pad_filter`、`crusher_canonical_red` 与 `liner_wear_accum` 共同绑定同一份不可变的策略与特征尺度快照，避免微批内部尺度漂移破坏批间等价性。
- `tramp_iron_gate` 校验待提交提案与账本当前活动版本、修订号及冻结列表的一致性；若期间发生版本回滚或迟到分片撤回，陈旧计算结果将被标记为 `FROZEN_STALE` 并拒绝落盘。
- 窗口接续流中，分段接入只写入 `window_reconcile` 的窗口/分段/读数表，不推进账本修订号，因此掉线重连后的补报不会因乐观锁冲突而丢失；窗口在开窗时固化 `PolicyState` 快照，结算时以该快照计算“与整窗一致”的过载参数，并以幂等批次 `window:<window_id>` 一次性提交账本。分段归并提案与整窗单遍提案的最大偏差进入对账报告（默认容差 1e-9）。
- 预警发布时机由 `window_reconcile` 的 `AlarmPublishPolicy` 决定：稀疏/低覆盖的严重局部信号只 `HOLD_PENDING`，达到更严的早预警阈值与覆盖/样本下限才发布 `PUBLISH_EARLY` 临时预警；终结算对账通过后按 `overload_alarm_threshold` 发布 `PUBLISH_FINAL_ALARM`/`PUBLISH_FINAL_CLEAR`，对账漂移、全分片隔离或窗口冻结时 `SUPPRESS`。预警风险口径为原始有效样本的过载标签加权均值（过铁降权只作用于模型结算参数，不掩盖憋车电流信号）。
- 回滚冻结的结算批次（`window:<window_id>`）或 `retract_window_ids` 会经协调器钩子把对应窗口置为 `FROZEN`，其后的分段与结算均返回 `409 WINDOW_FROZEN`，旧分段不再入账；新窗口绑定回滚后的修订号继续服务。
- 窗口热路径为 O(N)：分段接入只做批量落库与常数维增量双精度聚合（早预警决策），完整分段-整窗对账仅在显式 `settle`/`evaluate` 时执行；千条读数的耗时与 `tracemalloc` 峰值以 `window-bench` 对照现有 `bench` 基准的预算为限。
