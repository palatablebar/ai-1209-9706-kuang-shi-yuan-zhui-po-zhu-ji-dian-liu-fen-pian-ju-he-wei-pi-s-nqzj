# 接口与数据契约规范

## 遥测样本结构

每条圆锥破遥测样本包含：
- `crusher_id` (str): 破碎机设备编号（如 `CRUSHER-01`）
- `shard_id` (str): 采矿工位/采集分片标识
- `sample_key` (str): 跨分片全局确定性排序键
- `event_ts_ms` (int): 采集时间戳（毫秒）
- `css_mm` (float): 闭边排料口尺寸（mm）
- `motor_amps` (float): 主机工作电流（A）
- `hydro_mpa` (float): 液压系统压力（MPa）
- `feed_tph` (float): 给矿瞬时流量（t/h）
- `overload_label` (float): 过载风险标签（0.0 ~ 1.0）
- `sample_weight` (float): 样本权重（> 0.0）
- `is_padded` (bool): 是否为微批补齐填充槽位

## CLI 子命令

入口：`python3 -m cone_crush_align.cli`
- `demo`：运行标准多台圆锥破微批对齐主流程并输出诊断 JSON。
- `bench --items <N> --batch-size <B>`：运行线性吞吐、P95 时延与 `tracemalloc` 峰值内存基准。
- `fault-replay`（别名 `fuzz`）：回放大偏移抵消、零方差保护、填充隔离、未来时间窗拦截、五态等价、过铁降权与回滚撤回冻结场景。
- `window-replay`（别名 `window-fuzz`，`--no-perf` 可跳过千条性能块）：回放批次接续上报、乱序补齐、掉线重连补报、重试幂等、空槽/超窗剔除、早预警/终结算发布时机与回滚冻结旧分段的完整场景，并附带 1000 条读数的窗口流耗时/峰值内存预算。
- `window-bench --items <N> --segment-size <S> [--seed <K>]`：对“开窗→分段乱序上报（含一次重试）→对账结算”全链路做 O(N) 耗时与 `tracemalloc` 峰值内存测量，并与现有 `bench` 同规模基准比较预算。
- `serve --host <H> --port <P> [--db <PATH>]`：启动内置标准库 HTTP 服务。

## 窗口接续上报与对账契约（window_reconcile）

逻辑上报窗口（report window）是权威整窗分析纪元，在开窗时绑定一份不可变策略/尺度快照（`policy_version`、`scale_version`、`base_revision` 与完整 `PolicyState`）。遥测以多个接续分段（segment）到达，允许乱序、重试与掉线后补报。

- 窗口标识：`window_id`（必填）；分段标识：`segment_id`（或缺省取 `batch_id`）；幂等键缺省为 `window-seg:<window_id>:<segment_id>`。
- 分段入口同时存在于：
  - `POST /api/v1/crusher/windows/{window_id}/segments`（路径参数注入 `window_id`）；
  - 既有 `POST /api/v1/crusher/batches`：请求体携带 `window_id` 时自动路由到同一接续协议，`batch_id` 即 `segment_id`。
- 入账规则：
  - 重试（同 `window_id`+`segment_id` 或同幂等键且摘要一致）返回 `deduplicated=true`，不新增读数、不推进任何修订号；同标识不同摘要返回 `409 IDEMPOTENCY_DIGEST_MISMATCH`。
  - 读数在整窗范围内按 `(shard_id, sample_key)` 去重；跨分段重复（含重叠补报）计入 `rejected_duplicate`，不重复入账。
  - `is_padded=true` 的空槽计入 `padded_slots` 但不入库；`event_ts_ms > window_end_ms` 计 `rejected_future`；`event_ts_ms < window_start_ms - late_grace_ms` 计 `rejected_expired`。
  - 哨兵/非有限/越界探针仍登记但在过滤阶段零贡献隔离（沿用 `ore_pad_filter` 语义）。
- 结算 `POST /api/v1/crusher/windows/{window_id}/settle`：
  - 将各分段已入账读数按规范键归并为双精度双累加器状态，与单遍整窗参考实现比较权重/偏置/均值/方差，输出 `reconciliation`（含各维最大偏差、`reconciled`、`window_digest`、唯一读数数与分段数）；容差取 `window_publish.reconcile_tol`（默认 1e-9），超过 `reconcile_quarantine_tol`（默认 1e-5）判定漂移并抑制权威预警。
  - 结算参数即整窗参数（常见路径下分段归并与单遍结果位级一致）；结算以一个幂等账本批次 `window:<window_id>` 经 `CrusherWalRepository.commit_batch` 提交，携带开窗时的 `expected_revision`。重复结算返回 `SETTLED_DEDUPLICATED`。
  - 结算后再收分段返回 `409 WINDOW_SETTLED`；回滚冻结结算批次后窗口置 `FROZEN`，任何分段/结算返回 `409 WINDOW_FROZEN`，旧分段全部失效；新窗口绑定回滚后的修订号可继续结算。
- 发布时机由系统决策（`decide_alarm_publication` / `AlarmPublishPolicy`，配置段 `window_publish`）：
  - `EARLY`：部分窗口风险（有效样本 `overload_label` 加权均值，原始遥测口径，不受过铁降权乘数影响）达到 `early_immediate_threshold`（默认 0.80）且覆盖率 ≥ `early_min_coverage`（默认 0.25，优先按 `expected_sample_count`/`expected_segment_count`，否则按时间跨度）且有效样本 ≥ `early_min_active_samples`（默认 6）时，发布 `PUBLISH_EARLY` 临时预警（`provisional=true`，落 `window_publications`），供憋车提前处置；不满足则 `HOLD_PENDING` 继续等补报。
  - `FINAL`：对账通过后，风险 ≥ `final_alarm_threshold`（默认沿用 `gate.overload_alarm_threshold=0.72`）发布 `PUBLISH_FINAL_ALARM`，否则 `PUBLISH_FINAL_CLEAR`；对账漂移、全分片隔离或窗口冻结时 `SUPPRESS`。
  - `POST /api/v1/crusher/windows/{window_id}/evaluate` 对当前已持久化读数做一次完整评估并返回决策（不落发布记录；分段入口在满足早预警条件时自动记录）。
- 查询：`GET /api/v1/crusher/windows`（列表+状态计数，`?limit=`）、`GET /api/v1/crusher/windows/{window_id}`（窗口、分段、发布记录、事件、结算对账快照）。

## HTTP API 契约

- `GET /healthz`：健康检查，返回 `200` 与当前服务及账本状态摘要。
- `GET /routes`：返回全部已注册路由与方法说明。
- `GET /api/v1/crusher/state`：查询当前策略版本、尺度版本、乐观锁修订号、模型参数及冻结/已提交批次计数（含 `windows` 窗口状态计数）。
- `POST /api/v1/crusher/batches`：提交遥测批次并执行分片微批对齐与提交；支持 `expected_revision`、`policy_version`、`scale_version` 校验，冲突返回 `409`，非法输入返回 `400`；携带 `window_id` 时走窗口接续协议。
- `POST /api/v1/crusher/windows`：开窗并绑定当前策略快照；`POST /api/v1/crusher/windows/{id}/segments|evaluate|settle` 见上节。
- `POST /api/v1/crusher/policies/rollback`：执行版本回滚或迟到批次撤回并冻结受影响批次（响应新增 `frozen_window_ids`；请求支持 `retract_window_ids` 显式撤回窗口），冲突返回 `409`。
- `GET /api/v1/crusher/audit`：查询提交账本、检查点快照与审计事件流水。
- 未定义路由统一返回 `404`。
