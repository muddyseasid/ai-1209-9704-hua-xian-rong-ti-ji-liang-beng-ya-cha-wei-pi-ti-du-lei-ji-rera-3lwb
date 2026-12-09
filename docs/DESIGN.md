# 系统架构与模块设计

## 1. 分层与有向无环依赖

系统由 9 个职责独立的功能子包与顶层 CLI / HTTP 入口构成，严格保持单向依赖关系：

1. `spin_version_store`：位于最底层，基于 SQLite WAL 模式持久化规则版本表、活动版本指针、幂等提交检查点、冻结批次清单与审计日志。
2. `spinneret_intake`：独立接入层，完成原始传感载荷解析、时间窗归属、未来时间窗拦截（基于水位线 `current_watermark_epoch`）、规范载荷摘要计算与微批切片。
3. `melt_scale_guard`：依赖版本库与接入契约，执行填充槽位零贡献掩码、无效探头哨兵隔离、基线中心化、熔体温粘补偿及零尺度保护。
4. `pump_decimal_agg`：依赖保护层与版本库，在 50 位十进制精度上下文中按 `(window_id, beam_id, pump_slot)` 规范键归约并支持跨分片合并。
5. `denier_grad_sched`：依赖归约层与版本库，在微批边界累积充分统计量，于宏步提交时完成全局 L2 梯度裁剪与衰减学习率更新，并在规则换版或回滚时清空未提交缓冲。
6. `pack_clog_gate`：依赖梯度权重、归约结果与版本库，对各泵位计算堵塞分值与分片离散度，输出 `NORMAL`、`WARN_WATCH`、`REPLACE_PACK` 与 `QUARANTINED` 裁决。
7. `pump_reconcile_log`：串联全链路执行，校验批前与批后加权质量守恒，持久化检查点与对账事件，并在回滚时同步恢复调度器权重。
8. `segment_replay`：整箱分段补传接续层。以稳定 `segment_id` 与 `sample_id` 去重收敛乱序、重发、空段/空槽与超前读数；维护分段覆盖度并由 `publication` 策略决定换网提示发布时机；结清时把去重并集交回 `pump_reconcile_log` 的同一条整箱直报路径，因此落账参数与裁决严格等价；回滚时作废所有钉在撤回版本上的在途会话。
9. `melt_fuzz_bench`：提供五态等价对拍验证、多场景故障回放以及基于 `tracemalloc` 的线性复杂度基准测试；`segment_replay.verification` 另提供分段等价、发布时间线、回滚作废与千级泵组接续 ≤2× 耗时/内存校验。

## 2. 跨模块状态与版本传播

- 所有批处理请求均携带或绑定至当前生效的 `rule_version`。
- `melt_scale_guard`、`pump_decimal_agg`、`denier_grad_sched` 与 `pack_clog_gate` 在执行前通过版本库确认目标批次未被冻结且规则版本与当前活动版本一致。
- 当触发 `rollback_policy` 回滚至历史版本时，高于目标版本的已提交批次会被标记为 `RETRACTED` 并写入 `frozen_batches` 表；同时 `DenierGradScheduler` 清空半程微批缓存并恢复至目标版本最新有效检查点权重，阻止陈旧版本脏数据继续参与后续更新。

## 3. 数值稳定性与重排等价设计

- **基线中心化**：在缩放与平方前先扣除规则基线压差 `dp_baseline_mpa`，避免高静压偏置下的有效数字丢失。
- **零贡献掩码**：填充槽位与隔离哨兵的 `effective_weight` 与特征值均强制置零，不计入 `valid_count` 与统计矩。
- **规范键精确累加**：在微批和分片阶段保留 `Decimal` 充分统计量（权重和、加权一阶和、加权二阶和），使逐条、微批、合批、随机重排及分片合并五种路径在归约、梯度和组件裁决上保持严格一致。

## 4. 分段补传等价与换网提示发布时机

- **同一条落账路径**：分段会话只负责传输态收敛（段身份去重、样本身份去重、乱序缓存、空段计数、超前读数随水位线处理）；结清时把去重后的规范观测并集交给 `PumpReconcileService.process_batch`，与整箱直报共用接入切片、掩码、Decimal 归约、梯度步进、裁决、检查点与审计，因此分段乱序/重发/空槽/超前不改变落账衰减参数与换网结论。
- **重发幂等**：相同 `segment_id` 且载荷摘要一致的重发直接确认且不重复计入；相同 `sample_id` 的重叠读数折叠；同身份不同载荷以冲突拒绝。
- **版本在途作废**：会话在首个分段时钉住 `rule_version`；回滚（或规则换版）使活动版本变化时，钉在撤回版本（`rule_version > target_version`）上的开放会话被标记 `VOIDED` 并写审计，后续提交/结清抛出 `SegmentVersionVoidedError`，且不产生检查点、不移动调度器权重；已提交的高版本批次仍由版本库冻结与撤回。
- **发布时机策略**：`AlertPublicationPolicy` 以分段/读数覆盖度、关键 `REPLACE_PACK` 槽位的有效样本数与分值相对阈值的裕度为输入。证据充分且覆盖度达下限可 `PUBLISH_EARLY`（避免等待无关缺段错过检修）；否则 `HOLD` 并给出缺失段；到达 `deadline_epoch` 或显式 `force` 结清时发布 `PUBLISH_DEADLINE`/`PUBLISH_PARTIAL` 并标注完整度与置信度，关键段缺失时不会产出 `REPLACE` 告警。提前告警按 `(会话, 动作, 槽位签名)` 去重，最终裁决与整箱直报一致，杜绝分段送达导致的提示反转。
- **千级规模预算**：千泵拓扑下分段接续的额外成本仅为 O(N) 去重与会话簿记，重计算仍只执行一次；`segment_replay` 基准以 `tracemalloc` 峰值与 `perf_counter` 耗时对比直报，要求两者比值均 ≤ 2。
