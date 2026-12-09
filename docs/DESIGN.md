# 系统架构与模块设计

## 1. 分层与有向无环依赖

系统由 8 个职责独立的功能子包与顶层 CLI / HTTP 入口构成，严格保持单向依赖关系：

1. `spin_version_store`：位于最底层，基于 SQLite WAL 模式持久化规则版本表、活动版本指针、幂等提交检查点、冻结批次清单与审计日志。
2. `spinneret_intake`：独立接入层，完成原始传感载荷解析、时间窗归属、未来时间窗拦截（基于水位线 `current_watermark_epoch`）、规范载荷摘要计算与微批切片。
3. `melt_scale_guard`：依赖版本库与接入契约，执行填充槽位零贡献掩码、无效探头哨兵隔离、基线中心化、熔体温粘补偿及零尺度保护。
4. `pump_decimal_agg`：依赖保护层与版本库，在 50 位十进制精度上下文中按 `(window_id, beam_id, pump_slot)` 规范键归约并支持跨分片合并。
5. `denier_grad_sched`：依赖归约层与版本库，在微批边界累积充分统计量，于宏步提交时完成全局 L2 梯度裁剪与衰减学习率更新，并在规则换版或回滚时清空未提交缓冲。
6. `pack_clog_gate`：依赖梯度权重、归约结果与版本库，对各泵位计算堵塞分值与分片离散度，输出 `NORMAL`、`WARN_WATCH`、`REPLACE_PACK` 与 `QUARANTINED` 裁决。
7. `pump_reconcile_log`：串联全链路执行，校验批前与批后加权质量守恒，持久化检查点与对账事件，并在回滚时同步恢复调度器权重。
8. `melt_fuzz_bench`：提供五态等价对拍验证、多场景故障回放以及基于 `tracemalloc` 的线性复杂度基准测试。

## 2. 跨模块状态与版本传播

- 所有批处理请求均携带或绑定至当前生效的 `rule_version`。
- `melt_scale_guard`、`pump_decimal_agg`、`denier_grad_sched` 与 `pack_clog_gate` 在执行前通过版本库确认目标批次未被冻结且规则版本与当前活动版本一致。
- 当触发 `rollback_policy` 回滚至历史版本时，高于目标版本的已提交批次会被标记为 `RETRACTED` 并写入 `frozen_batches` 表；同时 `DenierGradScheduler` 清空半程微批缓存并恢复至目标版本最新有效检查点权重，阻止陈旧版本脏数据继续参与后续更新。

## 3. 数值稳定性与重排等价设计

- **基线中心化**：在缩放与平方前先扣除规则基线压差 `dp_baseline_mpa`，避免高静压偏置下的有效数字丢失。
- **零贡献掩码**：填充槽位与隔离哨兵的 `effective_weight` 与特征值均强制置零，不计入 `valid_count` 与统计矩。
- **规范键精确累加**：在微批和分片阶段保留 `Decimal` 充分统计量（权重和、加权一阶和、加权二阶和），使逐条、微批、合批、随机重排及分片合并五种路径在归约、梯度和组件裁决上保持严格一致。
