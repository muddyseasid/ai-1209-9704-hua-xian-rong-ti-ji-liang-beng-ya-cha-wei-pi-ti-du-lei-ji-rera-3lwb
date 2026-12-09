# 接口与数据契约规范

## 1. CLI 子命令规范

入口：`python3 -m spin_pump_reduce.cli`

| 子命令 | 参数 | 输出说明 |
|---|---|---|
| `demo` | 无 | 运行合成纺丝箱体样本批，输出 JSON 诊断报告与状态摘要 |
| `bench` | `--items`（默认 1500）、`--batch-size`（默认 50） | 输出总耗时、吞吐量、P95 单批耗时、`tracemalloc` 峰值内存及 2N/N 扩展比 |
| `fault-replay`（别名 `fuzz`） | `--seed`（默认 42） | 执行五态等价性验证与 6 类故障回放，全部通过返回退出码 0 |
| `segment-replay`（别名 `segments`/`seg-replay`） | `--seed`（默认 42）、`--pumps`（默认 1000）、`--segments`（默认 20） | 分段补传等价、缺段发布时机、回滚作废在途分段与千级泵组接续 ≤2× 耗时/内存校验，全部通过返回退出码 0 |
| `serve` | `--host`、`--port`、`--db-path` | 启动标准库 `ThreadingHTTPServer` 服务 |

## 2. HTTP API 契约

| 方法与路径 | 请求体 / 参数 | 响应状态码与语义 |
|---|---|---|
| `GET /healthz` | 无 | `200`：返回服务状态与当前 `active_rule_version` |
| `GET /routes` | 无 | `200`：返回全部已注册路由清单 |
| `GET /api/v1/spin/state` | 无 | `200`：返回活动规则、当前衰减权重、`step_index` 与检查点计数 |
| `POST /api/v1/spin/batches` | JSON：`batch_id`, `idempotency_key`, `readings`, 可选 `micro_batch_size`, `current_watermark_epoch`, `rule_version` | `201` 新批次提交成功；`200` 幂等重放；`400` 载荷非法；`409` 幂等冲突、版本不匹配或批次已被冻结 |
| `POST /api/v1/spin/policies/rollback` | JSON：`target_version`, `expected_current_version`, 可选 `reason` | `200` 回滚成功并返回冻结批次清单与被作废的在途分段会话；`404` 目标版本不存在；`409` 乐观锁版本冲突 |
| `POST /api/v1/spin/box-sessions` | JSON：`box_batch_id`, `idempotency_key`，可选 `session_id`, `expected_segment_count`, `expected_reading_count`, `expected_segment_ids`, `expected_channels`, `rule_version`, `micro_batch_size`, `watermark_epoch`, `policy`（`early_coverage`/`full_coverage`/`early_score_margin_ratio`/`early_min_valid_samples`/`deadline_epoch`） | `201` 分段会话已打开；`400` 载荷非法；`409` 会话已存在或版本不匹配 |
| `GET /api/v1/spin/box-sessions` | 无 | `200`：全部分段会话快照（覆盖度、缺失段序号、超前读数计数、状态） |
| `GET /api/v1/spin/box-sessions/{session_id}` | 无 | `200`：单会话快照；`404` 会话不存在 |
| `POST /api/v1/spin/box-sessions/{session_id}/segments` | JSON：`segment_id`, `segment_seq`, `readings`, 可选 `total_segments`, `attempt`, `watermark_epoch`, `rule_version`, `logical_epoch` | `200` 段已接收（重发返回 `duplicate_segment=true` 且不重复落账）；`400` 载荷非法；`404` 会话不存在；`409` 段冲突/会话已结清/旧版在途段已作废 |
| `POST /api/v1/spin/box-sessions/{session_id}/watermark` | JSON：`watermark_epoch` | `200` 水位线推进并返回当前超前读数计数 |
| `POST /api/v1/spin/box-sessions/{session_id}/evaluate-alert` | JSON 可选：`now_epoch`, `policy` | `200`：发布裁决（`HOLD`/`PUBLISH_EARLY`/`PUBLISH_FINAL`/`PUBLISH_PARTIAL`/`PUBLISH_DEADLINE`）与可能新增的告警记录（同结论去重） |
| `POST /api/v1/spin/box-sessions/{session_id}/complete` | JSON 可选：`watermark_epoch`, `force`, `idempotency_key` | `201` 结清并返回与整箱直报一致的 `report` 及最终发布裁决；`200` 重复结清/幂等重放；`409` 仍缺段且未 `force`（响应含 `missing_segment_seqs`）、旧版会话已作废或幂等冲突 |
| `GET /api/v1/spin/box-sessions/{session_id}/alerts` | 无 | `200`：该会话已发布的告警记录 |
| `GET /api/v1/spin/audit` | 无 | `200`：返回近期审计事件与批次检查点列表 |
| 未知路径 | 任意 | `404`：`{"error": "not_found", ...}` |

## 3. 核心数据字段约束

- `PumpProbeReading`：`sample_id`、`beam_id`、`pump_slot` 非空；`window_epoch >= 0`；支持 `is_padding` 与 `probe_status` 标记。
- 物理合法范围（超出即触发探头隔离）：`melt_temp_c` 位于 `[150.0, 420.0]`，`intrinsic_visc` 位于 `[0.05, 4.50]`，压力字段为有限浮点数且不命中哨兵码集合。
- `SpinRuleVersion`：所有比例、基线、学习率与裁剪阈值均以十进制字符串持久化于 SQLite，确保跨进程无精度损失恢复。
