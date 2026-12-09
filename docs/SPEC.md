# 接口与数据契约规范

## 1. CLI 子命令规范

入口：`python3 -m spin_pump_reduce.cli`

| 子命令 | 参数 | 输出说明 |
|---|---|---|
| `demo` | 无 | 运行合成纺丝箱体样本批，输出 JSON 诊断报告与状态摘要 |
| `bench` | `--items`（默认 1500）、`--batch-size`（默认 50） | 输出总耗时、吞吐量、P95 单批耗时、`tracemalloc` 峰值内存及 2N/N 扩展比 |
| `fault-replay`（别名 `fuzz`） | `--seed`（默认 42） | 执行五态等价性验证与 6 类故障回放，全部通过返回退出码 0 |
| `serve` | `--host`、`--port`、`--db-path` | 启动标准库 `ThreadingHTTPServer` 服务 |

## 2. HTTP API 契约

| 方法与路径 | 请求体 / 参数 | 响应状态码与语义 |
|---|---|---|
| `GET /healthz` | 无 | `200`：返回服务状态与当前 `active_rule_version` |
| `GET /routes` | 无 | `200`：返回全部已注册路由清单 |
| `GET /api/v1/spin/state` | 无 | `200`：返回活动规则、当前衰减权重、`step_index` 与检查点计数 |
| `POST /api/v1/spin/batches` | JSON：`batch_id`, `idempotency_key`, `readings`, 可选 `micro_batch_size`, `current_watermark_epoch`, `rule_version` | `201` 新批次提交成功；`200` 幂等重放；`400` 载荷非法；`409` 幂等冲突、版本不匹配或批次已被冻结 |
| `POST /api/v1/spin/policies/rollback` | JSON：`target_version`, `expected_current_version`, 可选 `reason` | `200` 回滚成功并返回冻结批次清单；`404` 目标版本不存在；`409` 乐观锁版本冲突 |
| `GET /api/v1/spin/audit` | 无 | `200`：返回近期审计事件与批次检查点列表 |
| 未知路径 | 任意 | `404`：`{"error": "not_found", ...}` |

## 3. 核心数据字段约束

- `PumpProbeReading`：`sample_id`、`beam_id`、`pump_slot` 非空；`window_epoch >= 0`；支持 `is_padding` 与 `probe_status` 标记。
- 物理合法范围（超出即触发探头隔离）：`melt_temp_c` 位于 `[150.0, 420.0]`，`intrinsic_visc` 位于 `[0.05, 4.50]`，压力字段为有限浮点数且不命中哨兵码集合。
- `SpinRuleVersion`：所有比例、基线、学习率与裁剪阈值均以十进制字符串持久化于 SQLite，确保跨进程无精度损失恢复。
