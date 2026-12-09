# 运行与运维手册

## 1. 环境变量

- `SPIN_PUMP_DB_PATH`：SQLite WAL 数据库文件路径；未设置时在存在 `/data` 目录的容器内默认使用 `/data/spin_pump.db`，本地运行默认使用当前目录下的 `spin_pump.db`。
- `PYTHONPATH`：源码运行需包含 `src`（容器内已预设 `/app/src`）。

## 2. 状态诊断流程

1. 调用 `GET /healthz` 确认服务存活及当前活动规则版本。
2. 调用 `GET /api/v1/spin/state` 查看当前衰减权重矢量、`step_index`、已提交批次数与已冻结批次数。
3. 调用 `GET /api/v1/spin/audit` 排查近期 `BATCH_RECONCILED`、`RULE_ROLLED_BACK` 与 `BATCH_FROZEN` 事件。
4. 若发生规则参数异常变更，通过 `POST /api/v1/spin/policies/rollback` 传入当前活动版本号作为乐观锁条件，回滚后所有基于旧版规则提交的批次将被自动冻结。

## 3. 回归验证与基准检查

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m spin_pump_reduce.cli fault-replay
PYTHONPATH=src python3 -m spin_pump_reduce.cli segment-replay --pumps 1000 --segments 20
PYTHONPATH=src python3 -m spin_pump_reduce.cli bench --items 1500 --batch-size 50
```

`segment-replay` 输出中六个场景须全部 `passed=true`，且 `perf.within_two_x=true`（`time_ratio`/`memory_ratio` 均不超过 2）；若回滚后仍有旧版分段被接收，检查审计事件 `SEGMENT_SESSION_VOIDED` 与 `SEGMENT_SESSIONS_VOIDED`。
