> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# spin_pump_reduce

化纤纺丝箱体多计量泵入口/出口压差微批梯度累积与重排等价系统（纯 Python 3.11 标准库实现）。

## 功能概述

- 接入纺丝箱体各工位计量泵的入口/出口熔体压力（$\Delta P = P_{\text{out}} - P_{\text{in}}$）、熔体温度与特性粘度观测，按时间窗索引与微批切片。
- 隔离无效探头哨兵值，对填充（padding）哑槽位进行零权重掩码隔离，并保护零尺度配置与高偏置基线场景下的数值稳定性。
- 使用高精度 `Decimal` 按规范键归约，保证逐条、微批、合批、乱序到达与多分片合并五种执行路径产生严格一致的归约结果与梯度权重更新。
- 版本化规则存储（SQLite WAL）、幂等检查点提交、乐观锁回滚与滤网组件堵塞裁决，同步冻结回滚撤回的陈旧批次。
- 整箱压差分段补传接续：按 `segment_id`/`sample_id` 去重，容忍乱序、重发、空段/空槽与超前读数（水位线延后并可追放）；分段会话在结清时走与整箱直报完全相同的对账路径，落账衰减参数、换网结论与规范摘要严格一致。
- 缺段换网提示发布策略：按分段/读数覆盖度、关键泵位证据强度与分值裕度决定 `HOLD` / `PUBLISH_EARLY` / `PUBLISH_FINAL` / `PUBLISH_PARTIAL` / `PUBLISH_DEADLINE`，既不在证据不足时误报换网，也不以无限等齐错过检修；回滚后旧版在途分段会话立即作废。
- 千级泵组接续基准：分段接续路径的耗时与 `tracemalloc` 峰值内存均不超过整箱直报的 2 倍（`segment-replay` 命令内置硬校验）。

## 目录结构

- `src/spin_pump_reduce/spinneret_intake/`：计量泵压差批次接入、时间窗归属与微批切分
- `src/spin_pump_reduce/melt_scale_guard/`：熔体温度/粘度特征缩放、无效探头隔离与填充槽位零贡献掩码
- `src/spin_pump_reduce/pump_decimal_agg/`：高精度 `Decimal` 规范键归约与分片合并
- `src/spin_pump_reduce/denier_grad_sched/`：压差衰减权重微批梯度累积、裁剪与版本化学习率调度
- `src/spin_pump_reduce/pack_clog_gate/`：滤网组件堵塞阈值裁决与离群泵分片降权隔离
- `src/spin_pump_reduce/spin_version_store/`：SQLite WAL 规则版本库、幂等检查点与乐观锁回滚
- `src/spin_pump_reduce/pump_reconcile_log/`：端到端对账摘要、批前后守恒校验与审计日志
- `src/spin_pump_reduce/segment_replay/`：整箱分段补传会话、乱序/重发/空段/超前读数收敛、缺段换网提示发布时机裁决与接续-直报 2 倍性能校验
- `src/spin_pump_reduce/melt_fuzz_bench/`：五态等价对拍器、故障回放与线性性能内存基准
- `src/spin_pump_reduce/cli.py`：命令行入口（`demo` / `bench` / `fault-replay` / `serve`）
- `src/spin_pump_reduce/http_api.py`：标准库 HTTP 接口服务

## 快速运行

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m spin_pump_reduce.cli demo
PYTHONPATH=src python3 -m spin_pump_reduce.cli bench --items 1500 --batch-size 50
PYTHONPATH=src python3 -m spin_pump_reduce.cli fault-replay
PYTHONPATH=src python3 -m spin_pump_reduce.cli segment-replay --pumps 1000 --segments 20
PYTHONPATH=src python3 -m spin_pump_reduce.cli serve --host 0.0.0.0 --port 8000
```

`segment-replay` 依次执行：乱序/重发/空段/空槽/超前读数的分段-整箱严格等价、水位线追放等价、缺段发布时机时间线（早报→确认不反转）、缺段截止/部分结清防护、回滚作废在途分段，以及千级泵组接续相对整箱直报的耗时/峰值内存 ≤2× 校验；全部通过退出码为 0。

## 容器启动

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18393/healthz
```
