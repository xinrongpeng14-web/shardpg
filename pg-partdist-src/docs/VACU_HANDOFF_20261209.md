# ShardPG `shardpg-vacu` 迁移交接与未完成事项记录（2026-12-09）

> 迁移背景：原开发机 `zhanhao@34.31.210.7` 即将关机，本文档记录截至 2026-12-09 的代码状态、GitHub 分支同步情况、尚未完成/待排查的 VACU 事项，以及迁移至 `pxr@10.77.110.148` 的资产清单。

---

## 1. 代码与远端分支状态

- **远端仓库**：`https://github.com/CyanPandas/ShardPG.git`
- **`shardpg-vacu` 分支**：
  - 已在 GitHub 远端创建并同步 `origin/shardpg-vacu`。
  - 原开发机最后一次代码提交为 `daceb5fe`（2026-12-06，`Recover a moved prepared participant through its verified data-group leader`）。
  - 2026-12-09 已将工作区未提交的 `adaptive_follower_replay` 改动（与 12 月 6–7 日冻结构建 `budget-tree-6c61848feda2` 源码字节级一致）整理提交为 `7394f1f4`：
    - `pg-raft-src/include/pg_raft.h`、`pg-raft-src/src/pg_raft.c`、`pg-raft-src/src/raft_consensus.c`、`pg-raft-src/src/topology_monitor.c`：新增 `pg_raft.adaptive_follower_replay` GUC、带 term/config/incarnation 校验的 `RaftFollowerWork` 提示接口，以及基于前台 WAL/调度压力的自适应 follower 回放调度。
    - `pg-raft-src/test/test_follower_hint_epoch.py`、`pg-raft-src/test/test_follower_node_budget.py`：对应 C/Python 单测（在冻结构建 `budget-tree-6c61848feda2/regressions.log` 中全部 PASS）。
    - `pg-partdist-src/docs/CLOG_RECENT_QA.md`：分片 CLOG（`pg_shard_clog` / `pg_gclog` / `pg_xact`）问答记录。
- **`shardpg-submit` 分支核对**：
  - 原机 `/home/zhanhao/shardpg-submit` 已与远端 `origin/shardpg-submit`（`2256eff9`，2026-11-10）完全对应，无未推送代码提交；本地分支 `vacu-fa23-acceptance`（`44a3e2d8`）已是 `origin/shardpg-submit` 的祖先提交。
  - 原机 `shardpg-submit` 工作区仅余 `pg-partdist-src/tests/demo_report/README.txt` 说明文字微调，以及未追踪的本地演示验收产物（`docs/acceptance/new1-local-demo-20261110/`、`docs/integration/new1/系统功能演示报告.docx`）。
- **分支分叉说明**：
  - `shardpg-vacu` 与 `shardpg-submit` 自 `fa23c79f`（2026-10-30）起分叉；`shardpg-submit` 上有 19 个 `new1` 演示/适配提交尚未合入 `shardpg-vacu`。
  - 原机本地还存在未推送的历史分支 `shardpg-new`（`13cc6c4f`，2026-11-08，15 个独立提交），已打包为 git bundle 备份至 148 服务器以备查阅。
- **PostgreSQL 源码本地补丁**：
  - 仓库中的 `postgres-src/` 与 `citus-src/` 为空目录；原机 `/home/zhanhao/pg-citus-cluster/postgres-src`（基线 `REL_16_STABLE` `e9067809ee`）存在 2 个未提交补丁文件（`src/backend/access/transam/xloginsert.c` +77 行、`src/include/access/xloginsert.h` +23 行），已导出为 `postgres-src-xloginsert.patch` 备份至 148 服务器。

---

## 2. VACU 尚未完成 / 待继续推进的事项

基于 2026-12-05 ~ 12-07 冻结构建 `6c61848feda2` 的实测数据（`dec05-recovery/financial-6c61848feda2.json`、`retained-policy-comparison.md` 与 `VACU-meeting.pptx`）：

### 已完成的阶段性成果
- **既有积压场景（12 组全部完成）**：动态策略显著缩短追平时间，低峰中位数从 `27.75 s` 降至 `4.61 s`，脉冲负载中位数从 `22.29 s` 降至 `6.88 s`（缩短约 69%），脉冲写 P99 中位数基本持平（`6.45 ms` -> `6.59 ms`）。
- **常规短窗（24 组）与过载短窗（6 组）共 30 组全部通过**，且冻结构建的 6 项核心 C/Python 单测回归全部通过。

### 尚未完成与待排查项

1. **【高优先级】长窗第 2 轮（`tail-multi-2-adaptive`）提交结果未明故障根因排查**
   - **现象**：2026-12-07 长窗第 2 轮动态策略组因事务 `11085` 的 `COMMIT` 结果未明而中止（`policy-native-6c61848feda2-tail-multi-2-adaptive`）：
     - 06:51:31–32（北京时间）：节点 2 和节点 4 上的两个参与分支已投 YES 完成 prepare。
     - 06:52:34：协调者等待数据组 `102008` 的复制认领位超过 `60000 ms` 超时失败（当时持有者为 backend `10172`）。
     - 06:52:36：backend `10172` 完成另一笔事务 `10513` 的 ACK，整次调用耗时 `60.726 s`；随后驱动查证 `120 s`，三个 voter 均未返回 `11085` 终局。
   - **当前进展**：同版本、同快照独立补跑 `policy-retry-6c61848feda2-tail-multi-2-adaptive` 已通过（确认 62/120 笔，COMMIT P95 = `69.33 s`）。
   - **待办**：
     - 定位 backend `10172` 处理事务 `10513` ACK 耗时 60.7 s 的具体阻塞点；
     - 验证动态 follower 回放是否加剧了同一 Raft 组的复制认领位争用；
     - 补跑多轮长窗以统计该超时的复现频率，并修复/消除阻塞或完善超时恢复路径。
   - **现场备份**：原失败目录 `policy-native-6c61848feda2-tail-multi-2-adaptive` 与补跑目录 `policy-retry-6c61848feda2-tail-multi-2-adaptive` 已完整迁移至 148 服务器。

2. **【高优先级】长窗跨节点转账未达 P99 统计门槛（100 笔/轮）且 `ingress_pending` 拒绝偏高**
   - **现象**：每轮计划 120 笔跨节点转账，但所有已完成长窗（含独立补跑）实际核实确认仅 `62 ~ 69` 笔，均未达到 100 笔的 P99 报告门槛。
   - 第 1、3 轮对照（各计划 240 笔）：
     - 固定多工人：确认 138 笔，发送前排队超 60 s 共 65 笔，`ingress_pending` 暂拒 34 笔，其他 3 笔；
     - 动态策略：确认 132 笔，发送前排队超 60 s 共 54 笔，`ingress_pending` 暂拒 52 笔，其他 2 笔。
   - **待办**：排查动态策略下目标分片 `ingress_pending` 增多（34 -> 52 笔）的原因，并调整压测/调度以补齐每轮 ≥100 笔确认的 P99 有效样本。

3. **【中优先级】持续写入/过载场景前台写 P99 波动与驱动端排队因果验证**
   - **现象**：
     - 常规短窗双片场景中，动态策略第 3 轮写 P99 跃升至 `907.4 ms`（固定多工人 `215.2 ms`）；
     - 过载场景（200 次/秒）动态组多确认了转账（12/12 vs 9/12），但第 3 轮写 P99 飙升至 `48.94 s`（固定组 `28.01 s`）；分段中位数显示慢写主要卡在“计划到达至 SQL 发出前”（`48.95 s`），SQL 发出至回复仅 `16.03 ms`。
   - **待办**：拆解客户端驱动队列积压与服务端后台回放派发之间的因果关系，明确是否由前序慢请求阻塞单客户端连接/驱动槽位引起。

4. **【中优先级】结果聚合脚本修复与补跑合入**
   - `dec05-recovery/shipment-financial-results.py` 在调用 `final-policy-metrics.py` 第 30 行时触发 `KeyError: 'rows'`（见 `continuation-20261206T180127Z/queue.log` 末尾），需做字段兼容处理；
   - 补跑通过的 `policy-retry-6c61848feda2-tail-multi-2-adaptive` 尚未合入统一汇总 JSON。

5. **【中优先级】在新服务器（148）多核环境下复测与分支合入决策**
   - 原机 12 月 5–7 日全部实验跑在 2 vCPU 4 节点同机容器环境下；迁移到 `148` 后需在多核条件下重新评估 `adaptive_follower_replay` 参数（压力保持 1.25 s、受压派发间隔 20 s、受压批大小 12 / 空闲批大小 32、最大 2 通道）及对比收益；
   - 评估是否需要将 `shardpg-submit` 上独有的 19 个 `new1` 演示/节点退服/N01–N16 适配提交合入 `shardpg-vacu`。

---

## 3. 148 服务器（`pxr@10.77.110.148`）迁移布局

- 代码仓库（Git）：`/home/pxr/shardpg-vacu`（检出 `origin/shardpg-vacu`）
- Docker 镜像：`pg-test-env-snap:20260914-preinit`（从原机流式迁移，与所有 `dec05-recovery` 脚本兼容）
- 迁移备份目录：`/home/pxr/shardpg-vacu-backup/`
  - `dec05-recovery/`：全部顶层实验/分析脚本、结果 JSON、对比报告（`retained-policy-comparison.md`）、冻结构建 `budget-tree-6c61848feda2/`、最新汇报 `continuation-20261206T180127Z/VACU-meeting.pptx`，以及长窗第 2 轮失败现场与补跑目录（`policy-native-6c61848feda2-tail-multi-2-adaptive` / `policy-retry-6c61848feda2-tail-multi-2-adaptive`）
  - `ordinary-adaptive-dec04/`：`dec05-recovery` 依赖的公共驱动与工具脚本（`ha.py`、`trial.py`、`matrix.py`、`evidence_io.py` 等）
  - `release/` & `ranged-release/`：已打包的 `shardpg-runtime.deb` 与 `shardpgctl`
  - `patches/`：`postgres-src-xloginsert.patch`（相对于 `REL_16_STABLE` `e9067809ee`）与 `shardpg-new.bundle`（原机未推送本地分支归档）
  - `docs/`：`组会汇报_分片副本恢复_20261121/`、`数据库对等架构技术报告(1).docx`、`ShardPG_性能优化整理_20261014-20261020.md`、`性能调优_改动对话与实验数据_20261013-20261021.md`
