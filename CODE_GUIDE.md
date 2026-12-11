# ShardPG 最新源码阅读导览 (`new2`)

本目录已去除全部实验日志、运行数据、编译产物、旧快照与 `.DS_Store` 等冗余内容，仅保留可直接阅读与编译的 4 个干净源码树及构建脚本。

## 目录结构

| 目录 | 大小 | 说明 |
| :--- | :---: | :--- |
| `pg-partdist-src/` | 4.1 MB | **核心阅读区**：ShardPG 分布式事务（1PC/2PC）、TSO/ShardXid、可见性、分片 WAL 与回放 |
| `pg-raft-src/` | 1.3 MB | **核心阅读区**：多组 Raft 共识引擎、原生段日志 `raft_data_log` 与组提交刷盘 |
| `citus-src/` | 46 MB | 分布式执行器与连接管理（仅 7 个核心文件有定制改动，见下方清单） |
| `postgres-src/` | 128 MB | PostgreSQL 内核（仅 4 个核心文件有定制改动，见下方清单） |

---

## 推荐阅读顺序（按 5 轮性能优化主线）

### 1. 分布式事务引擎（2PC / 1PC / 异步解热锁 / 内存化状态机）
- `pg-partdist-src/src/dtx_pending.c` & `include/dtx_pending.h` — 异步快速收尾、纯 C `ConditionVariable` 唤醒引擎、无 `fork()` 后台清理
- `pg-partdist-src/src/dtx/dtx_coordinator.c` & `include/dtx_coordinator.h` — 协调节点 2PC/1PC 协调逻辑与共享内存状态机
- `pg-partdist-src/src/dtx/dtx_participant.c` & `include/dtx_participant.h` — 参与者 `PREPARE` / `COMMIT PREPARED` 执行路径
- `pg-partdist-src/src/dtx/dtx_rpc.c` & `include/dtx_rpc.h` — 节点间 RPC 通信与零额外 RTT 1PC 捎带提交
- `pg-partdist-src/src/raft_boundary.c` — 事务提交与 Raft 复制边界整合

### 2. Raft 共识引擎、原生段日志与跨分片合批
- `pg-raft-src/src/raft_data_log.c` & `include/raft_data_log.h` — 原生 C 段日志存储 + 组提交（Group Commit）拼车刷盘
- `pg-raft-src/src/raft_consensus.c` & `include/pg_raft.h` — HardState 按需落盘、跨分片 `RMB1` 二进制合批协议与 4-lane 跨后端拼包
- `pg-raft-src/src/pg_raft.c` & `src/raft_leader.c` — Raft 扩展入口与 Leader 状态管理

### 3. 全局时钟 TSO、分片 XID 与无锁可见性
- `pg-partdist-src/src/tso.c` & `src/tso_client.c` — 共享内存 TSO 分配与客户端缓存
- `pg-partdist-src/src/shard_xid.c` & `include/shard_xid.h` — `ShardXid` 4096 批量预取与去全局大锁
- `pg-partdist-src/src/shard_visibility.c` & `src/shard_clog.c` — 分布式快照与无锁可见性判断

### 4. 分片 WAL、回放与入口
- `pg-partdist-src/src/pg_partdist.c` — 扩展初始化、Hook 注册与核心入口
- `pg-partdist-src/src/wal/` — 分片 WAL 写入队列与同步逻辑
- `pg-partdist-src/src/replay/` — 备副本回放、路由与 Checkpoint

---

## `postgres-src` 与 `citus-src` 中的定制改动清单

阅读上游大仓库时，**无需通读全量代码**，直接看以下修改过的文件即可：

- **`postgres-src/`（4 个文件）**：
  - `postgres-src/src/include/access/xact.h`
  - `postgres-src/src/backend/access/transam/xact.c`
  - `postgres-src/src/backend/access/transam/xloginsert.c`
  - `postgres-src/src/backend/access/heap/heapam.c`
- **`citus-src/`（7 个文件）**：
  - `citus-src/src/include/distributed/connection_management.h`
  - `citus-src/src/backend/distributed/connection/connection_management.c`
  - `citus-src/src/backend/distributed/transaction/transaction_management.c`
  - `citus-src/src/backend/distributed/transaction/transaction_recovery.c`
  - `citus-src/src/backend/distributed/executor/adaptive_executor.c`
  - `citus-src/src/backend/distributed/utils/reference_table_utils.c`
  - `citus-src/src/backend/distributed/shared_library_init.c`
