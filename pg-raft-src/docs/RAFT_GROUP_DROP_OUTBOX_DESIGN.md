# 单组删除与事务恢复：待实现方案

本文是独立设计，不代表现有 `pg_raft_group_drop` 已安全，也不开放成员变更或恢复门禁。现有 SQL 包装器先删除 `partdist.raft_group` 和 `partdist.raft_log`，再调用 C 函数同步移除共享内存组并 unlink hardstate。SQL 事务随后 abort、PREPARE、进程死亡或机器崩溃时，这些事务内和事务外动作不具有原子性；seen marker 保留后，相同 gid 在 hardstate 缺失时也不能直接重建。批量 reset 已另行拒绝，但单组 drop/purge 仍不安全，当前代码不可据此部署。

## 数据库范围是前提

`pg_raft_topology_monitor_main` 和 `pg_raft_maintenance_main` 当前都固定连接 `postgres` 数据库，自连接字符串也固定 `dbname=postgres`。`raft_group`、`raft_log`、将来的 outbox 和调用者事务却是 PostgreSQL **数据库内**对象。若用户在其他数据库执行事务，额外连接到 `postgres` 写 outbox 不会与该事务原子提交，不能作为替代。

最小可验证阶段必须显式限制为**同一个已配置管理数据库**，在进入任何副作用前拒绝其他数据库；启动屏障、worker 与 SQL 路径均连接同一数据库，确认扩展和表存在。通用多数据库支持需要数据库身份及 incarnation 参与 group key、硬状态路径和所有 RPC，并为每个使用的数据库提供有界、可恢复的处理器；还要处理数据库删除/重建、OID 复用及 catalog 状态。现有只按 gid 定位共享内存和文件的设计尚不能证明多库隔离。

## 删除请求的先决条件

删除不是单纯移除本地文件。请求必须携带与节点 incarnation、group ID、group generation、目标节点身份、已提交配置的索引/任期及后续处理相绑定的授权证据；验证本节点已安全移出相应组、旧节点无法继续投票/写入，并且副本和事务满足上层策略。当前成员变更、世代、授权证书与 fencing 均未实现，不能仅凭调用者提供的布尔值或当前 `partition_map` 宣称这些条件成立。

在允许任何删除之前，还必须具备全程 ctx pin/slot-generation：令目标组进入 closing，禁止新操作，等待已有 pin 排空后复查组身份。删除等待 pin 时不得持有 group-ID hardstate 锁，以免在途操作需要该锁收尾时死锁。失败组 `hardstate_error` 不能被当作可以直接删掉的垃圾。具体生命周期建议见 [槽位生命周期设计](RAFT_SLOT_LIFECYCLE_DESIGN.md)。

## 可恢复状态机

可以在目标数据库中增加受权限保护的本地 outbox，以 `(node_incarnation, database_incarnation, gid, group_generation)` 为永久身份，以唯一 request ID 防止重复请求；禁止将可回收 gid 单独作为身份。以下是建议的动作顺序，具体表结构和锁必须经过实现审核：

1. **请求事务**：校验已提交的成员移除证据和实例身份；在无新请求窗口内登记 closing 并等待 pin 排空；事务内插入唯一请求及关联证据。此时不 unlink hardstate、不删除 seen marker、不把组槽复用给别的组。
2. **事务结局**：只有原事务真正 COMMIT 后，outbox 记录才是可执行任务。若事务 ABORT，应按相同 generation 安全撤销尚未提交的 closing，并保持原注册表、日志及硬状态；若后端或节点在结局前崩溃，恢复须以 PostgreSQL 事务持久结果为准。不能把 `XACT_EVENT_PREPARE` 视为提交。
3. **启动屏障**：重启后，必须先恢复目标数据库中已提交、未完成的删除任务和持久 tombstone，再允许相应组的 RPC、投票、重建和业务操作。单靠后台 worker 稍后扫描存在启动窗口：共识 tick 可能先创建旧组并参与投票。
4. **本地持久隔离**：worker 在确认请求仍属于相同 incarnation/generation 且成员移除证据仍有效后，先建立并同步无法被旧版本忽略的 tombstone，保留组世代；它不能通过删除 seen marker 或清零 term 来绕开历史。完成写入、文件 fsync 和父目录 fsync 后才能执行后续破坏性动作。
5. **清理与完成**：依赖幂等步骤删除或迁移本地注册表、日志和硬状态，并在每个文件系统变更后处理目录同步；删除后再次核对目标组、相关文件和事务状态。最后以同一请求 ID 在本地数据库记录 `done`。若任何一步失败，保留足够的证据并停在可诊断状态，重试必须检查身份及幂等条件。

SQL 请求函数只能表示“请求已登记”；若保留旧接口，应新增显式 `pending` / `done` 状态及查询或等待接口，不能在原事务尚未提交时返回“物理删除已完成”。现有 `raft_replicate_table_shards` 的建组重试、批量建组、删表清理以及 `drop_local_replicas` 都假设调用 drop 后立即拆组，需要逐一调整和验证，不能悄悄改变返回值语义。

## 事务回调和 PREPARE

`ctrl_apply_xact_cb` 当前同时处理 `XACT_EVENT_COMMIT` 与 `XACT_EVENT_PREPARE`，这个行为不能复制到删除流程：PREPARE 后事务仍可能被 `ROLLBACK PREPARED`。且 PREPARED 事务的 outbox 行对普通工作事务不可见，节点重启会丢失纯内存 closing 状态。初始实现应在 `XACT_EVENT_PRE_PREPARE` 明确拒绝携带删除请求的事务，并验证失败会回滚全部事务内变更；除非之后专门设计并验证持久 PREPARE 意图、`COMMIT PREPARED`/`ROLLBACK PREPARED` 及重启屏障。

COMMIT / ABORT 回调不应执行可能抛普通 ERROR 的复杂 I/O，也不能用回调中的文件删除来声称 SQL 事务与文件系统原子提交。可在回调中发送尽力而为的唤醒信号；即便唤醒丢失，worker 必须能够从已提交的数据库状态重新发现任务。初始化目录中额外标记、文件 fsync 失败及 SQL 失败均需故障注入和恢复路径，不可自动删证据重试。

## 最小实施顺序与验证

1. 先实现并独立验证 slot pin、generation 和已提交成员移除证据；明确仅管理数据库可用和 worker 的数据库选择、权限、启动屏障。
2. 先实现**不接现有 drop 路径、不删除真实组**的本地 outbox 状态机；证明 request/abort/commit、PREPARE 拒绝、重复 request 及重启发现。新增迁移必须对每个涉及数据库显式部署，不能只依赖现有硬编码的 `postgres` worker。
3. 在可丢弃目录中模拟 durable tombstone、逐步清理与恢复，随后才在完整临时 Raft 集群中集成。逐点注入失败：closing 之前/之后、outbox 插入前/后、提交记录前/后、marker 写/文件 fsync/rename/目录 fsync、删除文件和日志、标 done 之前/之后。对进程崩溃、整机掉电、SQL abort、PREPARE、重复请求及 stale generation 分别记录证据。
4. 重构上述所有假设同步完成的调用方，验证完成状态、超时后结果未知、失败可续做，以及目标仍有分片或未决事务时拒绝。最后再联合成员切换、旧节点重返和跨节点一致性测试。仅有单节点模拟或 SQL 回滚测试不足以开放线上删除。
