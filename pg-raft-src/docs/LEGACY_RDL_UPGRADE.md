# 旧 Raft 组的离线证据审计与升级边界

`raft_legacy_evidence.py` 是只读审计工具，**不是导入器**。当前不支持把缺少独立日志的旧 PGDATA 原地升级为 RDL v3。它不会创建、删除或修改 `pg_raft_durable_log.*`、hardstate、节点身份或 SQL 表，也没有 `--force` 选项。即使所有可见行一致，审计结果仍为 `refused`。

原因是旧的 `partdist.raft_log` 行写在 PostgreSQL 业务事务中。旧 leader 可能在行尚未提交时将本地日志计入多数派；之后 `ROLLBACK PREPARED` 会移除这行。hardstate 只有任期、投票和进度，不保存这些日志条目。SQL 中看到连续的索引，不能排除历史上已确认但被回滚的条目，也不能证明某次 `OP_CONFIG` 已由对应旧、新多数派提交。按 SQL 行补造 RDL 会制造无法验证的共识历史。

## 只读审计步骤

以下命令只用于**一个专用临时容器里的隔离副本**；不在现有运行节点上执行。先在容器中新建测试目录，复制待分析的 PGDATA 并保持原数据不变。隔离副本必须处于已干净关闭状态，不能留有 `postmaster.pid`。SQL 导出需要单独启动该隔离副本，明确设置 `pg_raft.raft_enabled=off`，只通过容器内 Unix socket 连接，不接入旧集群网络；导出后再次干净关闭。请为每个节点、每个组分别导出。`pg_controldata` 和 `psql` 使用与副本匹配的 PostgreSQL 版本，SQL 用户需能查询 `pg_control_system()`、`pg_prepared_xacts`、`partdist.raft_log`、ParWAL 函数及 Citus 本地组信息。

在隔离副本运行且 Raft 已关闭时：

```sh
python3 /source/pg-raft-src/tools/raft_legacy_evidence.py capture-sql \
  --group-id 123456 --psql /usr/local/pgsql/bin/psql \
  --conninfo 'host=/work/legacy-socket dbname=postgres user=postgres' \
  --output /work/legacy-evidence/node1-g123456.json
```

在**所有**隔离副本再次干净关闭后：

```sh
python3 /source/pg-raft-src/tools/raft_legacy_evidence.py audit \
  --group-id 123456 --pg-controldata /usr/local/pgsql/bin/pg_controldata \
  --node 1 /work/legacy-node1 /work/legacy-evidence/node1-g123456.json \
  --node 2 /work/legacy-node2 /work/legacy-evidence/node2-g123456.json \
  --node 3 /work/legacy-node3 /work/legacy-evidence/node3-g123456.json \
  --report /work/legacy-evidence/group-123456-audit.json
```

`capture-sql` 成功返回 `0`，写入一个新证据文件并打印其 SHA-256；若证据文件已存在，拒绝覆盖。`audit` 返回 `1` 表示完成检查且**拒绝导入**，包括所有可见检查均通过的情形；返回 `2` 表示命令或报告写入失败。输出 `errors` 逐项指出身份缺失、硬状态缺失/不一致、ParWAL 缺字节、索引空洞、未决事务、节点间不一致等首个节点级阻断点。报告只能写在 PGDATA 外。SQL 证据是事务可见投影；其哈希用于保留和比较证据，不能替代原始共识日志的可信来源。

审计检查：干净关闭与无 `postmaster.pid`；`pg_controldata` 系统标识；节点身份文件的 UUID、节点号、引导投票成员及校验和；节点历史索引链、组见证文件及 hardstate 的格式/游标；SQL 日志从 base 后连续，term 单调，已提交标记与 hardstate 一致；每条 `OP_PARWAL` 的原始数据字节、长度、LSN、资源管理器、标记、gxid 与描述符一致且不超过报告的刷盘位置；无 prepared 事务或未决 DTX；提供的节点可见前缀一致。控制组压缩基点还须有相同 index/term 的 SQL 快照。以上是必要条件，**均不构成原始多数派确认或快照状态机的完整证明**。

## 受控导入仍缺少的证明和接口

真正导入前，必须离线取得与全部旧组成员共同身份相符、来源可验证的原始持久日志或等价共识证据，能覆盖已确认的尾部和每次合法截断；取得初始配置、历次**已提交**的配置切换及各次旧/新多数派依据；证实快照和数据组物理基线对应已提交位置、ParWAL 字节与应用进度。单纯的 `partdist.raft_group.members`、SQL `OP_CONFIG` 行、SQL 快照或操作员自报证书都不够。

还需要独立的旧集群身份登记流程：从多个节点和原始引导记录核对共同 cluster UUID、gid 的全局世代及旧节点围栏。现有 `pg_raft_initdb` 只服务全新目录，不能用它补建旧 PGDATA 身份。已有身份文件若缺失/损坏也不能用新初始化代替单组件备份修复。节点克隆和整目录回滚仍是当前未支持边界。

待上述证据和登记接口成立时，导入器应从**已提交**快照配置导出 `RaftMembershipConfig`，用 `raft_membership_encode_snapshot`/`raft_control_snapshot_encode` 编码。控制组日志继续使用 RDL v3，数据组必须使用 RDL v4，并额外绑定经核验的本地节点号及副本世代；旧数据组 v3 文件不能直接按 v4 打开或覆盖。对每一条保留日志，必须从独立原始记录还原准确的 `RLE1` 命令与 ParWAL 原始字节，再按顺序 `rdl_append`、`rdl_commit`；hardstate 的 term/vote/commit/applied/base 必须逐项交叉校验，导入后的 journal 需要关闭重开校验后才能使旧组参与选举。若任何来源或多数派证据不足，保持旧目录封存，另行建立**新集群/新组**并从经过验证的业务数据重新供给副本；旧节点必须被围栏，不能以原身份回归。

独立编解码的 CRC 仅校验格式和传输损坏，不证明配置曾获多数派提交。现阶段没有可从旧版本自动取得上述原始证明的接口，因此没有可安全执行的原地导入命令，也不能把本审计工具称为升级成功。

## 未提交分叉的条目任期与版本兼容性

接收端可能在同一未提交索引上看到两条不同任期的记录。新 leader 可以携带自己早先保留的条目，例如第 10 任期的 leader 在共同的第 6 任期前缀之后，用第 7 任期的条目替换旧少数派的第 9 任期尾部。日志沿保留前缀的任期仍必须单调。接收端在截断前复核已持久化的选举任期，恢复未决物理截断时再次核对这项依据。已经提交或应用的位置仍受保护。

早期程序要求物理冲突意图的替换条目任期大于旧条目任期。有这类反向任期冲突意图的目录，早期程序可能报意图无效。保留原 RDL、ParWAL、硬状态及意图文件，使用支持该记录的匹配程序恢复；需要回到老版本时使用升级前的匹配离线备份。未验证混合版本滚动升级。

## 在隔离目录验证业务表备份

对仍可经原协调节点正常读取的旧库，可以单独验证某张业务表的逻辑备份。以下步骤已在包含四个分片的 `public.customer` 上执行。原库在整个核对窗口内没有业务写入、DDL 或迁移，所有节点的 `pg_prepared_xacts` 均为空。原库每个分片通过当前任期读屏障后，从实际提供服务的主节点读取完整主键和全部列，形成独立参考。多表业务一致性和非空未决事务需要另行验证。

在能访问原库协调节点的管理机上，使用配套的 PostgreSQL 客户端和已经配置的口令文件。将归档写入独立备份目录。

```sh
pg_dump --dbname="$OLD_COORDINATOR_DSN" --no-password --format=custom \
  --table=public.customer --no-owner --no-acl --file="$BACKUP/customer.pgdump"
sha256sum "$BACKUP/customer.pgdump"
pg_restore --list "$BACKUP/customer.pgdump"
pg_restore --schema-only --file="$BACKUP/customer.schema.sql" "$BACKUP/customer.pgdump"
```

在验证机上新建独立的 PostgreSQL 实例和空数据库，令 `RESTORE_CHECK_DSN` 指向该实例。恢复时遇到任何 SQL 错误都会终止并回滚本次导入。

```sh
pg_restore --dbname="$RESTORE_CHECK_DSN" --exit-on-error --single-transaction \
  --no-owner --no-acl "$BACKUP/customer.pgdump"
psql "$RESTORE_CHECK_DSN" -X -v ON_ERROR_STOP=1 \
  -c 'SELECT * FROM public.customer ORDER BY c_w_id, c_d_id, c_id'
```

验收时逐行对比独立参考，并核对列顺序、类型、非空属性和主键，再正常停启验证实例重复读取。实测归档恢复了 21 列、32 行和三列主键。`--table`、`--no-owner`、`--no-acl` 限定了以上命令的覆盖范围。该表的归档 DDL 没有记载 `SHARD KEY (c_w_id) SHARDS 4 REPLICAS 2`。还需从可信的原业务定义确认分片键、分片数、副本布局与共置关系，才能在新的分布式集群重建相应表。原集群身份、投票和未决决议不能从此逻辑归档推导。

### 在新 ShardPG 集群恢复已核对的表

四节点样本使用全新的节点身份和托管数据库绑定。在新协调节点用原始业务 DDL 创建 `public.customer`，保留 `SHARD KEY (c_w_id) SHARDS 4 REPLICAS 2`。如果返回等待副本接纳，读取同一个表的操作 UUID。以下管理语句在新协调节点的超级用户 psql 中分别自动提交。

```sql
SELECT partdist.shardpg_onboarding_status('public.customer'::regclass)->>'operation_id' AS request \gset
SELECT * FROM shardpg.resume_table_onboarding(:'request');
SELECT * FROM shardpg.activate_table('public.customer');
```

反复使用同一 UUID 续做，直到返回 `membership_ready` 再执行激活。此次四个分片各有三个投票成员。激活回执为 `table_active`，业务协议为 VACU。新集群重新选主后，如某个已在服务的组明确报告原始副本需要恢复基线，可在现任数据 leader 使用 `partdist.pg_raft_group_prepare_original_baseline(group_id, original_node_id, request_uuid)`。同一 UUID 返回 `baseline_committed` 后，在该原始节点执行 `partdist.restore_original_replica(group_id, request_uuid, 60000)`，确认回执为 `original_replica_baseline_restored`。先核实原分配节点、当前投票配置和已有恢复请求。建表续做已登记的恢复 UUID 继续沿用。

将验证实例恢复出的原始行按目标分片分组，保留每批主键和提交结果。可以在新协调节点使用 `get_shard_id_for_distribution_column('public.customer'::regclass, c_w_id)` 查询仓号所属分片，再用普通参数化 INSERT 在该协调节点提交每批。导入期间独占这张新表的业务写入，各批是独立业务事务。实测 32 行一次跨四分片提交触发了默认 PREPARE 超时。对于此类结果未知的事务，使用错误中的首分片和事务 ID，在该组投票节点查询持久决议。

```sql
SELECT verdict, commit_ts FROM partdist.dtx_peek(:coord_shard, :dtxid);
SELECT gid FROM pg_prepared_xacts;
```

实测从三个投票副本核对了该请求的持久 ABORT，并在所有节点查不到未决 GID、四个分片均确认空表后开始分批。若查到 COMMIT，核对已写入的批次。若尚无终局，保留请求与已导入的批次。再次迁入前同时核对实际数据 leader、各元数据节点的路由和 Citus placement。验收中前两批各提交 10 行，续做保留了已核对的 20 行，后三批各提交 4 行。四节点正常停启后，按分片经多数派读屏障再次核对 10、10、4、8 行的全部列，四节点的未决 GID 均为空。此结果覆盖该单表在新集群的逻辑恢复。

### 已安装基线的原始副本再次停在恢复阶段

新集群的一次停启中，参与分支按原 COMMIT 决议收尾，原始副本仍未恢复服务。这个副本已有目标为自己的已提交 FULL/END 和回放检查点，基线之后出现不带整页镜像的堆和索引插入。自动恢复日志报告 `logged-image evidence requires an intact baseline and supported outcome history`。此时可先查询本地检查点、原请求和其他投票副本，保留首次失败现场。

以下过程在停止该表业务写入的窗口内验证。先核实控制组登记的 cluster UUID、节点号、PostgreSQL system identifier 和节点 incarnation 与实际连接端点一致。比较同一稳定任期、相同已提交位置的三个投票成员。用各自 `partdist.shard_identity` 中的本地 OID 查询 `partdist.shard_physical_fingerprint(local_oid)`、`partdist.replica_schema_signature(local_oid)` 和 `partdist.shard_divergence(local_oid)`。实测三份完整指纹、表结构均相同，均无分歧告警，两个其他投票成员均通过 `partdist.pg_raft_group_local_recovery_status(group_id)`。若现场无法取得这些证明，保留原现场和请求。

在管理机设置 `DATA_LEADER_DSN` 和 `ORIGINAL_DSN`，分别连接当前数据 leader 和原始副本，令 `G`、`N` 和 `REQ` 对应该分片、原始节点及**那一次已提交的恢复 UUID**。在配套的 psql 中分别自动提交以下调用。

```sh
psql "$DATA_LEADER_DSN" -X -v ON_ERROR_STOP=1 -v g="$G" -v n="$N" -v req="$REQ" <<'SQL'
SELECT partdist.pg_raft_group_prepare_original_baseline(:g, :n, :'req'::uuid);
SQL
psql "$ORIGINAL_DSN" -X -v ON_ERROR_STOP=1 -v g="$G" -v req="$REQ" <<'SQL'
SELECT partdist.pg_raft_group_original_replay_status(:g, :'req'::uuid);
SQL
```

leader 的回执应为 `baseline_committed`。向原始副本查询到同一请求后，对比两方返回的 FULL/END 索引、PLSN 和文件集合与最初回执。选举或应用尚未完成时可以收到 55000，等待同一配置稳定后再查询。在上述条件均已确认且回放仍落后时，在原始副本以同一请求续做。

```sh
psql "$ORIGINAL_DSN" -X -v ON_ERROR_STOP=1 -v g="$G" -v req="$REQ" <<'SQL'
SELECT partdist.restore_original_replica(:g, :'req'::uuid, 60000);
SELECT partdist.pg_raft_group_original_replay_status(:g, :'req'::uuid);
SQL
```

复核 `original_replica_baseline_restored`、实际回放检查点、各节点的 `node_recovery_ready()` 和 `demux_is_ready()`、各分片业务行及未决事务。实测基线保持 PLSN 38 至 108，持久检查点由 138 追至 146，四节点恢复就绪，全部 32 行核对一致，未决 GID 为零。这条恢复路径适用于已保存原始接纳和基线证据的副本。缺少原始 PG WAL 或基线前序页的损坏旧副本需要另行判断。
