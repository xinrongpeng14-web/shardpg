# 2026-11-02 续修：实际实现、验证和交付边界

> 2026-11-03 的继续实现、失败证据及当前边界见 [后续修复记录](VACU_REPAIR_20261103.md)。完整扩缩容和故障安全仍未验收。


本次在 `/home/zhanhao/shardpg-vacu-work` 的 `shardpg-vacu` 工作区继续修改，保留原有未提交文件；没有重置、提交或部署。没有修改事务的 VACU 首分片协调流程，也没有扩大纯元数据 Citus 登记的独立连接例外。

**结论：只完成部分修复，成员切换、迁移清理和扩缩容重试尚未完成，不满足部署条件。** 当前能力门禁保持关闭。此前复现的 leader 本地描述符随 PREPARE 回滚消失问题，已在控制组 OP_NOOP 路径用独立持久 Raft 日志修复并通过对应隔离故障复测；业务分片的 ParWAL/Raft 对应关系尚未完成同等级验证，不能据此推断业务事务故障安全。

## 1. 五类持久状态的实际关系

| 状态 | 内容及当前来源 | 不能据此推断的事情 |
| --- | --- | --- |
| PG WAL | PostgreSQL 自身的物理恢复日志；`raft_log`、节点/路由表等 SQL 表修改也产生 PG WAL，受原 SQL 事务的提交、回滚和 PREPARE 语义约束。 | 刷过 PG WAL 不会把未提交的 `raft_log` 行变成独立提交的 Raft 条目；PG 恢复也不会自动 COMMIT PREPARED。 |
| ParWAL | 按分片记录的数据记录、事务状态标记以及 DTX 决议/收尾记录；描述符用 `partition_lsn` 关联，节点通过本地分片映射查找具体字节。 | 不是整套 PG WAL 的完整副本，也不是所有 PG 本地事务的提交证明；同一分片在不同节点的本地 OID/文件标识可能不同。 |
| 独立 Raft durable log（RDL）与 `partdist.raft_log` | RDL 已接入 Raft 描述符追加、本地确认和提交位置，是控制组已测路径的权威恢复源；SQL `raft_log` 仍是查询/投影，可能随调用者事务回滚而消失。描述符中的分片位点引用 ParWAL，不等于保存全部业务 WAL 字节。 | SQL 行消失不等于 RDL 条目消失；RDL 条目存在也不自动证明业务 ParWAL、PG 物理基线和快照一致。 |
| `pg_raft_hardstate[.gid]` | 任期、投票、commit、applied、base index/term；独立文件采用文件 fsync、rename 和目录 fsync。 | 不保存完整 Raft 日志、ParWAL 字节或成员配置。当前 v3 没有完整身份字段和独立 checksum。硬状态水位存在，不代表引用的日志仍存在。 |
| 快照、配置和身份 | 控制组快照与分区投影仍存在；新实例的不可变身份文件绑定集群 UUID、node ID 和 genesis voter 清单，控制组分配记录可从已提交日志重建 SQL 投影。 | 尚无完整 learner/联合配置及数据组本地 incarnation 的恢复协议；不能把地址簿或 genesis voter 清单当作当前成员集。 |

此前失败路径为：共享环和调用者 SQL 事务里的描述符被用于本地计票，而事务随后 PREPARE、回滚或进程退出，恢复时日志不可用。当前控制组提案已先写独立 RDL、再允许本地确认与提交；隔离测试表明 OP_NOOP 在一个 follower 不可用、leader PREPARE 后进程退出并 ROLLBACK PREPARED 时，RDL 哈希及提交位置仍保留，SQL 投影行可消失。该结果不涵盖业务数据组 ParWAL 字节、PG WAL 与 RDL 的全部恢复交叉情况。

独立文件日志现已接入实际控制组共识路径，并支持保留 live 后缀的 checkpoint 轮换；不能把这一步写成完整业务持久化闭环。数据组描述符与 ParWAL、快照切换、物理副本进度仍需交叉故障验收，旧 PGDATA 也没有可安全原地导入 RDL 的工具。

## 2. 本次实际改动

- `raft_consensus.c`：提案多数派不足或回包不确定时保留已经追加的尾条，删除原先自动丢尾/复用 index 的逻辑；这只修复运行时的 Leader Append-Only 行为，SQL 描述符仍可能随事务回滚，尚无完整请求 ID 重试协议。
- 冲突截断不能越过 commit、applied 或快照基点；同一 term/index 的不同操作或不同 JSON 内容被拒绝。JSON 比较采用 JSONB 语义，不再把字符串内部空格忽略成相同内容。非法前驱/索引、残缺或超过缓冲区长度的命令在相应修改前被拒绝。锁外查询后复核日志内容变更序号；这不是组槽位世代机制。
- 过期控制快照不再覆盖已经提交的状态或倒退应用位置；基点相等但 term 矛盾时拒绝。新的快照安装事务原子性仍未修复。
- 控制日志应用失败不再在 60 秒后跳过；返回 false 也会使本次应用子事务回滚并保留位置。日志滑出共享环时回读真实 SQL 条目按序应用，不再快进略过。永久状态机错误会阻塞后续应用，需修复原因；不能手改游标跳过。
- 新 `raft_history.c` 与 `raft_seen_index.c` 已链接到真实 `pg_raft.so`。以节点全局 LWLock 串行读写历史；历史绑定 system identifier 和本地 node ID。首次新组先同步登记历史，再创建组见证和硬状态。已知组缺 hardstate、节点历史缺失/损坏、身份不匹配、关闭 fsync，均拒绝参与。未知网络组不能分配新槽位或补造历史。
- `pg_raft_initdb` / 私有伴随程序 `pg_raft_init_history` 随扩展安装。前者排他占有原先不存在的数据目录，同步父目录，运行 initdb，复核目录身份，再创建历史。拒绝已有目录、符号链接、覆盖 PGDATA 或关闭同步的参数及其长选项缩写。部分失败保留现场。它不授予成员资格。
- `shardpgctl prepare-node` 接入同一历史创建步骤，预检所需程序，同步新目录和配置文件，区分“尚未发起启动”“启动结果需核对”“实例已启动但后续未完成”，输出具体失败阶段与原因。历史初始化失败不会发起启动。新节点准备只建立本地非投票实例，已与控制组成员变更门禁分离：v8 的 node49 用非 `worker4` 名称完成首次准备，同参数重试返回 `already_prepared`，参数不符安全拒绝；node47/49 在未被控制组接纳时不能授票。
- `pg_raft_initdb` 现在要求显式 `--cluster-uuid` 和 `--bootstrap-voters`，新节点不能凭相同 peers 字符串冒充旧集群；`shardpgctl` 会从协调者读取并核对这两项。直接调用 `shardpg.add_node` 也在变更前校验目标的不可变集群及初始投票身份。
- 物理基线回放修正了起始游标 off-by-one，并修复了 END 越过 FPI 的实际错误：FULL 位点作为第一条待应用记录，按源 ParWAL 次序先 FULL、再 FPI、最后 END。目标的 OPEN/END_SEEN/COMPLETE 标记与 apply checkpoint 对应；`replay_enable`/`replay_disable` 的 armed 标记改为持久写入/删除后才返回成功。捕获环覆盖或 peer WAL 回读丢失在本次基线期间会阻止追加 END。严格基线入口要求独立无先前写入的语句，在源表持 `AccessExclusiveLock`，先排空旧 ParWAL 槽位，再发 FULL，并保留分叉标记直到每个目标得到证明。v7 已用仅存在于临时故障构建的钩子注入捕获丢失，验证不追加 END、保留分叉并允许随后重试；普通构建的 FULL/FPI/END 和重启回放也通过。默认独占扫描上限为 131072 个 8 KiB 块，等锁上限 30 秒，实际持锁时长未限定。
- ParWAL checkpoint 写入改为写满、文件 fsync、原子 rename、目录 fsync 全部成功后才返回；`PartWALDeferSyncEnd` 的成功结果因此要求 checkpoint 持久化。新增 `partwal_verify_and_sync_record` 按 RDL 传来的字段、gxid 和载荷验证物理记录，重传时同步原有段；仅在 checkpoint 和物理尾部恰好落在前一位点时修复缺失或残缺尾记录，冲突及缺口拒绝。该接口逐条全扫描，恢复长后缀当前为 O(N²)，必须逐条调用才能形成该后缀的证据。普通写入切换 ParWAL 段时先同步旧段，v8 故障构建注入旧段 fsync 失败后未推进 checkpoint，随后普通构建跨段写入、重启与逐条核对通过。
- 冲突截断新增分片独立的持久 intent：先同步保留的 ParWAL 前缀、降低持久 checkpoint，再逐段原子修剪旧后缀；pending 时普通追加和清理被挡住，由 RDL 分类后的精确物理修补与 `restore_old`/`commit_new` 解决。`partwal_verify_prefix_inventory` 对未压缩的 PLSN 1..keep 物理前缀外排查重、空洞和孤儿条目，Raft 仍须逐条校对 RDL 字节。回放与截断共用分片级进程间锁；回放任何 redo 前写持久 `replay_inflight`，完整应用 checkpoint 后才清除。标记存在而 checkpoint 未覆盖原请求上界时，截断安全暂停；若旧请求上界 100、后来只追到 30，不能把标记自动降到 30 清除，需补齐原上界或受控重建本地副本。v8 已测物理子协议和本地表回放故障窗口，尚未验收真实数据组冲突、迁移或断电。

## 3. 身份、升级和恢复的确切限制

运行时历史文件与不可变节点身份相互校验。身份文件绑定集群 UUID、初始投票成员和本地 node ID；历史/身份的单独丢失会拒绝继续选举，v6 隔离测试在修复精确原文件后恢复为 follower。该机制仍不防护整份 PGDATA 的自洽旧目录快照回滚，或完整克隆 PGDATA 冒充原节点；这两类场景本轮明确暂缓。它也不等于旧成员受控重新加入、数据组世代和本地 incarnation 协议。

历史暂限 65,536 个不同组，恢复时通过内存排序和二分查重，为 O(N log N)；当前每次硬状态持久化仍会完整扫描并同步历史文件。未做长期、大组数、慢存储和高并发性能验收。组槽位复用、在途请求、单组删除与 SQL 回滚的完整生命周期仍未解决，drop 后不能靠删除历史重新创建同 gid。

**已有数据的安全升级工具尚未实现。** 当前新库遇到没有节点历史的旧 PGDATA 会拒绝采用。不能在旧目录直接运行私有 helper、删除 marker、复制别的节点历史或改 node ID 解锁。后续离线升级需要在维护窗口固定来源，逐组核对节点身份、任期/投票、日志连续性、快照、成员及 ParWAL 基线，并生成经过验证的导入记录；不能把“读取到旧文件”当成未回滚证明。证据缺失、历史不一致、整目录回滚来源不明时必须拒绝自动恢复。本次未提供可安全重新加入旧节点的命令。

## 4. 隔离测试与失败证据

仅新建一个容器 `shardpg-complete-repair-20261102`，使用 `--network none`，源码只读挂载；多节点均在容器回环地址运行。早期夹具使用 18532～18534，当前 v8 使用 18732～18734 及独立的非投票 node47/49。镜像内旧环境未启动。各阶段 PGDATA 和首次失败证据保留，不修改用户的其他容器、数据目录或宿主网络。

主日志归档：`/tmp/shardpg-vacu-repair-20261102.tMKOoK/`。其中 `logs/` 保存运行和构建输出，`evidence.tar.gz` 保存夹具服务日志、故障命中及状态证据；`source.sha256` 记录所测源码摘要。详细状态以 `RESULTS.txt` 为准。

| 测试 | 结果与范围 | 日志 |
| --- | --- | --- |
| 新节点 initdb + 历史创建 | 实际 node ID 47 初始化成功，不授予成员资格；没有固定 worker4 依赖。 | `new-initdb-47.log` |
| 组 hardstate 和 seen 同时丢失 | 原有同任期二次投票用例现在拒绝重建/投票。 | `new-missing-both.log` |
| 节点历史缺失、改 node ID、fsync=off、正常重启 | 拒绝错误身份/缺失状态；恢复原文件及身份后可重启；未知网络组不创建历史。 | `final-node-history.log` |
| 已提交冲突、同 term 不同内容、合法未提交尾替换、非法消息、过期快照 | 通过；检查状态、描述符和控制元数据。 | `final-conflict-invariants.log` |
| 应用失败超过原 60 秒期限 | 不跳过；撤掉故障后成功重放同一条。 | `apply-retry.log` |
| 超过 128 条环容量的应用恢复 | 160 条实际命令按序重放；测试人为离线回退应用游标，是合成恢复输入，不是真实崩溃证明。 | `final-ring-recovery.log` |
| write、文件 fsync、目录 fsync 错误及短写 | 对命中的硬状态错误不授票、后续请求被拒；独立组仍可投票；短写补全后才授票。不是日志/ParWAL 全路径错误矩阵。 | `final-fault-*.log` |
| MVCC 前缀、ROLLBACK、PREPARE、COMMIT PREPARED、异步提交及零行写入 | 所测接收前缀检查通过；不能据此证明 leader 自票安全。 | `final-uncommitted-ack.log`、`final-ack-visibility.log` |
| 正常三节点控制提案 | 三节点提交并应用成功；不是扩缩容。 | `final-control-smoke.log` |
| 全集群重启、真实压缩快照、已提交尾部/中间缺口 | 最终代码复测通过；缺口暂停、原记录补回后可重新恢复，不降低持久提交位置。 | `final-committed-gap.log` |
| leader 本地 PREPARE + 进程崩溃 + ROLLBACK PREPARED，首次失败 | **首次测试未通过。** 停掉第三节点后，leader 报告 index=2 已提交；仅一个 follower 有事务外可见描述符。leader 重启为 `log_unavailable`，commit=2/applied=2，本地 SQL 描述符缺失。保留作修复前证据。 | `final-leader-prepare-gap.log` |
| 控制组 OP_NOOP 的同一故障窗口复测 | v6 中一个 follower 不可用，leader PREPARE 后进程退出、重启并 ROLLBACK PREPARED；RDL 哈希和 commit=3 保留，SQL `raft_log` 行可消失。只证明这条控制组路径，尚未证明业务分片 ParWAL。 | `/work/scale-e2e-v6/journal-prepare-recovery-r4/result.json`、`/work/scale-e2e-v6-prepare-recovery-r4.log` |
| 控制组 allocation 恢复 | 三个初始投票成员的 OP_GROUP_ALLOCATE 提交、重启、PREPARE 回滚后自动恢复 SQL 投影通过；不是数据组可信 genesis 或成员切换。 | `/work/scale-e2e-v6/evidence/control-allocation-v6.json` |
| 节点身份文件单独丢失/修复 | v6 node3 拒绝身份查询和投票，修复精确原文件并重启后恢复 follower；不是整目录回滚或克隆防护。 | `/work/scale-e2e-v6/evidence/identity-partial/` |
| 数据组 onboarding 前置门禁 | v5 真实三节点 `CREATE TABLE ... SHARD KEY` 在 Citus 分片元数据提交前以 0A000 拒绝；表与 `pg_dist_shard` 均未残留。仅证明安全早拒绝。 | `/work/scale-e2e-v5/evidence/onboarding_gate.json` |
| 物理基线与回放，首次失败和修复 | 首次真实夹具发现 `base=1` 被当已应用，FULL 未处理；第二轮发现 END 在 FPI 前。v6 修复后源流 FULL1、FPI2–5、END6；v7 故障构建注入捕获丢失后无 END，源分叉未清除，重试完成；普通构建的目标 OPEN/COMPLETE、armed 及四个文件集成员哈希跨正常重启一致，目标其他表数据保留。v6 第三轮 FPI flags 误判属于夹具错误，原证据保留。不含真实迁移、成员切换或断电。 | `/work/scale-e2e-v6/evidence/baseline-replay-fault.json`、`baseline-replay-fault-r2.json`～`r5.json`；`/work/scale-e2e-v7/evidence/baseline-fault-r1.json`、`baseline-normal-r1.json` |
| ParWAL checkpoint/逐条 RDL 恢复 | v8 故障构建中的延迟批量写入分别注入 checkpoint 写入、文件同步和目录同步错误，三个调用均在确认前返回 ERROR；RDL 字段及 gxid 不匹配拒绝，准确重传、缺失尾条和残缺尾条按原字节同步或修复。随后普通构建复测，节点正常停启后六条记录和 checkpoint 位点均可核对。这是合成分区的实际 ParWAL 文件故障测试，不是数据组多数派、真实分片迁移或断电验证。 | `/work/scale-e2e-v8/evidence/partwal-durable-fault-r1.json`、`partwal-durable-normal-r1.json`；构建 `/work/scale-e2e-v8-build-partdist-checkpoint-{fault,normal}.log` |
| ParWAL 跨段旧段同步 | v8 故障构建在旧段 fsync 处注入错误时不推进 checkpoint；普通构建跨段写入、正常重启及两条记录精确核对通过。属于合成分区，不证明数据组确认。 | `/work/scale-e2e-v8/evidence/partwal-segment-switch-fault-r4.json`、`partwal-segment-switch-normal-r4.json` |
| 冲突截断与精确物理前缀 | v8 合成分区测试覆盖 intent、checkpoint cutoff、首段变更、完成修剪处的模拟故障及重启续做；resolve 写入权限故障保持 pending。正常构建核对 relfilenode 保留、同请求幂等、`restore_old` 后可再次 stage。新物理库存对健康 1..keep 通过，对重复和缺失 PLSN 在写 intent 前拒绝；完整 stage→trim→resolve 正向测试通过。首次库存 r1/r2 是夹具假设/断言错误，保留。 | `/work/scale-e2e-v8/evidence/partwal-conflict-stage-fault-r1.json`、`partwal-conflict-stage-normal-r1.json`、`partwal-conflict-resolve-io-r1.json`、`partwal-conflict-checkpoint-identity-r1.json`、`partwal-prefix-inventory-r1.json`～`r3.json`、`partwal-prefix-stage-positive-r1.json` |
| 回放与截断竞态 | v8 真实本地表 FULL/FPI/END 物理回放中，请求未来上界导致 worker 持久写入 `replay_inflight`；stage 在运行中和 `pg_ctl -m immediate` 后均拒绝且未写 intent。补齐流、重放至 END6 后标记清除、checkpoint6 持久，目标表及无关表经重启保持。只测本地物理子协议，进程退出不是断电。 | `/work/scale-e2e-v8/evidence/baseline-replay-replayfence-r2.json`；普通回放对照 `baseline-replay-replayfence-r1.json` |
| 非固定名称节点准备与扩缩容门禁 | node47/49 保持非投票；node49 首次准备、精确重试、参数不符拒绝均通过。`add-node --check` 对未接纳节点报成员能力不支持；`remove-node --check` 对未登记节点报未找到，协调者 node_map/Citus 登记仍为零。node48 首次准备因安装 SQL 语法错误失败并保留现场，修复后在新 node49 验证。不是成员切换。 | `/work/scale-e2e-v8/evidence/prepare-node49-*`、`node49-nonvoter-r1.json`、`add-node49-check-gate-r3.log`、`remove-node49-check-gate-r1.log`、`node49-registrations-after-gate-r2.log`、`prepare-node48-first-r1.log` |
| CLI 和初始化程序单测 | CLI、新初始化包装器及历史索引的既有单测通过；不能替代真实扩容。 | `final-shardpgctl-tests.log`、`final-initdb-tests.log`、`seen-index-tests.log` |

第一次环外回放测试因夹具压缩阈值预检写得过严而中止，调整测试前提后通过；原失败日志 `ring-recovery-fixture-precheck-failed.log` 保留。最终缺口测试也曾因夹具节点尚未停止被防护检查拒绝；按要求停止后重跑通过，原日志 `gap-fixture-precheck-failed.log` 保留。没有将进程 immediate shutdown、普通重启或 I/O 模拟描述成真实断电测试。

## 5. 命令教程与当前可执行边界

扩缩容各命令的参数及协调节点连接要求见 [操作指南](SHARDPGCTL_SCALE_GUIDE.md)。管理命令可从能访问各节点的管理机运行，数据库入口必须指向协调节点；初始化必须在目标机器上以运行 PostgreSQL 的 OS 用户执行。节点号可为任意未占用的 1～65534；当前 peers 只支持 IPv4/主机名、最多 32 项。加节点按节点号与主机端口组合识别；旧的仅传端口的副本迁移接口在端口复用时会拒绝。这些限制未全部改造成通用 pg_ctl 级别能力。

在**本次隔离容器内**可复现新 PGDATA 初始化，目录必须不存在：

```sh
/work/pg-install/bin/pg_raft_initdb --pg-bin /work/pg-install/bin \
  --cluster-uuid 00000000-0000-4000-8000-000000000001 \
  --bootstrap-voters 1,2,3 --node-id 47 \
  -D /work/another-disposable-node47 -- \
  -U postgres --no-locale --encoding=UTF8 --auth=trust
```

这里的 UUID 仅是占位示例，实际必须使用所属协调者的 UUID；`trust` 只适用于无网络临时测试环境。命令只初始化本地文件，不配置业务集群、不加入成员、不自动启动；不能对用户现有 PGDATA 执行。

新节点的 `prepare-node` 已可在目标机器的全新数据目录运行；它只建立非投票实例。后续 `add-node`、迁移和 `remove-node` 仍由成员能力门禁拒绝，以下命令形式不能当作已验收可完成的扩缩容流程：

```sh
shardpgctl --coordinator-host master.example --coordinator-port 5432 \
  --user postgres prepare-node --host db47.example --port 5467 --node-id 47 --node-name edge47 \
  --data-dir /srv/shardpg/node47 --pg-bin /opt/shardpg/bin \
  --password-file /secure/new-node-password --allow-cidr 10.0.0.0/24 \
  --tso-host master.example --tso-port 5432

shardpgctl --coordinator-host master.example --coordinator-port 5432 \
  --user postgres add-node --host db47.example --port 5467 --node-name edge47 --check
shardpgctl --coordinator-host master.example --coordinator-port 5432 \
  --user postgres add-node --host db47.example --port 5467 --node-name edge47

shardpgctl --coordinator-host master.example --coordinator-port 5432 \
  --user postgres remove-node --host db47.example --port 5467 --check
shardpgctl --coordinator-host master.example --coordinator-port 5432 \
  --user postgres remove-node --host db47.example --port 5467
```

迁移入口在协调者连接，明确源和目标的主机与端口，例如 `SELECT * FROM shardpg.move_replica('customer_111208', 'db2.example', 5434, 'db47.example', 5467);`。旧三参数端口接口在端口复用时拒绝歧义。当前迁移仍会被成员能力门禁拒绝，源清理也不会放开。目标已承载其他分片时不得清空 PGDATA；目标基线、ParWAL、描述符、应用进度、成员与路由确认的完整闭环仍未实现。

故障重试先保留原参数、输出和日志；`prepare-node` 的精确重复可返回 `already_prepared`，身份、配置或端口不符时拒绝复用，不对已有目录再次 initdb。管理断线后检查 Citus 登记、node_map、各节点 peers/组状态及未决事务；这些检查可能触发本地恢复。当前协调者本地 `scale_operation` 已记录部分控制组提案的阶段/请求 ID，并等待日志应用与元数据投影后才报告完成；迁移和成员切换仍未接通完整续做状态机，记录本身不证明目标可恢复或源可删除。未知结果不能当失败后自动重复迁移或清理，也不能承诺一条重试命令完成恢复。

**交付未完成项：**业务分片 RDL/ParWAL/PG WAL/快照的一致恢复和故障矩阵、旧 PGDATA 可验证升级、数据组 incarnation/槽位复用及本地副本退役、learner 与联合成员切换、真实分片迁移和源清理、扩缩容结果未知续做。整目录自洽回滚和完整 PGDATA 克隆冒充原节点本轮明确暂缓且不支持。其余上述缺口未补齐前，能力门禁保持关闭，不能提供可直接成功的全流程教程或部署结论。
