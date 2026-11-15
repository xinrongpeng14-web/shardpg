# 2026-11-03 继续修复记录

这是按推进时间追加的过程记录，**完整交付尚未完成，不满足部署条件**。前部章节记录较早状态，不能作为当前能力清单。正常扩缩容各环节及49→51的两个非空分片迁移、源清理已有实际证据；最新51→47轮次的两个真实业务分片已通过原请求接纳、正常重启、源leader变更续做、JOINT/FINAL、三副本物理核验和业务行核对；目标再重启后，控制组和两个数据组的配置及业务核验也通过。本轮源清理、缩容和后续故障验收仍在进行。整体故障安全尚未验收；下文控制组测试不能替代数据组和业务事务证据。

当前还需处理完整InstallSnapshot/日志压缩、通用旧数据验证升级及受控重入，以及尚未覆盖的成员和迁移故障组合。配置恢复目前使用保留完整日志前缀的配置检查点，不能称为完整状态快照安装。`dtx_pending.jrnl` 仍使用缺少校验的原结构，文件缺失/损坏、目录同步和并发注销的生命周期尚未完整修复；特别是多分支共用gxid时，按gxid整体注销与后续登记/未结束分支之间的关系需验证和修复。分叉告警文件的可靠发布及恢复也有未解决项。这些代码审计项不能因当前正常迁移通过而视作消失。整PGDATA自洽旧快照回滚及克隆冒充按用户要求暂缓；局部历史文件损坏/丢失不在暂缓范围。

工作区为 `/home/zhanhao/shardpg-vacu-work`，分支 `shardpg-vacu`。保留原有未提交修改及文件，没有重置或切换分支。验证仅使用既有 `shardpg-complete-repair-20261102`（hostname `118ac2a4668c`、network none、源码只读挂载）。本轮没有部署到用户运行环境。业务协议继续采用 VACU 首分片协调；新增 SQL 安装和身份登记是明确的纯元数据操作。

## 本轮新增修改

1. **待上线对象删除保护**：`shardpg_ddl.c` 的 ProcessUtility 守卫原先未覆盖 DROP TABLE 的通用路径。现已覆盖表、索引、模式及级联删除；模式名兼容 PostgreSQL 的 String AST。待上线对象不能通过删除绕开写入栅栏，无关表可以正常删除。这不解决直接连接 worker 的全部 DDL 防护。
2. **节点本地 incarnation 持久化**：`pg_raft_node_identity` 和 `.guard` 保存 cluster UUID、node ID、真实 PostgreSQL system identifier、incarnation，使用完整写入、校验、文件同步、目录同步和同参数幂等安装。`pg_raft_node_genesis install` 在停止的 PGDATA 中安装共同证书及本地身份；运行时只读取、比较，不能凭控制日志重建缺失的本地身份。共同证书、节点本地身份和组副本 RLI 是不同层次的证据。
3. **节点准备命令接线**：`shardpgctl prepare-node` 在创建 PGDATA 前读取协调者的可信证书，校验初始成员、system identifier 和 incarnation 唯一性；调用 initdb 后、启动前安装证书及随机本地 incarnation。重复准备同时核对运行中的持久身份。缺少接口/证书会给出具体预检失败原因，不先创建目录。
4. **严格身份预检**：CLI 分开检测身份查询接口及其结果，检查节点号、集群 UUID、共同证书、system identifier、incarnation 和退役状态。仅有相同 UUID 与 voter ID 列表不够。它不构成对本轮暂缓的整 PGDATA 克隆/回滚场景的完整防护。
5. **控制日志 STAGING 登记接入**：新增 `partdist.pg_raft_stage_node_identity(integer,text,uuid,uuid)`。只允许独立管理语句通过既有控制多数派预留新节点身份。leader 与 follower 在独立 RDL 追加前都重放完整前缀，包括未提交身份事件，检查节点/数据库/incarnation/请求 UUID 的唯一性。只允许 STAGING，不开放 ACTIVATE/RETIRE。原 generic propose 仍禁止直接写身份命令。SQL 身份表从可信共同证书及提交日志投影，不作为投票证书。
6. **同请求重试**：身份登记在 RDL 中查找原 UUID：准确已提交请求返回原 index；未提交尾部的同请求报告结果未知，不能重复追加；参数冲突或已占用身份被拒绝。`control_committed` 仅表示身份登记已获控制组共识，不表示目标已成为 learner、更不表示获得投票权。

共同证书、RLI、独立 RDL、成员状态机和其他 ParWAL 修补大部分是此前已有修改；本轮新增的是上述实际接线及测试，不能把整个工作区 diff 都算成本轮工作。

## 验证结果和证据

仓库 `validation/` 保存测试脚本和命令输出；容器内 `/work/scale-e2e-v8/evidence/` 保存各节点状态、请求参数、退出码、失败及恢复记录。

| 项目 | 实际结果 | 证据 |
|---|---|---|
| 严格共同证书版本安装、重启及控制提案 | 三投票节点全部 commit/applied=48，node47/49 不投票 | `strict-v8-r11/result.json`；仓库 `validation/strict_v8_r11.log` |
| 缺少共同证书 guard | 目标拒绝提案且硬状态/RDL/历史哈希不变；健康二节点继续提交，单节点不能提交；原 inode 恢复后全组追至51 | `strict-v8-fault-r1/result.json` |
| 删除守卫 | ALTER/TRUNCATE/CREATE INDEX/DROP TABLE/DROP SCHEMA CASCADE/RESTRICT 全部拦截；无关表可删除 | `validation/onboarding_utility_guard_r6.log` |
| 本地 incarnation 工具及持久模块 | 精确重试通过；变更 incarnation、损坏文件拒绝覆盖 | `validation/node_genesis_local_r2.log`、`node_identity_local_r2.log` |
| 本地 incarnation 接入三节点 | 安装及重启恢复，commit/applied=52；非投票节点状态为 not_admitted | `strict-v8-r12-resume/result.json` |
| 本地身份 guard 丢失与恢复 | r2通过，缺失期间不修改共识历史，恢复后全组追至55；r1停机超时单独保留，不能隐去 | `strict-v8-local-fault-r2/result.json`、`strict-v8-local-fault-r1/result.json` |
| 任意名称新节点真实准备 | edge51-lab，node ID51，18751端口；首次成功、同参数 already_prepared，incarnation 不变；未进入协调者 node_map/Citus | `prepare-node51-r1/result.json`、`first.log`、`repeat.log` |
| STAGING 追加前的完整前缀检查 | 独立 RDL 单测通过；包含未提交预留、同 UUID 不同参数、禁止通过 STAGE 激活 | `validation/node_stage_rdl_r1.log`；不单独视为共识证据 |
| STAGING 的真实控制组三节点测试 | node51在57提交，三节点投影均 staging；重复请求不追加；leader退出换主后精确重试成功 | `node-stage-v8-r1/result.json` |
| 已提交但客户端未读取回复 | 异步请求结果未读取，另一节点独立观察提交/应用后断开客户端；重试返回原58 | 同上 `reply_not_consumed`、`lost_reply_retry` |
| 无多数派的未知结果和续做 | commit保持58，last变59，返回 outcome_unknown；同 UUID 不追加；恢复节点后原59提交 | 同上 `no_quorum`、`uncommitted_retry`、`quorum_recovered_retry` |
| 显式事务中的管理登记 | SQLSTATE 25001，未改变日志尾部 | 同上 `transaction_rejected` |

STAGING 测试结束时三节点 commit=60、apply=59（第59条投影已经核对，第60条是测试 NOOP）。该时刻不能写成“所有游标已经相等”。

### 保留的失败

- 删除守卫 r1 未加载 Citus，r2 才复现真实 DROP TABLE 漏挡；r3 测试使用绝对 preload 路径导致后台进程另加载安装版库并崩溃；r4 的 dynamic_library_path 被 shell 展开为空；r5 端口被 r3 的未退出实例占用。修正测试库路径并停止该测试实例后，r6通过。全部日志保留。这些加载/启动错误与真实 DROP 漏挡分别记录。
- 本地身份模块第一次单测运行在没有 `cc` 的宿主机，未执行测试；之后仅在临时容器编译运行通过。日志 `node_genesis_local_r1/r2.log`、`node_identity_local_r1/r2.log`。
- r12增量 SQL 安装忘记禁止 Citus 的跨节点 DDL 传播，其他节点尚未启动时连接失败。已修正安装脚本使用本地元数据事务，保留原失败并用 `strict-v8-r12-resume`续做。没有关闭业务 VACU 协议。
- **尚未定位的正常停机超时**：`strict-v8-local-fault-r1` 在移走身份文件之前，node3 fast stop超过50秒，有一个 SELECT backend未退出。保存完整服务日志至 `node3-shutdown-timeout-r1/server.log`，仓库 `validation/node3_shutdown_timeout_*` 保存进程/调试器拒绝记录。仅对该临时节点 immediate stop，重启后恢复 commit/apply=52；后续 r2 和 STAGING 换主测试中的 fast stop 成功。尚不能宣布该超时根因已修复，也不能把 immediate stop 当成正常停机通过。没有修改宿主 ptrace/core 配置。

上述进程重启和断连不是真实断电验证。身份登记故障测试不是 ParWAL 业务事务或副本迁移故障测试。

## 已实际可执行的准备与查询

`prepare-node` 在**新节点机器**以运行 PostgreSQL 的 OS 用户执行；`--coordinator-host/port` 连接 Citus 协调节点。工具不要求操作员登录协调节点机器。测试中这两者都是容器内不同端口的实例。

下面是已验证 node51 的命令；路径是专用临时容器路径，已存在的 node51 只能走精确重复核对，不会重新 initdb：

```sh
PGPASSFILE=/work/scale-e2e-v8/pgpass \
python3 /source/pg-partdist-src/tools/shardpgctl/shardpgctl.py \
  --coordinator-host 127.0.0.1 --coordinator-port 18732 --user postgres \
  --psql /work/pg-install/bin/psql --timeout 90 prepare-node \
  --host 127.0.0.1 --port 18751 --node-id 51 --node-name edge51-lab \
  --data-dir /work/scale-e2e-v8/node51 --pg-bin /work/pg-install/bin \
  --password-file /work/scale-e2e-v8/new-node-password \
  --allow-cidr 127.0.0.1/32 --listen-address 127.0.0.1 \
  --tso-host 127.0.0.1 --tso-port 18732 \
  --max-prepared-transactions 100 --max-worker-processes 32 --max-groups 256
```

从管理机连接目标节点，检查：

```sql
SELECT partdist.pg_raft_node_identity_status();
SELECT * FROM partdist.pg_raft_group_status() WHERE group_id=0;
```

未接纳节点应显示 `not_admitted`，不能成为 leader。仅在控制组登记过 STAGING 不等于目标已经追平。后续地址登记接线测试中，node51 已接收并应用完整前缀，状态变为 staging，仍没有投票权。

身份登记底层接口必须连接**当前控制组 leader**（可能是协调节点，也可能是 worker）。先从目标读取精确 node ID、system identifier、incarnation；请求 UUID 在发起前持久保存，结果未知时必须复用。示意如下，实参不能凭空填写：

```sql
SELECT partdist.pg_raft_stage_node_identity(
  51, '<目标的 system_identifier>', '<目标的 incarnation>'::uuid,
  '<本次固定 request UUID>'::uuid);
```

这是已经验证的底层身份预留接口，不是 `add-node` 的替代命令。不要据此修改 peers、Citus、partition_map 或清理源副本。完整管理命令形式见 `SHARDPGCTL_SCALE_GUIDE.md`；当前 add/move/remove 的安全能力仍未开放，尚不能提供已经验收成功的迁移—清理—缩容教程。

## 后续工作与边界

- 非投票控制前缀接收、地址登记已接通，见下方续修记录；正式 learner 配置和完整 joint/final 成员切换仍未完成。
- 数据组投票/配置、独立 RDL 与 ParWAL 的一致恢复、物理基线与 incarnation 的绑定、组退役/槽位复用及快照配置恢复仍未闭环。
- 真实目标承载其他分片时的迁移、正常停启恢复证明、源清理、排空和缩容尚未通过全流程。
- 旧数据的可验证升级与受控重新加入尚缺产品化流程。本轮给已知临时夹具安装证书不能作为旧生产 PGDATA 的安全升级证明。
- 正常停机超时根因尚待定位。
- 用户明确暂缓的整目录自洽 PGDATA 回滚、完整 PGDATA 克隆冒充原节点，仍列为不支持/未验证。


## 续修：地址登记与被动追平（同日，r14）

这部分是用户再次询问“现在进展到哪一步了，继续”后的新增工作；上方 r11–r13 是此前已有结果。

### 实际新增代码

- 在同一独立控制 RDL 中增加规范化 `RNI_ADDRESS` 事件，绑定 cluster UUID、node ID、PostgreSQL system identifier、incarnation、hostname、port、request UUID。只能为准确匹配的 STAGING 身份登记首个地址；地址冲突、非法端口、请求 UUID 参数冲突、未经登记的身份不能追加。日志追加验证包含未提交前缀；SQL 地址列只是可重建投影。
- 新接口 `partdist.pg_raft_register_node_address(integer,text,uuid,text,integer,uuid)` 使用独立管理语句，由现有控制多数派提交。`control_committed` 不表示目标已追平、获得投票权或完成 Citus 登记。不能将该底层接口等同于已完成的 `shardpgctl add-node`。
- 节点启动时保留独立持久本地身份；接收方只接受已验证 ACTIVE 发送方的控制前缀。发送方核对目标的持久 system identifier/incarnation 与已提交 STAGING 预留完全一致。STAGING 可以被动接收，不能成为共识发送方、授票或竞选。计票仍由独立投票配置决定。
- 原地址合并草稿仅保持各后台自身的槽位顺序，无法保证不同后台观察不同提交前缀时共享 ACK 数组的含义一致。现改为同一实例共享的追加式地址槽位绑定。地址发现顺序、旧视图和新后台不会重排在途确认槽位。该共享表是缓存，不是身份或投票证据；身份与地址恢复仍读取持久证书和控制 RDL。
- 修复 VACU GUC 注册顺序：DDL 初始化过早调用 `MarkGUCPrefixReserved("shardpg")`，会删除尚未注册的事务配置占位项，导致配置值回到默认。现在全部相关 GUC 注册后再保留前缀。对照测试保持 `first_shard_coordinator=on`，不切换业务协议。修复版 pg_partdist 仅在私有测试目录验证，尚未安装到主 v8 夹具，更未部署用户环境。

### 新的实际验证

| 检查 | 结果与证据 |
|---|---|
| 地址身份校验、完整前缀恢复、地址槽位稳定性 | 通过。`validation/node_address_reducer_r2.log`、`node_address_rdl_r2.log`、`node_address_slots_r1.log`。不是共识证明的替代物。 |
| r14 全量编译及六实例安装恢复 | 编译成功。首次 SQL 安装存在 CASE 表达式括号语法错误，已修正并保留 `strict-v8-r14/identity-sql-1.log`；续做 `strict-v8-r14-resume/result.json`，三投票节点 commit/apply=61。 |
| node51 地址登记与被动追平 | 原请求 UUID `1b75b4cd-14ad-40c3-b48e-b6a3fd4b3279` 在 index62 提交；不改 peers。node51 追平并应用，正常停启后仍为 staging。`node-address-v8-r1/r2/result.json`。 |
| 不计入多数派 | 停止两个原投票节点，leader 和 node51 的日志尾部均达到63，但 commit/apply均保持62，提案返回0。不是以“没有发给新节点”模拟拒绝计票。`node-address-v8-r2/result.json` 的 `learner_not_quorum`。 |
| 换主、重试和授票边界 | leader2退出后leader1接任，同 UUID仍返回原62。STAGING 接收方拒绝 RV且不提高任期，STAGING 发送方 hello被拒绝。`node-address-v8-r3/result.json`。 |
| 最后核对 | `node-address-v8-r4/result.json` 通过，节点1/2/3/51 commit/apply/last均64；六实例 peers 配置与原值一致，node51 的 Citus/node_map 登记仍为0，成员切换门禁仍关闭。 |
| 实际 RDL 内容与重启 | 正常停止节点1/2/3/51，调用运行时 RDL 解析器逐条读取1..64的 index、term、原始描述符字节，四份前缀 SHA256 完全一致；检查工具未改变 RDL 文件哈希。正常启动后均恢复64/64/64。`node-address-prefix-r1/result.json` 及 `prefix-*.txt`。这是控制日志比较，不包含业务 ParWAL/物理基线证明。 |
| VACU 配置修复前后对照 | 旧库把 timeout43210恢复成默认30000，报配置被丢弃；修复库保留43210，first_shard保持on，两项来源均为 configuration file。`validation/vacu_config_before.log`、`vacu_config_after.log`，容器 `/work/vacu-config-before/`、`/work/vacu-config-after/`。两私有实例均正常停止。 |

保留的中间失败：地址 r1 的60秒观察窗口结束时目标已收到/提交62，但仅应用至38，测试超时；未重置目标，r2沿用原请求继续。r2恢复原投票节点后发生换主，测试假设“首次NOOP调用一定成功”不成立；原未确认尾部随后在新主下提交至64，r3续查原管理请求。r3最后比较时混用了 Python整数字典键与 JSON字符串键，实际配置文本一致；r4只续做遗漏的末尾核对，未重复前面已通过的故障注入。这些测试假设/夹具错误与实际 SQL 语法缺陷分别保留。

当前地址接口限制：主机名或 IPv4 文本最长127个ASCII字符；IPv6格式和已登记地址在线替换尚未接通。地址数量受32个槽位限制，已使用槽位本轮不复用。正式成员切换、退役后地址回收和受控重新加入不能靠修改此缓存实现。

完整正常扩缩容、真实有数据目标上的副本迁移、源清理、数据组成员变更以及全面故障验收仍未完成，部署条件仍不满足。上述测试均为临时容器中的进程/软件验证，没有真实断电验证。


## 续修：正常停机与同步失败（同日，r15）

- 在 node51 再次复现正常 fast stop 超时，保存进程、日志和只读调试栈。等待后台卡在 `refresh_control_node_identity` 的控制日志 LWLock；锁状态仅有等待者，释放许可未恢复。Raft 两类后台工作进程沿用 PostgreSQL 默认 `bgworker_die`，SIGTERM 会直接 FATAL 退出，可能在 LWLock 唤醒交接中退出，留下无法继续的等待链。
- 修复 `topology_monitor.c`：拓扑及维护工作进程均在解屏蔽信号前安装 PostgreSQL `die` SIGTERM 处理器，遵守中断保持区间，随后在安全的中断检查点退出。没有改锁内部状态，也没有用 immediate stop 替代正常停止。
- 失败证据：`validation/node51_shutdown_{process,stack,locks,waitstate}_r1.log` 和容器 `evidence/node51-shutdown-timeout-r2/server.log`。仅在保存证据后对卡住的临时 node51 immediate stop。之前 node3 的超时没有成功获取栈，不能确定也是相同原因。
- r15 编译、六实例安装及恢复通过：`validation/raft_r15_shutdown_build.log`、容器 `evidence/strict-v8-r15/result.json`。身份不变，原三节点恢复 commit/apply=66。
- 定向回归两轮通过：测试函数持有真实控制日志锁，观察拓扑后台确实等待 `pg_raft_durable_log` LWLock，再发送 SIGTERM，确认它没有在等待链中直接退出；随后整个节点正常 fast stop 成功，正常启动恢复66。`validation/shutdown_contended_r1.log`、容器 `evidence/shutdown-contended-r1/result.json`。测试函数已移除。
- 实际 follower 同步失败注入通过：控制 leader 提出 NOOP index67，node51 的 RDL 文件已从9535增长到9604字节，随后注入 fsync EIO。它保持 commit/apply/last=66、进入 hardstate_error，认证后的同任期心跳答复 `0 0`。原三投票节点正常提交67。解除故障并正常停启后，节点1/2/3/49/51均恢复67/67/67。`validation/node_address_fsync_r2.log`、容器 `evidence/node-address-fsync-r2/result.json`，保留实际 `dirty_fsync` 命中记录。
- 首次 I/O 测试 r1 的夹具只拦截 write，但实际 RDL 使用 pwrite，因而没有命中；该失败保留，新增 pwrite/pwrite64 拦截后 r2 才验证同步失败。r1 中 node49 的地址已实际提交在65，后续沿用该记录，没有删除或重建现场。

以上仅证明所测控制日志路径、进程停机和软件 I/O 故障恢复；不是真实断电、业务 ParWAL 全流程、副本迁移或完整成员切换验收。部署条件仍不满足。


## 续修：追平后的非投票身份接纳（同日，r16）

新增 `partdist.pg_raft_activate_node_identity(integer,text,uuid,uuid)`。只能匹配已提交的 STAGING 身份及 ADDRESS；在控制组同一变更锁内，对目标发送当前任期、固定提交前缀的认证心跳，要求目标根据独立持久 RDL 确认，再核对目标身份、相同配置、commit/apply位置及任期。接纳记录经原有控制多数派提交后，目标身份变为 ACTIVE；它仍不是投票成员。投票权由单独的成员配置确定。不能把这个接口当成 add-node 完成标志。

运行证据：`validation/raft_r16_activate_build.log`、`strict_v8_r16.log`、`node_activation_rdl_r1.log`、`node_activate_v8_r1.log`；容器 `evidence/strict-v8-r16/result.json`、`evidence/node-activate-v8-r1/result.json`。

实际通过：

- node51 在 index69接纳，UUID `52d6e53a-a1e5-446f-95da-e4af05e195f3`；原 UUID 重复执行不追加日志，正常停启后身份和提交/应用位置恢复。
- 未登记地址的 node47、错误 system identifier、目标 node51停机的情况均拒绝，不追加接纳记录；显式事务调用 SQLSTATE25001。冲突请求 UUID SQLSTATE22023。
- node51 的 peer hello 可用于已接纳身份，但它向原节点索取选票、原节点向它索取选票均被拒绝，任期未被无效请求提升。
- node49 在 index70接纳，UUID `7a06f0b3-a621-49f3-959d-f82959652df6`。客户端不读取结果，独立节点观察已提交投影后断开；原请求重试仍返回70。
- 停止两个原投票节点后，leader和两个已接纳的非投票节点均收到71，但commit保持70，提案返回0。恢复原节点后，1/2/3/49/51全部达到71/71/71。
- 全程控制投票集仍为1/2/3，成员切换门禁仍关闭；没有修改 peers、手工补 Citus/node_map 或清理副本。

这是身份接纳与控制日志验证，不是完整 learner/joint/final 切换，也没有完成真实业务分片迁移、源清理或扩缩容验收。后续 r17 正在接线统一成员请求及自身移除收尾，未运行验收，不能写成已完成。

## 续修：请求续做、应用屏障与本地同步失败（r17）

新增统一的 control learner/promote/remove/final 请求驱动和请求状态查询。FINAL 使用原 JOINT UUID；查询直接扫描持久 RDL，区分本地未观察到、持久未提交、learner 已提交、JOINT 已提交、FINAL 未提交和 FINAL 已提交。本地未观察到不等于全局失败。自身移除只允许原任期 leader 收尾已经追加的 FINAL，不能据此继续竞选或接受新业务。**这些成员变更入口仍受关闭的能力门禁限制，尚未运行真实配置切换，不能写成已验证功能。**

- r17 编译成功，见 `validation/raft_r17_control_driver_build_r3.log`。首次 SQL 升级失败是 CREATE OR REPLACE 未保留旧参数名 `p_node/p_request`；修复参数名后沿用原数据库续装，没有 DROP 或重建元数据。失败和续做分别保留在容器 `evidence/strict-v8-r17/`、`strict-v8-r17-resume/`。
- 实际使用 `shardpgctl prepare-node` 准备 node57（`edge57-lab`、18757），同参数重试返回 already_prepared，身份不变；没有自行进入 Citus 或 node_map。`evidence/prepare-node57-r1/result.json`。
- node57 的身份预留、地址登记分别在73、74提交。测试用 SQL 表锁延迟该节点的控制状态应用：commit/last=74、apply=22，此时接纳被拒绝，leader 不追加接纳条目。释放表锁后用原接纳 UUID `ff95e94d-0c93-4586-bdbe-27770fd26f87` 继续；首次返回 outcome_unknown，后续查询当前 leader 并按原 UUID 重试，确认在75提交。正常停启 node57 后，六个已接纳节点全部达到75/75/75，投票集仍为1/2/3。`evidence/node-applied-barrier-r17-r2/` 保留首次结果未知及测试断言失败；`node-applied-barrier-r17-r3/result.json` 为续做成功证据。
- r17 安装续做脚本曾遗漏 PostgreSQL 服务进程的 PGPASSFILE，客户端有密码仍不能代表后台自连接有密码。首次应用屏障测试停在49/51的apply=71、commit=72，服务日志明确为 `fe_sendauth: no password supplied`。修复夹具启动环境并正常停启对应节点后追平72；未补 SQL 行或修改游标。`evidence/service-credentials-r17/result.json`。这是测试服务启动错误；CLI 目前仍要求操作员给实际服务启动提供正确认证环境。
- leader 本地同步故障通过：一个原投票 follower 停机；实际 leader1 在 term51 追加76时，RDL已从12206增长到12275字节，随后命中 dirty_fsync EIO。提案返回0，leader进入 hardstate_error，commit/apply/last保持75，在线 follower3也仍为75。没有把失败条目算成本地票或提前发给 follower。
- 解除故障后，原投票节点2/3选出leader3，term52提交新的76。旧leader正常启动，通过合法未提交后缀冲突处理收敛。正常停止三投票节点后读取实际RDL的1..76前缀，SHA256均为 `74ec8566ed64d3f6b352d0c28a2ebe3e74e65139b70ad39f2d51c5f0ed3983e8`；所有已接纳节点commit/apply达到76。`validation/leader_local_fsync_r17_r2.log`、容器 `evidence/leader-local-fsync-r17-r2/result.json` 和 `prefix-*.txt`。测试最后重启期间有节点处于candidate，日志前缀一致不单独代表该时刻已经恢复leader服务。
- 同步故障第一次脚本调用了控制组不支持的强制竞选接口，在注入前失败。第二版只使用真实正常选举选出的leader；原失败保留在 `evidence/leader-local-fsync-r17/`。

这些结果仍限于控制日志、身份和软件故障测试，不是业务ParWAL、物理副本迁移、完整成员切换或断电验证。正常扩容—迁移—源清理—缩容尚未通过，部署条件仍不满足。

## 续修进行中：控制配置恢复与管理入口分离（r18）

控制组的实际恢复、选举和计票开始统一使用独立RDL重建的成员状态机，管理能力开关不再决定重启时是否退回genesis成员。新配置的发起权限仍关闭；普通propose不能绕过专用成员请求接口。数据组的物理基线、incarnation与成员配置尚未闭环，不能因此开启数据组投票。

`validation/raft_r18_config_recovery_build.log` 编译成功。计票候选、leader任期边界、非投票复制目标、成员请求状态及真实RDL追加/截断/提交原语测试通过，日志为 `raft_core_r18_container_tests.log`、`raft_core_r18_container_tests_r2.log`。第一轮两个提取函数测试因旧夹具缺少后来增加的身份接口声明编译失败，补齐仅用于不可进入路径的断言后通过；宿主机没有cc导致的跳过/失败不计为通过。以上原语测试不能替代多节点成员切换验证。

隔离多节点安装恢复已通过：`validation/strict_v8_r18.log`、容器 `evidence/strict-v8-r18/result.json`。六个已接纳实例均从 `durable_config_journal` 恢复配置，投票集仍为1/2/3，管理能力仍false；原三投票节点提交并应用77。

三节点真实PREPARE回归通过：`validation/control_prepare_r18.log`、容器 `evidence/control-prepare-r18/result.json`。每轮先停一个投票follower，leader在显式SQL事务中提议NOOP；其SQL描述符对本事务可见、对其他本地事务不可见，但独立RDL已先可靠保存，在线follower也持有记录。随后PREPARE，停止在线follower，对leader作immediate进程崩溃并重启，prepared事务仍在且SQL描述符仍不可见，但日志正常恢复，没有log_unavailable。

- ROLLBACK PREPARED：index78，leader1，term56；重启恢复78/78/78，回滚后SQL行数仍0，但与follower2的实际RDL前缀完全一致，SHA256为 `7c4e2cc7e51eff063a90c12f428b09282f4df53424f55184a6fc1bb800b7ee71`。
- COMMIT PREPARED：index79，leader2，term58；重启恢复79/79/79，提交后SQL行数1，实际RDL与follower1完全一致，SHA256为 `a2f41182653ec153319ffc858b5a912347c21a68c082007b565be5ca48951a38`。
- 恢复其余节点后，六个已接纳节点均追平对应提交/应用位置，正常选举重新提供leader。两轮均保留崩溃后的原始RDL和hardstate字节，以及正常停止后的逐条前缀核对文件。

这解决并验证了所测**控制日志**的事务描述符耦合复现；不能据此宣称数据组ParWAL、VACU业务事务、物理迁移或断电故障矩阵全部通过。

## 续修：实际主机地址与服务认证预检（r19）

- 修复 `pg_raft_format_conninfo` 把 `master/coordinator/worker1/worker2/worker3` 强行改写成回环地址和演示端口的问题。现在保持配置中的真实主机与端口；缺失/非法端口明确拒绝，不默认到演示拓扑。libpq参数按值转义，缓冲区不足报错，不能静默截断为另一个连接目标。
- 新增只读 `partdist.pg_raft_service_connectivity()`，使用服务进程继承的凭据连接本机实际端口，并核对PostgreSQL system identifier、Raft节点号和端口。建连和查询有等待上限，取消时关闭连接；完整读取查询结果。返回固定错误类别，不返回密码、conninfo或原始libpq错误。
- `shardpgctl` 的节点预检调用这一接口，区分管理机客户端认证与数据库服务自连接认证。错误给出具体阶段、原因及修复建议；缺SQL或二进制不匹配也明确提示。此检查不修改成员、地址簿或业务事务协议。
- 编译及七实例安装成功：`validation/raft_r19_service_probe_build.log`、`strict_v8_r19.log`，容器 `evidence/strict-v8-r19/result.json`。原投票节点提交/应用80，所有实例服务自连接检查通过。
- 真正移除node57服务环境中的可用密码来源后，管理客户端仍可登录，但服务探针约1秒返回 `password_missing`。实际 `shardpgctl check-node` 输出“服务自连接阶段失败”及服务PGPASSFILE修复建议；恢复正确服务环境并正常停启后，探针和产品目标节点基础预检通过。`validation/service_probe_r19.log`、容器 `evidence/service-probe-r19/`。
- 精确提取实际连接格式函数，在PostgreSQL测试包装器中运行，再以libpq解析：master、worker1至worker4及任意域名均保留原值；同端口不同主机不被改成回环；引号/反斜线不能注入user/dbname；非法端口和不足缓冲区拒绝。`validation/node_address_format_r19.log`、`evidence/node-address-format-r19/result.json`。这是函数与参数解析验证，不是多台物理主机网络验收；测试函数在临时schema中，连接退出后自动移除。
- CLI 62项测试通过，`validation/shardpgctl_service_probe_r19_tests_r2.log`；第一轮两个失败源于新增独立探针后的旧mock回复数量，已保留原日志并修正。

r20正在补齐按当前配置、当前任期正确认判断的多数派健康检查；新增原语测试通过，真实集群检查尚未完成。完整扩容—迁移—清理—缩容仍未验收，部署条件仍不满足。

## 续修：多数派健康、部分历史丢失与诊断投影（r20–r21）

- r20 真集群验证通过：`validation/quorum_liveness_v8_r20.log`、容器 `evidence/quorum-liveness-r20/result.json`。健康检查只使用当前任期、当前配置的近期可靠 ACK，并验证匹配位置。三原投票节点中停一个，剩余两票可用；排除仍在线的另一票或 leader 自身后不可用；停两个时，leader 与三个 ACTIVE 非投票节点仍不能形成多数派。恢复原节点后健康检查恢复。联合多数派原语已测，真实 JOINT 切换未测。
- node3 的 hardstate 与 seen 同时缺失时，保持 `hardstate_error`，两个不同候选者的更高任期 RV 都被拒绝，没有生成空历史；精确撤销故障注入后恢复到81。RLI witness 单独缺失时为 `identity_unavailable`，同样拒绝投票。第一次夹具误把后者也断言成 hardstate_error，失败保留，不能归为产品授票缺陷。`validation/identity_recovery_v8_r20.log`。
- 使用停机且精确匹配另外两个组件的备份，实际调用 `pg_raft_repair_local_incarnation ... witness` 后恢复成功；修复文件与丢失前字节一致，重启恢复81。`validation/identity_recovery_v8_r20_r2.log`，容器 `evidence/identity-recovery-r20-r2/result.json`。这不是整目录回滚、克隆或任意旧节点重新加入证明。
- node49 出现 commit=81、apply=80 的长时间落后，保存进程/SQL锁/只读调试栈及日志：`validation/node49_stall_r20_*.log`。未重启、未修补游标即自行追平，因此没有把现场定性为永久死锁。发现每批 SQL 诊断对账逐条打开、校验和同步整个 RDL，以及捕获并吞掉 statement_timeout 的真实问题。
- r21 将诊断批次从一个已验证持久视图复制出来后释放日志锁，再运行 SQL；保留完整恢复校验与同步。实际控制状态有待应用条目时，先独立提交该条应用，下一轮再修诊断投影。语句取消恢复为向上传递，finally 释放锁。
- 对照测试：诊断表锁住时，r20 吞掉250ms语句超时，随后约466ms返回55P03；r21约256ms返回正确57014，管理锁数为0。`validation/projection_cancel_r20.log`、`projection_cancel_r20_server_tail.log`、`projection_cancel_r21.log`。七实例正常安装/重启成功，六个已接纳实例全部达到82/82，`strict_v8_r21.log`；成员能力仍关闭。
- 进一步的“诊断锁不阻塞实际应用”测试未通过：第一次提案10秒超时；第二次返回0，随后其唯一probe `25762414-68e0-4783-afe1-4d8de63463ed` 在诊断投影中出现为85，集群存在连续换主。保留 `projection_apply_priority_r21.log`、`projection_apply_priority_r21_r2.log`、`projection_apply_priority_r21_unknown.log`。未把超时或0当作未提交，也没有用同请求重新追加来抹掉现场。发现非投票节点仍被同步复制/提交后追平路径等待，心跳线程也会同步补日志；r23正在修复调度及 follower ACK 对诊断 SQL 的依赖，尚待真实复测。

## 继续实施中：本地副本发现（r22）

新增 `rli_list`：在完整验证的同一份本地身份历史中枚举每组最新状态，保留 STAGING/RETIRED 的区别，并拒绝缺失、损坏及并发写锁下的未经验证结果。16项模块测试以postgres用户运行通过，`validation/rli_inventory_r22_tests_r2.log`；第一轮以root执行，权限错误注入因root可写而失效，原日志保留，不计为产品验证通过。

运行时恢复不再从SQL raft_group猜测本地组：对已有 ACTIVE 首次放置，核对持久RLI、控制RDL中的准确分配、物理关系身份和初始基线后恢复本地槽位。新增 `pg_raft_restore_local_replicas()` 和独立维护语句；它不授予投票权，返回的是发现的槽位数量。重新加入的基线、完整成员切换和组删除/槽位复用仍需后续实现。r22已编译但尚未在主夹具安装/做真实物理分片恢复验证，不能写成完成。


## 续修：诊断 SQL 与持久 ACK 解耦（r23）

已将 follower 的追加、冲突截断和提交确认移出 `raft_log` 的 SQL 更新路径；确认前仍验证独立 RDL、hardstate 和（数据条目时）对应物理 ParWAL。SQL 投影由后台从持久日志重建。leader 的同步提交按实际投票配置收集 ACK，非投票目标由维护线程追平；心跳线程不再同步补发日志条目。没有修改 peers 或开放成员能力。

- 当前源码强制重编译成功：`validation/raft_r23_heartbeat_build_r2.log`。七个限定测试实例正常停止、安装、启动成功，六个已接纳实例全部提交/应用90；同时安装此前已编译的当前 partdist，七实例 VACU first-shard 均为on。`validation/strict_v8_r23.log`，容器 `evidence/strict-v8-r23/result.json`。
- 实际独占锁住非投票 node49 的 `raft_log`：leader1在term90提交91，node49仍可提交并应用91，期间任期不变；释放锁后投影自动恢复，正常重启node49仍恢复91。约4.263秒返回确认。这是当前受限容器下的观察值，不是性能承诺。
- 停止投票node3，并锁住仅剩投票follower node2的 `raft_log`：leader1约0.656秒确认92，leader与node2均提交/应用92，term90不变。解锁后投影自动补齐，node2正常停启仍恢复92；恢复node3后六个已接纳节点全部提交/应用92。
- 两例均保存独立RDL逐条读取结果及重启证据。`validation/projection_independent_r23.log`、容器 `evidence/projection-independent-r23/result.json`；对应prefix SHA256分别为 `f9f0ac7042106fcc221087638e0d1fb883e110ea4c20ec85f9d4ce5592aaa98b` 和 `47591060e5f82ac5178f599a1eb28f869949993e4f8ae8c353d15fb489bf5f86`。这些是各目标的实际持久前缀摘要，不声称此轮逐字节比较了leader文件。

r21的首次失败与结果未知记录继续保留。这一轮只证明所测控制日志路径不依赖诊断SQL行锁，并非业务ParWAL、真实迁移、JOINT/FINAL成员切换或断电验收。完整正常扩缩容仍未通过，部署条件仍不满足。


## 续修进行中：实际物理放置准备与自身移除重传（r24）

在同一个临时集群中，经Citus公开接口创建空表 `public.r23_recovery_probe` 的两个真实物理分片102010/102011。建空表、CHECK(false)写栅栏、Citus空placement及管理操作日志在同一纯元数据事务提交；只有这一空schema准备事务使用SET LOCAL原生Citus提交，提交后VACU立即恢复on。没有业务写入、手工填写catalog或修改能力版本。这是非投票物理准备的分层集成测试，不能作为正常业务扩缩容验收。

首次测试已暴露真实缺陷并保留现场：操作UUID `d41029e3-7c55-471e-9e2c-fdc6e418ec9d`，102010的控制分配已提交，但物理预检返回 `bootstrap preflight cannot establish committed identity`。预检自身的AccessExclusiveLock会为standby锁重放分配XID，因而触发后面的“不得依赖本事务未提交状态”检查。`validation/data_bootstrap_r23.log`、`data_bootstrap_r23_failure.json` 及容器 `evidence/data-bootstrap-r23/`。停止了重复失败的探测，保留已提交schema、同一操作/分配UUID，后续只续做该操作。

修复使用ShareLock：阻止写入、VACUUM和表重写直到独立文件校验/同步结束，不移除XID检查。真实PG对照中ShareLock前后XID均NULL，AccessExclusiveLock分配55985；ShareLock持有期间INSERT、VACUUM及ALTER均返回55P03，而SELECT可读且无写入。`validation/bootstrap_lock_xid_r24.log`、`bootstrap_share_lock_r24.log`。首次直接LOCK物理分片的诊断被Citus的直接分片保护拒绝，属于夹具路径不适用，未关闭保护；后续对照使用新建独立空测试表，原失败在 `bootstrap_lock_xid_r23.log`。

另修复控制组自身移除后的FINAL重传：follower已经持久追加FINAL时，有效配置已排除原leader；现在仅允许匹配原任期、原FINAL完整配置的重传或该FINAL提交通知，仍需后续完整RDL前缀及内容校验。更高任期、其他命令、其他UUID、越过FINAL的提交点和已经提交的移除全部拒绝。成员构造统一调用实际共享实现，避免原语测试与运行时复制两份算法。`control_membership_r24_primitive_r2.log`、`control_membership_builder_r24.log`通过；首次漏掉codec头文件/链接依赖导致编译失败的日志保留。真实JOINT/FINAL集群变更仍未测试，成员能力仍false。

`validation/raft_r24_bootstrap_build.log`编译通过；正在隔离集群安装并续做原物理准备操作。本节不表示恢复/成员/迁移全链路已完成，部署条件仍不满足。


## 续修：直接管理连接与真实本地副本重启（r25）

r24的ShareLock修复后，两个真实物理放置都准备成功，但直接连接worker重复调用bootstrap失败。定位到Citus对普通客户端隐藏物理分片的pg_class记录，导致同一函数在内部管理连接成功、在普通管理员连接误报分片不存在；`validation/data_bootstrap_r24_resume.log`、`data_bootstrap_r24_preflight_diagnosis.log`记录首次失败，schema/分片/操作号未重建。

`data_bootstrap_preflight`现在在独立GUC层内临时关闭物理目录可见性过滤，退出和ERROR时恢复；仅改变本次目录读取，不改事务协议、catalog、写栅栏或投票权限。r25真实重编译、七实例正常安装/重启通过，控制提交/应用96。`validation/strict_v8_r25.log`，容器 `evidence/strict-v8-r25/build-r25.log`及`result.json`。

`validation/data_bootstrap_r25_resume.log`与容器 `evidence/data-bootstrap-r25-resume/result.json`通过：

- 沿用操作 `d41029e3-7c55-471e-9e2c-fdc6e418ec9d`。102010在node2，控制分配93、term90、分配UUID `f01bdf88-3c9c-4382-bf8e-bc40a254f279`；102011在node3，控制分配95、term91、分配UUID `c5e1e3ae-23ec-44f5-ab5b-4c7f3b3ac395`。状态为awaiting_membership，不是ready。
- 两个worker直接调用bootstrap均返回already_prepared；相同连接检查GUC在成功及缺失组错误55000后恢复原值，缺失组仍never_seen。
- 分别正常停止/启动node2和node3。后台及显式本地发现各恢复1个数据组槽位，RLI identity/generation/incarnation/sequence保持不变；物理OID/relfilenode分别18038/18038、26215/26215，空物理heap、ParWAL库存0和进度0保持一致。重启后bootstrap再次返回already_prepared，实际校验RDL/HS/初始baseline后完成。
- 保存停止时的RLI、seen、RDL、hardstate及初始baseline文件哈希。数据组保持membership_unavailable、成员能力false；没有选举授票、路由开放或业务数据迁移。这里只完成非投票空放置的幂等准备/恢复集成，不能替代用户要求的有业务数据迁移验收。

继续审核发现plain ShareLock仍允许并发CREATE INDEX，当前源码进一步改用ShareRowExclusiveLock以覆盖该目录/文件变化；此加固将在r26另行编译和验证。不能把r25验证写成已验证r26二进制。


## 续修：初始基线锁范围与数据组部分历史丢失（r26）

实际对照发现ShareLock允许另一个事务CREATE INDEX；索引创建已在测试事务中回滚，没有留下索引。ShareRowExclusiveLock阻止同一操作并返回55P03，仍不分配XID。`validation/bootstrap_index_lock_r26.log`。运行时预检现采用该锁模式，覆盖并发索引目录/文件变化。r26编译、七实例正常安装/重启通过，六个已接纳控制实例提交/应用97，见 `validation/strict_v8_r26.log` 和容器 `evidence/strict-v8-r26/build-r26.log`。

真实初始物理放置102010（node2）同时缺失hardstate与seen时，发现接口返回0且未发布该组槽位；重复bootstrap返回XX001，具体消息为 `active replica 102010 lost durable consensus history`。缺失文件没有自动重建，RLI仍保留原ACTIVE/incarnation1；另一worker的102011身份未改变。仅撤销本次文件丢失注入、还原原字节并同步目录后，正常重启及同一bootstrap重试恢复already_prepared。`validation/data_history_loss_r26.log`，容器 `evidence/data-history-loss-r26/result.json`。此例仍是尚未授票的空放置，不能据此声称真实数据组选举或任意旧节点重新加入已验证。

继续修复身份文件锁取消问题（r27待安装）：r26真实SQL读取在250ms statement_timeout触发后，仍等待F_SETLKW，直到测试持锁1秒释放后才返回57014（约1.006秒）。`validation/rli_runtime_lock_r26.log`。运行时现在改用带完整验证的非阻塞共享读取和非阻塞状态转换，EAGAIN按55P03提示重试，不当成损坏或补造历史；离线阻塞API保留。18项RLI模块测试通过，包含并发读写锁、不变输出/历史、原UUID重试和合法witness追平，`validation/rli_runtime_r27_tests.log`。运行路径已接线，真实SQL复测尚待安装。


## 续修：运行时身份锁复测完成（r27）

r27首轮编译失败是新诊断代码在ereport参数中直接读取errno，触发PG宏限制；在ereport前保存errno后重编译通过。保留容器`evidence/strict-v8-r27/build-r27.log`，续做记录`strict-v8-r27-resume/result.json`、工作区`validation/strict_v8_r27_resume.log`。仅指定临时集群七实例正常重启，六个已接纳控制副本提交/应用98。尝试对/source运行py_compile遇到只读挂载属于验证命令错误，不是产品缺陷，未改变挂载。

`validation/rli_runtime_lock_r27.log`及容器`evidence/rli-runtime-lock-r27/result.json`通过：保持真实身份writer锁一秒，状态查询约0.00087秒、bootstrap约0.00071秒返回55P03，均未等待锁释放；释放后同一身份仍不变，bootstrap返回already_prepared。旧r26约1.006秒才响应取消的失败对照保留。

继续实现r28槽位持有协议，尚待编译及真实事务/退出验证。当前成员切换、物理迁移、源清理和缩容全链路仍未验收，部署条件不满足。


## 续修：运行时组槽持有及真实事务释放（r28）

本轮新增数据组的共享slot_generation、lifetime_pins、closing与后端持有注册表，替换所有手工拼接共享RaftGroupCtx的运行路径。SQL上下文保持到顶层ResourceOwner的AFTER_LOCKS；子事务回滚保留外层引用；后台tick/角色读取的作用域在PG_FINALLY归还；进程退出回调兜底。初始化拒绝有持有者或世代溢出的空槽。短事务/退出回调扫描由组表锁保护。合并心跳、异步升主/登记连接、批量登记及升主缓存均绑定槽位世代。新增仅管理员可读的pg_raft_group_lifetime_status(bigint)诊断接口，不能授权删除。

真实编译及七实例正常重启通过。首次诊断函数安装在worker被Citus DDL传播要求拒绝，属于本地扩展安装命令漏设enable_ddl_propagation=off；错误保留`validation/strict_v8_r28.log`。同一二进制上仅续做本地扩展SQL安装，`strict_v8_r28_resume.log`与容器`evidence/strict-v8-r28-resume/result.json`通过，六副本控制提交/应用99。没有重做二进制安装、重建身份或绕过成员门禁。检查期间出现短时等待，查询后已结束，gdb附加返回目标已退出（`r28_wait_stack_284416.log`）；没有据此宣称永久死锁或已修复另一个未定位问题。

`validation/slot_lifetime_r28.log`、容器`evidence/slot-lifetime-r28/result.json`通过。真实数据组102010的12次重复获取不泄漏持有；子事务除零/ROLLBACK TO后保留外层pin；COMMIT、ROLLBACK、PREPARE后的COMMIT PREPARED/ROLLBACK PREPARED、150ms语句超时（实测约0.168秒）、pg_terminate_backend造成FATAL及断开连接，最终holders均为0。FATAL测试postmaster PID未变，确认走进程退出清理而非共享内存全重建。RLI身份不变，原bootstrap仍already_prepared。数据组仍为非投票空放置，未开展安全退休、实际槽位复用或业务迁移，不能将这些资源释放测试写成完整生命周期验收。


## 续修：见证文件真实同步错误与同一操作续做（r29测试，r28二进制）

临时集群新建带写栅栏的空分布表public.r29_witness_probe，操作UUID a3787aeb-01c9-43d6-9702-afa1ff39639a。102012在node2，分配UUID 75a48217-7d4a-4147-8d92-4c672600935c；另一个placement在node3。仅创建空schema与管理操作使用限定纯元数据原生提交，后续准备及恢复使用默认VACU。

针对node2的RLI witness新写入之后fsync注入EIO，记录实际命中PID。history内容已经变化而witness仍为原哈希，bootstrap返回bootstrap_unknown/不能持久暂存副本；未创建新组hardstate。撤销注入后校验并补齐同一history对应witness，发现STAGING/incarnation1，用同一操作与分配UUID续做到ACTIVE；旧102010身份未变，正常重启及原bootstrap/操作重复执行通过。`validation/bootstrap_witness_io_r29_r2.log`，容器`evidence/bootstrap-witness-io-r29-r2/result.json`。这仍是非投票空放置的恢复测试，不是业务迁移。首次测试SQL遗漏regclass转换而报22P02，事务已回滚，记录保留在未加r2的同名日志/证据；属于夹具错误。

注入期间再次bootstrap把EIO误报XX001，错误分类需要修复；源码r30已区分锁争用、校验损坏与I/O失败。此外发现RLI读取验证没有补齐前一次rename后目录同步失败的边界。r30读取将完整身份/CRC/历史链、对应inode检查、文件同步、目录同步作为一体，witness追平前先同步其证明的history及目录；未成功就不交付身份或幂等成功。并非用SQL可见性或共享内存恢复替代持久证明。

旧r28真实SQL对照：同一状态查询PID287204未执行应有的目录同步，即返回身份；后台其他PID的命中不能算作这次查询命中。首次测试混算后台命中而断言失败，记录保留`validation/rli_recovery_sync_r30_before.log`。按请求PID核对的r2对照通过，`rli_recovery_sync_r30_before_r2.log`。这里证明缺少同步调用，不声称已观察到真实断电数据丢失。r30源码18项RLI模块测试通过（`rli_sync_r30_tests.log`），目前正在编译安装，真实SQL同步失败复测尚待完成。


## r30安装及真实同步/崩溃验证完成

r30编译及七实例正常重启通过，六个已接纳控制副本提交/应用102，`validation/strict_v8_r30.log`、容器`evidence/strict-v8-r30/result.json`。当前安装的是r30身份同步边界＋r28槽位持有，不再是r28二进制。

`validation/rli_recovery_sync_r30_after.log`及容器`evidence/rli-recovery-sync-r30-after-r2/result.json`通过：分别在已有witness文件fsync及PGDATA目录同步注入EIO，身份查询/重复bootstrap各自的后端PID均有对应命中记录，四次调用均返回58030，没有交付身份或already_prepared成功。移除触发器、正常停止/启动清除测试preload之后，原身份不变，bootstrap恢复already_prepared。该同步顺序验证不等价于真实断电验证。

`validation/slot_lifetime_crash_r30.log`及容器`evidence/slot-lifetime-crash-r30/`通过：对node2中同时持有102010/102012槽位的只读事务后端289103发送SIGKILL，PostgreSQL报告崩溃并自行重建全部后端/共享内存；postmaster PID不变。重新发现2个数据组，状态/任期/日志/提交/应用位置和RLI身份与之前一致，两个组的持久文件及RLI组件SHA256不变，holders归零。没有人工改元数据、补日志或清理源副本；这是进程崩溃和只读事务测试，不能代替业务提交/回滚、成员切换、删除/复用或断电验收。

全流程结论仍为未完成、不满足部署条件：控制组真实JOINT/FINAL、数据投票接纳、配置快照、受控重入、持久退休/关闭等待、业务副本迁移、源清理及缩容重试仍需继续实现和验证。完整PGDATA旧快照回滚与克隆冒充按用户要求暂缓；并未将其他局部历史丢失场景一并排除。

## 当前续修：任期屏障与 WAL 页边界（r31/r32）

本次续修保留上述全部已有改动，新增的是下列运行代码及验证。没有创建第二个容器，也没有修改用户运行环境。

- 控制组新 leader 现在无论是否继承未提交尾部，都会自动建立本任期提交屏障。新增管理员接口 `pg_raft_control_term_barrier(expected_term)`：在同一 transition 边界读取并同步验证独立 RDL 的提交位置/尾部、任期与共享游标；已有本任期提交则复用，已有本任期未确认条目则继续复制，缺少时才追加 NOOP。回复丢失或并发调用不会按每次调用另造一条 NOOP。配置请求在前置屏障后保留同一任期，并在实际 CONFIG 追加锁内复查持久屏障。正数证明该任期记录已提交，不等于此刻网络多数派仍可达。
- 普通 leader 追加路径在 transition 锁内复查自身投票资格，避免检查后并发 FINAL 移除了自身，旧提案仍继续追加。已有 pending FINAL 的完成/重传走原专用路径。这项保护已接线并通过函数级并发测试，但不代表实际自身移除配置切换已通过。
- 后台将 0、断连、超时记作未确认，不再把收到 `0` 当成“NOOP 已提交”。公共成员能力保持 false；没有用直接 CONFIG、peers 修改或人工补元数据运行测试。

真实旧版对照：`control_term_barrier_r31_before_r2.log`，换主至 term101 后仍停留 commit/last102；停止该测试节点后直接检查 RDL，102 属于 term99。首次误用仅支持停止节点的读取工具被其 postmaster.pid 守卫拒绝，见未加r2的 before 日志；未删PID文件或关闭守卫。r31首次编译通过后，追加自身投票资格复查并重新编译安装，`strict_v8_r31.log`，六个已接纳副本自动达到103/103。

r31后测保留两个不同性质的失败：

1. `control_term_barrier_r31_after.log`：104已提交，而SQL诊断投影行暂时不存在，脚本错误地立即取第一行；属于测试判据错误。后续判据使用停止节点后的独立RDL核验，不把SQL行可见当持久确认。
2. `control_term_barrier_r31_after_r3.log`及`control_barrier_r31_node1_failure_tail.log`：自动屏障105、8次并发重试/旧任期拒绝都已运行，但node1应用游标停在104并进入hardstate_error，属于产品缺陷。首次服务日志保留在容器`evidence/control-term-barrier-r31-after-r3/node1-failure.log`。根因是控制apply的提交回调调用`XLogFlush(GetXLogInsertRecPtr())`：该地址在WAL页边界跳过下一页头，不保证指向已经生成的记录。原日志为请求0/52B4018、实际0/52B4000；原“ownership/cursor”警告误导了失败阶段。

r32的实际修复：控制apply只在PG事务COMMIT后同步该后端的`XactLastCommitEnd`，同步成功才发布应用位置；没有新WAL的只读apply不伪造提交LSN。ABORT/PREPARE不发布。空物理基线准备与VACU清理水位的PG WAL同步改用`GetXLogInsertEndRecPtr()`，避免下一页头空洞；RDL、ParWAL和硬状态原有独立校验/同步没有被这次PG WAL调用替代。兼容性检查同时核验所需头文件和导出符号；WAL同步失败警告与应用认领/位置冲突分开。

- 真实PG WAL边界探针：旧调用返回XX000，申请0/45AE018而只刷到0/45AE000；记录末端调用在end0/45B8000、next0/45B8018时成功。`wal_boundary_probe_r32_r2.log`、`wal_boundary_probe_r32_resume.log`，容器`evidence/wal-boundary-r32-r2`及`wal-boundary-r32-resume`。首轮探针漏include头文件、第二轮断言误匹配大写WAL文本是测试错误，均保留；续做没有重复旧版错误注入。此探针只验证真实PG WAL边界，不单独证明业务VACU或完整apply。
- `strict_v8_r32.log`：当前raft与partdist均重新编译、安装，七实例正常停启；node1凭原持久文件恢复，六个已接纳副本达到107/107，节点身份不变。失败节点停机时的控制RDL/硬状态副本与文件哈希保存在`evidence/strict-v8-r32`，没有人为清除隔离状态文件或补写SQL。
- `control_term_barrier_r32_after.log`及`evidence/control-term-barrier-r32-after/result.json`：真正换主后自动提交108（term108），8次并发重试均返回108且不增长日志；旧任期与follower请求返回0。停止节点直接检查RDL确认term108，恢复后所有已接纳副本的提交/应用均追平。正常重复请求成立，并非真实JOINT/FINAL测试。
- `leader_term_fence_r31_container.log`、`control_term_barrier_r31_unit_container_r2.log`、`control_apply_wal_boundary_r32_unit.log`是提取实际运行函数的函数级测试，覆盖任期/追加互斥、自身资格、未确认尾部复用、提交回调的flush先后及失败不发布；I/O仍是mock。宿主无cc导致skip/编译器缺失的日志不计通过；barrier harness首次PG_TRY宏警告也保留。

本轮继续进行真实客户端回复丢失及按请求PID注入RDL fsync EIO验证，结果另行追加。上述均未涉及真实断电。正常扩容—业务迁移—源清理—缩容未验收，完整故障安全未通过，不满足部署条件；此前明确暂缓的整目录回滚与克隆边界保持不变。

### r32回复丢失、读取同步错误及基线调用的验证结果

- `control_barrier_fault_r32.log`记录真实未收到回复：后端297212在已得到正数屏障结果后，进入依赖该结果的pg_sleep；客户端在接收结果前断开。同任期新连接重试返回109，last仍为109。显式BEGIN内调用返回25001，不追加条目。
- 同一测试在三个投票进程上使用仅用于容器测试的preload，触发器再用PID文件限定到实际请求297501。RDL已有文件fsync确实命中，返回0，commit/last仍为110。服务日志明确是该读取者校验身份账本时的Input/output error。初版测试错误要求整个共享组都进入hardstate_error：这次错误仅注入该PID的读取验证，其他读取者仍可独立验证完整文件，因此共享组可保持健康；没有把“其他后端健康”当作失败请求获得确认。
- 已撤销触发器并正常重启移除preload。`control-barrier-fault-r32-resume`在停止节点后直接验证原110条仍属term110；随后脚本又错误要求新term112的首次屏障不能从111增长到112，这违反了新任期必须有本任期条目的预期，记录保留。`control_barrier_fault_r32_resume_r2.log`只续做剩余恢复/同任期幂等核对，没有重复已经成功的故障注入和停止读盘：恢复查询及重复屏障返回113，所有已接纳副本追平，VACU为on、prepared事务为0。原始失败和两份续做证据均保留，不能把这例按PID的读取错误称作整个节点写盘失效或断电测试。
- `bootstrap_wal_boundary_r32.log`实际将PG WAL填充到页边界，再在同一独立SQL语句调用真实102010空放置的bootstrap，返回`state=prepared_nonvoting, already_prepared=true`。脚本错误读取不存在的status字段，保留KeyError；`bootstrap_wal_boundary_r32_resume.log`只补做返回值、身份及文件核对，没有重新执行bootstrap。RLI、RDL、hardstate、seen及初始基线SHA256均不变。该测试覆盖新PG WAL末端调用与实际bootstrap连接，仍不代表业务数据迁移或VACU清理端到端已验证。

这些修复继续保持原投票集[1,2,3]，49/51/57只是ACTIVE非投票身份。控制组真实成员变更、数据组接纳和成员恢复、带配置快照、持久退休与槽位复用、真实迁移/源清理/排空缩容仍未完成。本次没有开放相应能力。

r32结束本组复测时的只读审计：七个指定实例运行，六个已接纳控制副本均为term113、commit/apply/last113，投票配置仍[1,2,3]；node47仍not_admitted。七实例VACU为on，prepared事务为0。运行源码与当前工作区的raft、RLI、barrier SQL、VACU及兼容检查文件逐一相符，`r32-readonly-audit.json`。PostgreSQL补丁特征及VACU Citus导出检查通过，`validation/check_pg_install_r32.log`，不等同于全部协议兼容性验收。以postgres用户检查七个postmaster环境，均无LD_PRELOAD/SHARDPG_FAULT变量；root读取/proc权限被拒后没有改变任何权限或宿主设置。

关键失败与后续成功证据已从临时容器另存到工作区`validation/evidence_r27_r30/`和`validation/evidence_r31_r32/`，各有sha256清单；不含PG凭据。完整日志仍在该容器`/work/scale-e2e-v8/evidence/`。本记录的当前结果是部分基础修复通过，正常扩缩容全链路及完整故障安全均未完成，不满足部署条件。


## 检查点提交与续修：r33—r35

按用户要求先创建本地检查点提交 `47195c5`（`fix(raft): checkpoint durable recovery and scaling foundations`），未推送。提交保存此前基础修复、测试和有界证据；未把三个既有用户文档纳入：`VACUUM_DESIGN.md`、`TRANSACTION_DESIGN_CLIENT.md`、事务子系统V1.0 docx。以下为该提交之后新增的修改，不应与提交前已有工作混记。

r33 修复成员请求结果确认：已提交的 UUID 请求在退位或失去 leader 身份后可返回原结果；正在移除自己的原 leader 只能继续原任期、原 UUID 的未提交 FINAL，不会尝试追加它已无权追加的新 NOOP。网络等待释放锁后，成功返回前重新校验完整 UUID、事件、目标和原索引，避免未提交索引被截断并复用后误报原请求成功。`test_control_request_confirmation.py`提取实际运行函数，使用真实RDL文件验证这些请求边界；PG锁是夹具，不代表真实成员切换已验收。

r34 接入配置专用检查点：新增RDL事件6，与描述符在同一独立持久日志中保存已提交配置及其已提交边界；leader/follower发布共享提交进度前完成检查点写入。相同配置不随每个NOOP重复追加。重启先验证完整保留前缀，再核对并从检查点恢复配置，继续回放后缀；COMMIT已持久而检查点尚未写入时，从完整前缀确定配置并补齐。旧格式无检查点可按完整日志验证后升级；现有损坏检查点不会被当成缺省配置忽略。旧二进制遇到新事件会拒绝读取，不能直接降级。

这里没有丢弃前缀，也没有推进base或应用游标，因此节点身份、请求去重、分组分配历史均保留。它是配置恢复检查点，**不是完整状态机InstallSnapshot**；SQL元数据快照安装、物理基线快照、日志前缀压缩仍未开放。

r34 验证：
- `validation/strict_v8_r34.log`：仅指定临时容器内七实例安装、正常停启通过；六个已接纳控制副本达到115/115，身份不变、VACU开启、未决prepared事务为0。
- `validation/control_config_checkpoint_r34_unit.log`：实际检查点提交函数与真实RDL的组合测试通过，覆盖JOINT恢复、FINAL截断/不同任期重提、来源不匹配拒绝、文件同步失败、同步完成后进程退出/答复丢失、轮换后目录同步失败。未证明真实断电。
- `validation/rdl_config_r34_regression.log`：物理日志既有写入、恢复、锁和I/O故障回归通过。
- `validation/control_config_restart_r34.log`及容器`evidence/control-config-restart-r34/`：node2已有检查点的正常重启、immediate停机后重启通过。仅在停止的测试数据目录内破坏检查点一个字节；启动后为identity_unavailable、成员状态NULL，未取得leader身份，原损坏文件未被自动改写。撤销注入时仅恢复故障前保存的同一文件原字节并同步，之后正常恢复；该撤销不代表任意历史损坏都可自动修复。
- `validation/r34_membership_regressions.log`中4项先通过；成员日志变更夹具漏提取新检查点函数导致编译失败，属于夹具缺依赖。补上实际函数后`validation/r34_membership_journal_mutations_resume.log`通过，没有重复前4项无相关变化的测试。

r35 继续修复落后成员无法接受新leader的路径：如果本地配置或节点身份账本尚未包含新leader，旧的hello/成员检查会一直拒绝复制。新增受同一创世证书约束的完整已提交控制前缀交换，核对本地全部已提交字节，完整重放成员及身份历史，并要求源在证明的已提交配置中仍为ACTIVE投票者、尾部属于当前任期。临时会话许可只允许该前缀内完全一致的控制条目和心跳；不直接安装SQL状态、改peers、推进投票配置或允许数据组RPC。身份在本地独立提交后，才转为通常的同一incarnation认证。旧成员的陈旧前缀不能覆盖本地较新已提交历史。

前缀证据是正常可信节点之间的Raft追平依据，不是密码学多数派证书。仍采用共享postgres凭据，恶意凭据持有者冒充节点不在该认证模型内。当前限定为完整保留、base=0的控制日志；证据最大16MiB/65536条，超过上限拒绝。代码已接入真实发送/接收路径，`validation/control_prefix_r35_unit.log`通过真实RDL的来源、身份滞后、新成员成为leader、条目范围、错误任期/CRC、移除后及陈旧前缀拒绝测试。r35编译通过，真实RPC验证结果将继续追加。成员能力仍关闭；尚无真实JOINT/FINAL或业务迁移通过的结论。


r35实际RPC验证通过：`validation/strict_v8_r35.log`记录六个接纳副本118/118；`validation/control_prefix_rpc_r35.log`及容器`evidence/control-prefix-rpc-r35/result.json`记录真实导出、接收和同会话心跳。错误源/目标/任期/创世证书/CRC均返回拒绝；仅有前缀握手时投票RPC和数据组RPC返回0 0，连接重建后不能沿用原会话许可，重新验证后可正常心跳。该测试的投票配置仍是[1,2,3]，不能单独称作切换成员测试。

r36在上述运行路径和验证基础上限定开放控制组的串行成员协议，数据组能力仍为false，旧的单集合成员修改入口仍不可用。`validation/strict_v8_r36.log`记录七实例正常安装重启、六个接纳副本119/119。随后`validation/control_membership_r36.log`及容器`evidence/control-membership-r36/result.json`完成真实公开接口操作：learner49=120，promote JOINT=121，FINAL=122，移除JOINT=123，移除FINAL=124。全部在线副本配置、提交/应用和配置检查点一致；49在122后正常重启保留投票资格，在124后重启保持非投票身份。两个真实客户端并发重试同一promote请求得到同一记录；重用UUID更换目标返回23505；JOINT期间插入另一变更返回55000；follower上的已提交UUID重试返回原结果。全程没有手工修改peers/SQL成员元数据、关闭业务VACU或补造Raft条目。

这只是控制组加入/移除的真实验收，尚不是完整节点扩容、业务迁移、源清理和缩容验收。node49移出投票集后仍是ACTIVE节点身份并接收控制历史；这不等于节点退休或物理清理。继续用同一r36二进制验证leader自身移除、新成员成为leader、离线旧成员恢复；结果另行追加。当前仍不满足部署条件。

### r37：初始控制成员重新加入的实际缺陷与修复

真实测试先让 node3 离线，再加入 node49，提交移除 node3、当前 leader node1 和 node2；node49 当选后，旧 node3 通过已提交前缀接纳协议追平配置，并且不能以更高任期重新取得投票权。恢复原成员集时，首次失败发生在 node1 的 learner 提升：不可变初始身份证书没有包含地址登记，原来的 RNI_ADDRESS reducer 又只允许 STAGING 身份。

修复仅允许 ACTIVE 且历史 index/term 均为零的初始身份登记首次地址；重绑、身份不符和端点冲突仍被拒绝。正常提升操作自动生成绑定身份和端点的确定性子请求 UUID，通过真实控制日志提交 ADDRESS，并验证目标握手身份，再执行原有追平和 JOINT 检查。SQL 可重建投影采用相同限制。第一轮 SQL 安装脚本缺少禁止 Citus DDL 传播的会话设置，worker 安装被拒；这是测试安装夹具错误，保留原始输出，修正后逐节点安装匹配函数。没有直接补投影数据。

`test_node_identity_rdl.py` 已通过首次登记、冲突拒绝、重启恢复和重复请求检查；`upgrade_control_r37.py` 验证了在实际配置 voters=[49]、learners=[1] 下正常重启升级，未改回初始 voters。故障测试按原 UUID 续跑，完整结果以容器 evidence/control-membership-fault-r36/result.json 和 validation/control_membership_fault_r37_resume.log 为准，不据中间阶段宣称完成。

### r38：数据组初始接纳和应用事务接线（开发验证中）

新增独立 RDL INITIAL_CONTEXT 元数据，绑定已验证的空物理基线、控制分配和本地 incarnation。只可在没有日志历史的初始数据 journal 中首次保存，写入同步后才发布接纳状态；同值重试幂等，不允许替换，截断、快照及文件轮换均保留该凭据。恢复同时检查原基线文件、当前物理关系、RLI、控制分配和完整 RDL/ParWAL；丢失凭据但已有任期、投票或日志历史时拒绝恢复为新组。新增显式 `pg_raft_group_admit_initial(group_id)`，不会把地址登记或 SQL 成员表作为投票依据。数据组成员迁移能力仍未开放。

数据 SQL 应用改为独立自动提交的应用入口；应用游标只在对应 PG 提交日志持久化后发布，并校验组槽位代际。PREPARE/业务事务不再持有应用索引行锁。共享日志环约束未提交尾部，已提交但尚未应用的历史从完整 RDL 回读，避免业务事务等待自己的 SQL 应用。数据 leader 上报副本集改读已提交稳定配置，删除了“成员数组为空就上报全部 peers”的退化路径。上述接线仍须完成真实数据库及业务验证，不能视为完整迁移或正常扩缩容通过。

实际模块测试 `test_data_admission_context.py` 和扩充后的 `test_control_apply_wal_boundary.py` 已通过。覆盖不可变凭据、恢复、截断/快照/轮换、模拟同步错误、同步后退出及丢回复、数据应用事务回滚与槽位代际；模拟 I/O 和进程退出不等于真实断电。日志：validation/data_admission_context_r38.log、validation/data_apply_commit_r38.log。

r37 真实控制组故障链已通过全部 20 个阶段，最终配置恢复为 `[1,2,3]`。首次 r36 提升失败、SQL 投影限制失败和安装夹具失败均保留；续跑不更换原操作 UUID。最终移除 node49 期间出现 `57014` 客户端超时，同一 FINAL 请求重试得到已提交索引 153，而不是重新登记节点。控制组配置、日志提交/应用进度在六个已接纳节点收敛，VACU 设置保持 on、未决事务为零。该结论仅覆盖控制组，不代表数据组或业务迁移完成。对应记录：`validation/control_membership_fault_r37_resume.log`，容器 `evidence/control-membership-fault-r36/result.json`。

r38 模块回归还通过了独立 RDL 全套边界测试、实际成员日志追加/提交/截断路径、请求确认、配置检查点及旧成员前缀验证。日志在 `validation/rdl_r38_regression.log` 和容器 `evidence/r38-regressions/`。私有构建 `r38-build-final2.log` 成功，安装前已核对八个修改的源码/SQL/构建文件与工作区 SHA256 一致。

r38 多节点升级的首次 120 秒收敛检查失败（保留 `validation/upgrade_data_r38.log`、容器 `evidence/upgrade-data-r38/result.json` 和 `activity.json`）：控制组任期变化，提交仍在 154，存在未提交尾部；共识 tick 最高约 23 秒，超过配置的 3 秒选举超时。没有手工改 peers、成员或日志。随后协议自动选出 node1，在任期 134 提交 term barrier 157。只读续验 `upgrade_data_r38_resume.py` 确认六个节点均恢复为 157/157/157、相同稳定配置和身份，七节点 VACU 为 on、未决事务为零。首次超时仍是需要说明的时延边界，不能写成首次验收通过。运行资源仍是容器原有 2 CPU / 2 GiB，未调整其他环境。

### r39：实际数据组恢复失败、PREPARE 锁与后台停机

`data_initial_admission_r38.py` 在两个真实但仍受写栅栏保护的物理分片上完成初始接纳、同参数重试及 NOOP 提交；node2 首次正常重启恢复，node3 重启失败为 `hardstate_error`。不能把这个测试计为通过。证据保存在 `evidence/data-initial-admission-r38/`。追踪发现冻结检查在尚未恢复的数据组上先写 ParWAL、后因没有复制资格失败，后续只读事务提交又重复发射，持续扩大没有 RDL 描述符的物理尾部。

新增维护记录写入前的 readiness hook：没有完成接纳/恢复、非 leader 或被隔离的组不发射可延期的冻结检查记录；真正提案仍在 transition lock 内重新验证权限。它不代替业务 DATA/DTX 提交协议。恢复代码针对**从未提交任何成员变更、没有待定成员变更的初始单投票源**，在完整验证原始分配、基线、RLI、RDL 前缀及整个物理尾部唯一性后，将原字节补充为独立持久化的未提交描述符；重启/下一轮重新验证完整日志，再由正常选举及当前任期屏障提交。没有删尾部、改 SQL 游标或把物理字节直接算作多数派提交。该路径不适用于曾接纳 learner 或投票成员的多副本组，不能作为多副本缺失描述符的通用恢复证明。

恢复检查的关系锁改为 AccessShareLock，首次空物理副本准备仍使用 ShareRowExclusiveLock。实际 prepared 事务 `r39_data_restore_lock` 持有 RowExclusiveLock；旧版恢复在 ShareRowExclusiveLock 上等待并超时（`data-prepare-lock-r39-r2/blocked-activity.json` 可见持锁者为 prepared 事务）。同一 prepared 事务跨正常重启、一次为解除旧版停机死锁而执行的 immediate 进程停机以及修复版启动保留，原 XID 64436 未改变。修复版在不解决该 prepared 事务的情况下完成本地副本发现及数据组恢复。

旧版异步事务收尾 worker 的 SIGTERM 只设置主循环退出标记，不能中断 SQL 表锁等待，复现 fast stop 超过 60 秒；修改为数据库后端的 `die` 信号处理，并给该 worker 的 SQL 表锁等待设置不超过 1 秒的上限。未修改业务事务的 VACU 决议或最终提交点。正常停机失败、进程停机续做分别记录于 `upgrade-recovery-r39/result.json`、`resume.json`；不能把后者写成正常停机通过，也不是断电验证。第一次编译缺少 LockTimeout 声明，构建及安装均失败，补上 storage/proc.h 后 `r39-dispatch-build-r2.log` 成功；失败原件保留。

`upgrade-recovery-r39/install-resume-result.json` 的即时检查通过：两个数据组分别恢复为 20/20/20，已有 ParWAL 字节前缀逐条一致，prepared 事务仍在，七节点 VACU 均为 on。纯状态机测试 `test_initial_ingress_policy.py` 拒绝多成员、learner、待定配置、曾变更后回到单成员、控制组及非自投票/错误任期；这是原语测试，不替代多节点故障验收。

### r40：控制应用触发数据提案的重入问题（继续修复中）

r39 即时恢复检查后，控制组应用 primary 登记触发 fileset 交接；交接提交数据日志时，嵌套的数据应用占用了同一 SQL 事务唯一的 post-commit 游标槽。外层控制应用因此错误地把健康的控制组置为失败，后续身份检查返回 untrusted。`data_restart_prepare_r39.py` 在开始停启之前就因这一状态失败，不能记为正常停启或 COMMIT/ROLLBACK PREPARED 验证通过。首次证据在 `evidence/data-restart-prepare-r39/`。

修复将 SQL 应用调度限制为每个事务一个组，涵盖调用栈重入以及 PRE_COMMIT 再次进入；内层的独立日志追加/共识提交仍保留，数据应用交给下一次专用事务。实际 dispatcher 提取测试 `test_apply_dispatch_reentrancy.py` 已通过；多节点原日志恢复由 `upgrade_apply_r40.py` 验证，结果须以实际运行记录为准。业务副本迁移、源清理和节点缩容仍未完成验收，当前不满足部署条件。

## r41：诊断投影脱离提案事务、交接错误传播（验证中）

r40 的 240 秒收敛检查失败，原始结果和各节点日志保存在临时容器
`/work/scale-e2e-v8/evidence/upgrade-apply-r40/`。新增只读诊断
`later-diagnostic.json` 显示控制组仍有 apply 积压，节点 3 的数据组进入
`hardstate_error`。不能把 r39 的瞬时游标追平或 r40 的重入单测写成完整恢复验收。

本轮进一步修改：

- leader 单条和批量提案、成员请求确认不再 INSERT/UPDATE `partdist.raft_log`。
  日志确认仍要求独立 RDL、对应 ParWAL 验证及持久化、合法配置下的多数派与
  hardstate；SQL 诊断行的锁和事务结局不再处于该确认路径。
- 投影修复集中到独立 apply/维护入口，逐组有界扫描真实 RDL，覆盖 leader 和
  follower；移除了持有复制认领后运行投影 SQL、再等待网络回复的路径。
  投影允许暂时落后，不被当成投票、恢复或应用成功的证据。
- fileset 交接不再捕获 SPI 错误后清空错误并继续执行。异常交给控制应用的
  子事务回滚并保留游标重试，避免出现 `improper call to spi_printtup`。
  promoted 标记移动到捕获、MVCC 准备和必要交接成功之后。

这些变更正在专用容器编译和验证。真实业务迁移、目标重启可恢复性、源清理与
缩容仍未完成验收，尚不能部署。没有修改其他运行环境。

r41 运行验证补充：

- `upgrade-projection-r41/result.json`：六个已接纳控制副本持续 20 秒一致于
  index 189；数据组 102010、102011 均恢复为原始单成员 leader，commit/apply/last
  为 26；原 prepared 事务 `r39_data_restore_lock`（xid 64436）不变。
- `projection-lock-r41/result.json`：原三投票成员中的节点 3 正常停机，leader
  上的 `raft_log` 被另一会话持 ACCESS EXCLUSIVE 锁时，NOOP 190 用约 8.07 秒
  完成持久多数派提交。调用者 ROLLBACK 不删除这段历史；解锁及节点 3 重启后，
  六节点应用达到该位置，SQL 诊断投影最终自动补齐。该测试不含业务 DML。
- SQL 投影补齐偏慢。现有 maintenance 串行跑网络追平/路由/恢复，实际观察到
  单次 `pg_raft_catchup()` 占用几十秒，挤占本地 apply 调度。

## r42–r43：独立应用调度及可取消的数据恢复（验证中）

新增 `pg_raft apply` 后台进程，单独驱动有界 autocommit 应用/诊断投影。
Raft 现在至少占用三个后台 worker 槽位，此外还要为 Citus、事务和回放留容量。
`shardpgctl` 基础预检同时校验容量下限和实际唯一的 apply 进程，不能只看参数大于零。
CLI 63 项测试通过（其中新增应用进程缺失/重复与容量不足案例）。

r42 正常重启复现新失败：短超时的控制位置查询调用全组 `pg_raft_group_status()`，
连带恢复数据组。节点 3 在读取 `local_partition_for_shard(102011)` 时达到 3 秒
statement timeout，被旧的“一切 ERROR 均为持久化损坏”路径设为 hardstate_error。
失败日志保存在 `upgrade-apply-worker-r42/`，不能记作重启通过。

r43 修复中：取消、锁超时、死锁会撤回数据组 log-restored/membership-replayed
就绪状态并让其退回 follower，保留任期、投票与全部日志/提交/应用位置；重新
完整验证前不得投票或 ACK。真正 I/O、损坏或其他异常仍走原有 sticky fence，
不会被一次取消清除。控制位置查询仅查询控制组；完整数据恢复由独立维护事务
每次处理一个组，给 30 秒工作预算，SQL/关系锁等待仍有 200ms 上限。
完整数据恢复不再由短超时的日常 apply 查询反复触发。

另已把显式初始副本接纳接入 onboarding resume 的 SQL 源文件：原
placement_prepared 状态可用同一分片分配 UUID 续做，答复丢失记录 admission_unknown，
成功记录 placement_admitted。业务写入 fence 仍须等所需 follower、成员切换及
路由验证全部完成后解除。该 SQL 改动尚未安装验收。

r33–r41 的有界原始结果、构建日志和失败日志已导出至
`validation/evidence_r33_r41/`，`sha256.json` 标注来源、大小和哈希；不含口令或
PGDATA。专用容器仍保留原始完整文件。

### r43 验证结果与 r44 接纳接线

`upgrade-recovery-retry-r43/result.json` 已通过：六个控制副本收敛到
197，两个原始数据组恢复并持续满足 last=commit=apply；原 prepared 事务
`r39_data_restore_lock` 的 xid 64436 未改变。节点的任期观测可能暂时落后，
该检查并不证明所有节点在同一个时刻拥有相同任期。

`data-restart-prepare-r41/result.json` 实际在 r43 二进制上执行并通过：
原 RowExclusive prepared 锁跨正常重启保留，之后 ROLLBACK PREPARED 成功；
新建持锁事务跨重启后 COMMIT PREPARED 成功。另一个 ACCESS EXCLUSIVE
prepared 锁未解决时再次 fast stop 用约 3.67 秒完成，随后重启并回滚该事务。
最终未决事务为零，初始接纳同组重试仍返回 already_admitted。这里只使用持锁
事务，没有业务 DML，不能作为业务提交/迁移正确性的验收。

`onboarding-admission-r44/result.json` 已通过：在七节点安装更新后的
onboarding 函数后，使用原操作 UUID 经正常 `shardpg_onboarding_resume`
接纳 102010、102011、102012、102013，四个原分配 UUID、控制索引和原始
placement 均未改变；重复请求返回 awaiting_membership，VACU 设置保持 on。
独立连接的原生提交例外仅用于固定的扩展 SQL 定义安装，resume 仍使用 VACU。
业务写栅栏保留，requested_replicas 所要求的 follower 尚未准备，不能写成
整个表已可用或迁移已完成。新装扩展内嵌的 onboarding SQL 已同步更新。

r44 同时把共用的成员配置构造、确认身份和请求扫描接到数据组身份：ACK
显式包含组号，扫描禁止混入不同集群、组号或代际的配置。新增按组查询独立
RDL 请求历史的接口；控制组旧接口沿用同一实现。当前任期屏障、待定 FINAL
重发和最终自移除退主处理改为按实际组身份执行，未开放完整数据组成员变更
能力。共享状态机及实际 RDL 请求确认测试通过控制组和数据组案例。
最初测试夹具没有新增 group_id/代际接口以及数据 RDL 要求的本地 incarnation，
编译/创建 journal 失败，原日志保留，补齐后通过；这两项是夹具问题。
四个数据组共同重启的 r44 集成验证仍在执行，最终以结果文件为准。

### r44–r48 四组恢复与确认调度复测

r44 四组共同重启失败，证据为 `upgrade-group-membership-r44/`：两个节点的
数据组恢复及控制组追平互相拖延。r45 将已移除成员的退主记账改为先检查条件、
再尝试非阻塞取得组转换锁；任期/投票不变，投票和提案仍分别核验有效配置。
对应提取实际函数的测试通过，但 r45 集群结果仍失败，不能写成整体恢复已解决。

r46 让 follower 在独立日志、必要 ParWAL、硬状态的同步检查之后返回 ACK，
SQL 应用由独立 apply 事务推进；追平提示只查询当前组，避免查询所有数据组。
四个数据组均恢复，控制提交从 202 推到 213，但控制日志随后再次积压，
`upgrade-ack-dispatch-r46/result.json` 为失败。没有因此提高成员能力门禁。
完整首次失败日志及只读锁等待诊断保存在各自 evidence 目录。

r47 将控制身份恢复接入已有 `rdl_visit_committed`：仍打开、验证并重新同步
完整独立日志，逐条校验描述符和身份事件，在持有 manifest 锁的一次扫描前后
核验文件身份。取消的是每条记录重复的路径系统调用，没有使用共享内存替代
持久历史。真实文件身份恢复测试通过；r47 未单独安装，合入 r48 集成复测。

r48 修复路由登记的重试去重：以前 SQL partition_map 尚未应用时，同一数据任期
的上报反复追加日志；现在在转换锁内扫描独立 RDL，复用完全相同的路由请求。
未提交结果继续等待复制；等待后必须核对已提交索引处的实际操作和载荷，
防止合法截断后同一索引被其他内容占用时误报成功。该规则只适用于带任期的
路由报告，不作为业务事务去重或协议例外。文件级实际函数测试通过待定重试、
已提交重试、重启和索引复用拒绝；集群复测尚未完成，以独立结果文件为准。

r48 集群复测最终未达到稳定收敛：控制提交/应用停在 215，控制 leader 的
尾部稳定在 242，同一报告反复追加的问题已消失，但节点 2 的日志仍停在 209。
其余非投票副本先追平不能构成多数派证明。结果和锁等待记录保存在
`upgrade-routing-retry-r48/`，没有清空日志或人工补元数据。

r49 将每次打开日志的完整恢复改为 64 KiB 有界窗口读取，窗口仅在这一次
持有 manifest 的读取中存在，完成后释放，不保存跨请求的内存恢复权威。
记录序号、类型、长度、身份 CRC、提交边界及恢复后的文件/目录同步均保留。
实际 RDL 测试通过：502 条记录（含两个跨窗口大载荷）恢复共 9 次 pread；
EINTR、短读、EIO、EOF、窗口边界损坏和截断尾部仍分别重试或拒绝。
原独立日志写入/同步/目录同步/进程退出故障测试亦通过；没有真实断电测试。
集群 r49 正在验证，不能将文件级测试视为业务迁移证据。

r50 源码另外移除了 SQL 诊断投影尾部清理期间的共识转换锁。先读取并关闭
独立 RDL，再执行有界 SQL 清理；并发追加可能造成投影临时缺行，由既有循环
重建恢复。SQL 投影从不作为投票、ACK 或回放权威，因此不需要为这一诊断
视图阻塞共识。该改动待安装和锁竞争验证。

r49 集群验证已通过：六个控制副本 last=commit=apply=244，四个数据组亦全部
追平，所有七个节点 VACU=on，prepared=0，原控制变更请求历史仍能按 UUID
读取。r50 正常停启验证也通过，控制位置收敛到 246，四个数据组恢复。此处
的通过范围是共同重启、持久历史/配置恢复和追平，不是业务迁移、删除或缩容。

正在进行的数据 learner 邀请验证使用真实 102012 组，从节点 2 邀请已经承载
102011/102013 的节点 3，检查原请求 UUID 重试及源正常重启后的配置恢复。
尚未给目标创建或覆盖该分片，也未提升投票权。

### r50–r53：追加验收与新发现

r50 的真实数据组邀请测试已通过，组 102012、源节点 2、目标节点 3、
邀请 UUID `1f13642d-4939-4137-8236-6a084f3808bf`、CONFIG 索引 11。
源正常重启后 voters=[2]、learners=[3] 和配置检查点仍一致，重复请求返回
原索引，错误目标和事务块调用被拒绝。目标尚未被赋予投票权。

`follower-apply-lock-r50-r2/result.json` 通过：投票节点 2 离线，节点 1 的
SQL 应用被表锁阻塞时，独立日志仍确认并提交索引 251，应用停在 250；解锁、
调用方回滚及节点 2 重启后全部追平。首轮的 `%` SQL 参数格式化错误属于
夹具错误，`follower-apply-lock-r50/` 首次失败证据保留。

r51 接入数据组源端完整已提交前缀导出，绑定独立控制组分配、组代次、
当前源 leader 任期、目标和确切 learner 邀请。它导出 RDL 描述符和捕获的
ParWAL 字节，不代表完整 PG WAL 或目标物理基线。上限 16 MiB / 65536 项，
不接受已压缩前缀。文件级测试通过；首次编译的 errno/ereport 宏冲突已修复，
初始失败日志保留。

r51 共同重启失败：102012 的升主交接先写 ParWAL，后续复制报错，产生
RDL PLSN=5、physical=6 的尾记录。这个故障在 r50 邀请完成后的后续重启期间
出现，所以不能把当时邀请测试的通过解释为全部重启场景安全。
r52 按完整 RDL 历史证明原始投票权从未委托出去：仅增加不投票 learner 的
历史仍可将精确本地 ParWAL 尾部登记为未提交描述符；任意投票权过渡（包括
未提交 JOINT/FINAL）、曾换主后回到单节点、外来投票节点等都不允许此路径。
完整基线/RLI/ParWAL 校验及新任期提交仍然必需。这不是多投票者通用入口日志
方案，后者仍待完成。源组从原失败现场恢复到 19；r52 整体仍失败，因为节点 3
的两个已恢复数据组停留在 follower。只读诊断显示日志、接纳及配置已恢复，
无 no_local_shard 标志；没有人工触发选举以制造通过。首次诊断夹具缺头文件的
两次编译失败另记；gdb 附加被环境拒绝，未修改宿主 ptrace 配置。

r53 接入目标主动拉取的 `pg_raft_group_stage_learner`，经现有认证连接和
节点 incarnation 核对来源，验证控制分配及完整邀请前缀，先持久写 RLI STAGING，
再发布包含本地系统标识/组代次/副本 incarnation/源身份/请求的不可变接收记录。
重试要求旧已提交前缀包含在新鲜源证据中，不覆盖冲突或损坏文件。该步骤不
创建投票副本、物理数据或路由，也不允许源清理。真实接收/重启测试尚在执行。
文件级测试通过写入、fdatasync、目录 fsync、rename 错误，短写/EINTR、发布后
进程退出和同请求重试；不等同真实断电。新增对零长度 ParWAL 控制载荷的支持，
只接受描述符明确 nbytes=0，非空记录缺字节仍拒绝。

对应证据在专用容器 `/work/scale-e2e-v8/evidence/` 的
`upgrade-data-prefix-r51/`、`upgrade-source-ingress-r52/`、
`upgrade-learner-stage-r53/`，主机执行记录在 `validation/`。
当前仍没有业务副本迁移、源清理、完整扩缩容闭环的通过结论，仍不满足部署条件。


## r53–r57 后续实测与修复（继续执行中）

- r53 真实目标接收、正常重启、原邀请重试已通过。目标保持 RLI STAGING，未创建投票状态。
- r54 单分片空结构准备已通过，保留目标其它分片。首次失败是产品未限定 schema，已修复；r2 是测试将 JSON OID 字符串与整数比较导致的断言错误，创建本身成功。r3 用原请求续做，返回同一 OID，没有重建表。此时目标其它分片仍为空，不能作为已有业务数据迁移的证明。
- r55 把认证源的完整已提交 RDL 前缀导入目标独立日志，并逐条恢复/同步准确的 ParWAL 记录。目标表的 OID、relfilenode 在锁定后再次读取核对，导入原点写入 RDL 的不可变 INITIAL_CONTEXT。已有描述符必须逐字节一致，禁止覆盖/截断冲突历史。首次/重试/正常重启后重试均通过：组 102012，目标 OID 26300，RDL commit 23，ParWAL 1..9。目标没有 hardstate/seen，也不投票；这些结果不等于物理基线恢复或成员晋升。
- r55 完整停启的控制组与四个原有数据组均收敛。源/目标逐条比较了 ParWAL 的位置、原 PG LSN、rmid、info、flags、gxid 和字节。目标导入日志文件在重复调用及重启重试后哈希不变。
- r56 开始通过协调节点进行真实 VACU 业务验证，首次 SELECT 触发 COMMIT_DECIDED 后报决议投影冲突。证据显示源 ParWAL 12 已有 COMMIT_DECIDED（事务 28673、首分片 102012），SQL 投影未提交，保留 PREPARED `shardpg_fc_28673_102012_1`。未手工补索引、未手工 COMMIT/ROLLBACK PREPARED。
- r57 修复投影插入后的验证快照：SPI read_only=true 会复用调用入口的旧快照，无法保证看见刚插入的行；改为获取新 SPI 快照，同时保留决议各字段与持久 ParWAL 的完整一致性核对。正在通过原失败现场验证自动恢复及业务提交/回滚。
- 已实现定向 FULL/END 的已提交前缀解析，明确区分 Raft index、ParWAL PLSN 和 PG WAL LSN。只选择本次邀请之后、发给该目标的首个完整基线，未完整/未提交不能作为恢复许可。解析器测试通过；源端幂等基线准备和目标有限上界回放正在接通，尚未宣布通过。

新证据：专用容器 `/work/scale-e2e-v8/evidence/upgrade-learner-import-r55/`、
`data-learner-import-r55/`、`business-before-baseline-r56/`。
近期 r42–r54 的完整 JSON 与有界日志副本已归档至 `validation/evidence_r42_r54/`，包含哈希清单；原始证据仍保留在容器。
当前没有业务副本迁移、源清理和缩容闭环的通过结论，仍不满足部署条件。


## r57–r60：决议投影、基线恢复及 learner 接纳

r57 停启验证通过，事务 28673 留下的 PREPARED 分支由产品恢复自动收尾，全部节点 `pg_prepared_xacts=0`；没有手工提交、回滚或补决议行。随后业务读取暴露另一处时序问题：前台决议屏障尝试使用只允许独立应用进程运行的 apply 路径，并立即检查异步 `last_applied`，因正常延迟报索引未追平。r58 改为在已建立的当前任期共识屏障之后，按已提交 ParWAL 上界重建本事务所需的决议索引；不推进 Raft 应用游标，不赋予投票或日志确认。SQL 重建也增加完整决议冲突核对，不能用 ON CONFLICT 静默忽略不同决议。

r58 停启通过。业务复测的两个分片读取成功，实际 INSERT 被 `shardpg_onboarding_write_fence` 拦截。原表的 onboarding 仍为 awaiting_membership，因此这是未完成的产品阶段，不是应删除的测试障碍。写栅栏保持不变。需要先完成数据成员接纳/切换及 onboarding，再做已有业务数据的迁移验收。

r59 只完成基线组件测试，不计入业务迁移通过：组 102012、源节点 2、目标节点 3、原邀请 UUID 不变。源端 `pg_raft_group_prepare_learner_baseline` 首次发出目标为 3 的 FULL/END，再次调用由已提交 RDL 识别到同一完整基线，后续重复调用不重复发射。基线 ParWAL 36..39，对应 Raft index 52..55，两个位置不能混用。目标 `restore_learner_baseline` 导入精确字节、核对主堆/索引/TOAST 映射、完成有限上界回放，落盘 checkpoint=39；重复执行和正常重启后重试通过。目标其它分片的 OID、文件号和内容摘要未变。这些堆仍为空，读取恢复副本只用于明确限定的只读取证，未更改业务路由、成员或清理源。

r60 正在实现 `pg_raft_group_admit_learner`：把准确的导入原点、FULL/END、物理 checkpoint 和本地身份绑定为独立持久接纳记录，先写组历史、seen 与不投票 hardstate，最后转换 RLI ACTIVE，并从持久配置恢复为 learner。正常启动增加这一接纳来源的自动恢复校验；原始空 placement 的校验保持独立。接纳不等于晋升投票者，成员变更门禁仍未开放。首次编译因 PG 的 ereport 禁止直接读取 errno 而失败，已改为先保存 errno；r2 已编译通过，正在做实际集群停启及接纳测试，尚未给出通过结论。

证据目录新增：`upgrade-learner-baseline-r57/`、`business-before-baseline-r57/`、
`upgrade-decision-replay-r58/`、`business-before-baseline-r58/`、
`learner-baseline-component-r59/`、`upgrade-learner-admission-r60/`。
当前仍未完成数据组 JOINT/FINAL、业务写入与迁移、源清理及缩容闭环，不满足部署条件。

## r61：定位并修复重启选举停滞的锁获取竞态

r60 首次停启验证失败，证据保留在 `upgrade-learner-admission-r60/`。
节点 2 的组 102010/102012 日志、提交及应用已恢复，却没有选主；只读诊断
发现 topology monitor 等待组 102010 的私有会话 advisory lock，持有者为
`pg_partdist asynchronous commit`，且该进程已返回主循环等待。不是通过
人工 campaign、改 peers 或重建元数据解决。

PostgreSQL 的等待者可能在授予锁后、`LockAcquire` 返回前收到取消/超时。
此时 `LockErrorCleanup` 会记住已授予锁，而会话 advisory lock 不随事务回滚
释放；原调用方的 PG_FINALLY 尚未建立，导致锁留在长期后台进程。现将获取
本身包入异常处理，先完成 PG 等待队列清理，再释放本次新取得的锁；已持有的
外层重入锁不误释放。

`transition-cancel-r61/result.json` 是真实 PostgreSQL 锁测试，提取生产 helper
编译为只在专用容器临时数据库安装的测试函数。用两个测试连接和第三个观察
连接，确认等待后暂停等待进程，释放持有者，确认授予，再取消并恢复等待者。
旧代码遗留 1 把锁；新代码为 0，连接仍可用。排队时取消、正常双重获取/单次
释放保留外层锁也通过。测试不是 mock，不涉及业务元数据、投票或日志修改，
也不是断电验证。r60 首次只读诊断缺 RdpBaseline 头文件的编译失败属于夹具
错误，补齐后取证；失败日志保留。

新代码已进入 r61 隔离编译和共同重启复测。数据 learner 接纳、JOINT/FINAL、
业务副本迁移及源清理/缩容仍需实际验收，不能把此竞态修复当作闭环完成。

r61 共同重启已通过：控制 commit/apply/tail=285，四个原始数据组均自动成为
其单节点配置的 leader 并收敛；全部七个节点 VACU=on、prepared=0。原控制
变更 UUID 的提交历史保持不变。没有手工选举或补日志。

r61 learner 首次接纳在独立 receipt、history/seen/hardstate 写入后，发布
RLI ACTIVE 时遇到并发文件锁，返回 55P03 与 outcome unknown。首次失败在
`data-learner-admission-r61/` 保留。`data-learner-admission-r61-r2/` 用原邀请
重试，通过接纳、重复调用、错误 UUID 拒绝和正常重启的自动恢复。RLI ACTIVE、
副本 incarnation=1、voters=[2]、learners=[3]、local_voter=false；接纳边界
Raft 58 / ParWAL 41。重启前后 receipt 哈希、RLI、目标其它分片身份及内容不变，
两个写栅栏仍在。该组尚无真实业务行，不能当作业务迁移验收。

r62 正在接入真实晋升前核验：源先发固定已提交前缀的认证 AppendEntries，
目标再校验接纳基线、逐条独立日志/ParWAL、配置、独立 SQL 应用位置和持久
物理回放 checkpoint。较慢远端核验不持有源转换锁，返回后重新核对源任期、
配置和前缀没有变化。新增核验 API 本身不授予投票权或清理权限。尚未开放
通用数据成员/迁移能力，JOINT/FINAL 的数据组接线与测试仍在进行。

r62 安装后的共同重启通过，包含已接纳 learner 的自动发现与原 receipt 校验。
真实源端核验首次失败：远端参数在函数实参被推断为 bigint 后，JSON 文本比较
未显式转为 text（42883）。`data-learner-readiness-r62/` 保留失败及两端日志。
直接调用目标核验端点确认实际恢复条件成立：term 18、Raft 62、ParWAL 43、
配置 11/7、voters=[2]、learners=[3]，物理基线和 checkpoint 一致。这个直接
诊断不等同认证源到目标完整核验通过，更不等同晋升。
r63 修复参数比较，并透传目标 SQLSTATE/主要原因/恢复提示；正在安装复测。

r63 共同停启与认证源端 learner 核验已通过。固定边界 term 19、Raft 64，
重复核验、事务块拒绝、错误目标/错误任期拒绝均有实测。目标仍是不投票 learner，
原 receipt 未变，业务使用 VACU、未决事务为 0。实际全前缀核验的一次耗时约
27 秒，当前 30 秒远端预算存在性能边界；不能把该小前缀结果推广为任意大小。

r64 已接入显式数据 `pg_raft_group_promote_learner` / `remove_voter` /
`finalize`，复用独立 RDL 中请求 UUID、JOINT 双多数派、FINAL、并发变更拒绝、
未提交配置恢复和配置检查点机制。数据晋升必须重新完成 r63 的真实核验，
然后在源转换锁下再次比较任期、配置、提交前缀和目标节点 incarnation；不使用
诊断返回值直接赋票。已存在的未提交请求按同 UUID 续做，不重复追加。代码
已编译，正准备实际多节点变更与 JOINT/FINAL 重启验证。旧的一步式变更与
完整迁移能力仍未开放：新阶段不清理副本、不修改业务路由，也不代表多投票者
入口日志、源退休/删除或完整迁移故障安全已经通过。首次测试尚未开始。

r55–r61 的 162 份结果/有界日志（2,409,502 字节）已归档到
`validation/evidence_r55_r61/`，含 SHA256 清单；没有复制 PGDATA 或凭据。

r64 的正常共同重启验收未通过。源节点 2 的数据组 102012 在升主 fileset
交接发生锁/语句超时后隔离；目标仍是不投票 learner。r65 新增首个隔离调用点
日志，保留并再次观察同一目录恢复失败（`restore_persistent_log_under_lock`）。
实际离线历史确认：Raft 66、67（term 20）都引用同一 ParWAL 45，完整描述符
及字节相同，均已提交；原因是本地 `last_data_plsn` 在第一次提交后超时而未更新，
重试再次 append。不是多数派不足，也不能删除已提交 67 来修现场。
证据：容器 `evidence/upgrade-data-membership-r64/`、
`evidence/upgrade-data-membership-r65/` 和 `evidence/r64-offline-failure-files/`
（持久文件 SHA256、解码历史）。r65 同样失败；尚未开始真实数据组 JOINT 测试。

r66 修改追加路径：持转换锁从完整独立 RDL 查找相同 ParWAL 命令，逐项比较
JSON 内容及完整字节，复用原日志位置；缺口和冲突不能追加。批量命中历史位置
或遇到交错日志时改走普通逐条复制，避免批协议把不同索引/任期拼成连续新批。
恢复保留历史相邻重复引用，但只有每条描述符的完整物理头/正文均匹配同一
实际记录才可接纳；物理 inventory 仍要求 1..PLSN 唯一完整，不能降低提交位置、
改写 Raft 历史、删除记录或跳过物理验证。r66 编译与原失败目录恢复验证进行中；
仍未宣称正常扩迁缩闭环或部署条件成立。

r66 编译、共同重启和原失败目录恢复已通过，所有原数据组重新获得合法 leader。
`parwal-dedup-r66` 首次验证在测试解析器误用 RDL 版本字段偏移 4（正确为 8）
时失败，尚未执行提案；修复夹具后的 `parwal-dedup-r66-r2` 已通过：12 次并发
重试、普通 ROLLBACK、PREPARE 后 COMMIT/ROLLBACK PREPARED 均复用原 index 66，
调用前后 last=commit=apply=70，无新增重复；正常停止/启动后 term 22/index 71
恢复，再重试仍返回 66，原 1..67 的条目内容全部保留。三节点 VACU 开启且
未决事务为 0。此次 PREPARE 是管理提案去重回归，不等同完整业务事务故障验收。
数据组真实 JOINT/FINAL、配置重启与自身移除测试 `data-membership-r66` 已启动。


r66 数据成员组件验收已完成（`data-membership-r66-r2`）：learner 3 经 JOINT 73、
FINAL 74 成为投票者；再经 JOINT 75、FINAL 76 移除原主 2，新主 3 在任期 23
完成真实接管，三个节点的路由/Citus 放置均转为 3。JOINT、稳定配置与原主重启，
并发变更拒绝和原请求 UUID 重试均保留证据。初测 `data-membership-r66` 因夹具
未捕获暂态 55P03 中止，r2 使用原 UUID 续做，没有重新发起或手工改成员。
但该表仍无业务行且写栅栏保留，因此只属于成员协议组件验证。

更严格的 `data-membership-post-restart-r66` 暴露产品恢复缺陷：新主 3 重启后虽
恢复配置 76 并当选任期 24，却无法通过升主前置，路由仍停在任期 23。回放槽的
promoted 从文件恢复，而 promoted_clean 是易失位；原函数因此要求已升主槽重放，
又被回放层拒绝。先前 r2 的重启断言只检查配置与日志位置，覆盖不足，现明确保留
后续失败，不把 r2 当成完整可用性验收。源副本保留，未清理或缩容。

r67 正在修复：数据任期屏障记录本机身份，升主重新核对独立 RDL、成员历史、
物理 ParWAL、基线与持久回放检查点，证明检查点之后每条记录的本机来源。
旧格式仅允许历史上该位置唯一投票者为本机的区间；不能用当前单成员配置倒推
过去的所有记录。此核验不修改回放位置、投票成员或清理权限。检查点实现同时
改为检查文件/目录同步失败，核对完整长度、CRC 与文件类型；损坏不再按游标 0
继续。真实 checkpoint C 代码的 POSIX 错误注入测试已通过（PG 分配/错误接口用
测试适配层），不是完整数据库故障或真实断电验证。隔离编译/重启正在进行。


r67 编译和检查点 I/O 组件测试通过。首次升级脚本在安装 SQL 前因 psycopg2 将
函数体中的 `%` 当成参数占位符报 IndexError；二进制安装与七节点启动已完成，
没有产品 SQL 执行失败。修正后的 `upgrade-local-origin-r67-r2` 只补装函数并重启
新主，已通过两次真实恢复：任期 26、27 的新主、三个节点路由和 commit/apply
全部收敛。正向物理/本机来源证明成立；错误 OID、错误 PLSN、移除源节点的证明
均返回 false。原 JOINT/FINAL UUID 查询保持 final_committed，所有节点 VACU=on、
prepared=0。全量历史核验一次约 12 秒，恢复仍有暂态锁超时，不属于性能验收。

r68 修复 FINAL 后旧成员失去接收路径的问题：从完整已提交配置历史重建独立的
投递集合，live commit 后累积到共享缓存；后台继续送达旧副本，但投票/多数派
仍只由有效配置决定，地址簿不授予数据组接收资格。未提交后被截断的 learner
邀请不进入持久投递历史。实际生产投递谓词测试已通过（PG 状态接口适配），
真实集群正在验证已移除源节点追平以及两端重启。该缓存没有替代退休协议，
源物理副本尚未清理；未来若压缩独立日志，必须将投递历史纳入受验证的快照。

r62–r66 的 171 份结果及有界日志（3,739,927 字节）已归档至
`validation/evidence_r62_r66/`，含 SHA256 清单。原始持久文件仅保留在临时容器
的失败证据目录，没有把 PGDATA 或凭据复制到工作区。


r68 实际验收通过（`upgrade-removed-delivery-r68`）：原源 2 在仍为非投票成员的
条件下追至 89/89/89，与新主 3 任期 28 对齐；随后停两端、先启动新主再启动源，
继续自动收敛，原已提交条目逐条 term/内容 SHA256 保留。不是手工补配置、补日志
或人工清理。原源仍保有物理副本，不能据此宣称清理闭环完成。

r69 正在优化完整物理核验：此前对每条描述符重新打开并扫描整个独立日志，且恢复
前半段再逐条做一遍物理核验，造成重复全量读取和取消。改为最多 32 条/约 1 MiB
有界复制，先释放 RDL 句柄，再逐条核对原始物理字节并同步，末尾仍扫描全部物理
inventory；恢复的成员/描述符顺序检查与完整物理检查均成功后才发布状态。没有
缓存“持久化成功”来跳过校验。首次组件测试的 PG 异常宏适配错误已记录，属于
测试夹具编译失败；修正后正在编译与真实目录验证。


r69 真实七节点恢复验收通过（`upgrade-bounded-verification-r69`）：迁移后数据组
102012 的新主 3、非投票源 2、三个节点路由在任期 30 收敛，原已提交前缀哈希
保持不变；四组完整来源/物理核验均为 true，耗时约 3.8–5.1 秒。所有节点
VACU=on、prepared=0。这仍不是完整业务迁移/清理/缩容验收。

r70 实现中：同一独立 RDL 增加非投票的本地捕获事件（完整描述符、原始字节、
本地 OID、已提交的本地 leader epoch 和日志锚点）。事件先同步，再进入 ParWAL
写入；恢复须核对身份、完整配置历史、epoch 与原始字节，然后纳入未提交描述符。
捕获/清除事件随 RDL checkpoint 保留；快照不能越过待处理捕获。生产路径接线
已写入代码，尚待编译和实际进程故障验收，不能据组件测试宣称已解决完整窗口。
实际 RDL 组件测试已覆盖相同请求、冲突请求、重开、checkpoint、截断保留、
同步失败后结果未知。另修复复制增量游标错误地从未提交日志尾恢复的问题；生产
游标函数测试已证明仅已提交 ParWAL 可抬高下界，重启后的未提交记录不能跳过
多数派等待。测试文件在 `pg-raft-src/test/test_local_ingress_journal.py` 和
`test_committed_replication_cursor.py`，日志保留在临时容器 evidence/r70-*。

r70 的真实恢复测试首先失败，已保留 `r70-ingress-first-failure` 和
`upgrade-local-capture-r70`：新调用路径使用了未初始化的 genesis 输出结构。
r71 在构造函数内部清零后，七节点原目录重启通过，保留的捕获事件由产品恢复
代码核验并转为普通未提交描述符，再按当前任期多数派推进；原已提交前缀未改。
四个数据组的完整物理/来源证明均通过。此处不是从临时 SQL 行重造历史。

`local-capture-fault-r71` 实际注入后端 SIGKILL，观察到 PLSN 93 的完整捕获已在
独立 RDL 中，而物理 checkpoint 仍为 92；自动重启后原 term/字节摘要一致，
物理记录补齐并按协议提交。随后注入捕获后、物理写前的 ENOSPC（53100），也
自动恢复。该脚本的最终基线续做曾失败，不能把整个 r71 脚本标为通过。
首次错误及原始 RDL、checkpoint、日志均保留；SIGKILL 不等于真实断电验证。

r72 修复该续做暴露的锁顺序反转：基线发射先取得复制认领位，再取 transition
锁，与后台追平相同，并在异常路径按相反顺序释放。此前一方持 transition 等
复制认领位，另一方持认领位等 transition，PostgreSQL 无法检测这个混合等待环。
`upgrade-local-capture-r72` 正常重启/已提交前缀核对通过；
`baseline-lock-retry-r72` 沿用同一邀请 UUID 续做成功，基线 PLSN 99..136 对应
Raft 143..180，重复请求返回同一已提交方案。未重复注入无关故障来覆盖首次失败。

新 learner 49 的数据组邀请（index 133）真实提交，但其 Citus 元数据此前为空，
`learner49-capture-r71` 的 storage 阶段失败。已将泛化的“query returned no rows”
改为明确的元数据缺失/不兼容诊断。r73 正在实现并验证固定元数据同步阶段：
用完整已提交 RDL 查询节点身份、验证稳定控制成员及目标应用位置，再独立执行
固定 Citus 协调地址/节点登记/元数据同步。原生 Citus 提交仅限这三项元数据动作，
禁止嵌入业务事务；参考表激活可能复制业务数据，当前明确拒绝。持久阶段记录和
新连接读回区分未知回复与真实提交；这些不是完整 add-node 产品闭环的通过结论。

r73 已通过真实控制加入 `control-join49-r73`：节点 49 的 learner/JOINT/FINAL
索引为 368/369/370，重启后仍为投票成员。`metadata-guard-r73` 在真实 PG 中
验证业务事务、表达式、包装调用、多语句和错误入口被拒绝；第一次读取 Citus
partkey 使用 pg_node_tree 转换失败，改用 Citus 官方 column_to_column_name
后通过，保留首次 SQL 错误。`metadata-sync-r73` 首次及重复同步均通过；1/2/3/49
的节点列表和分片元数据相同，VACU=on、prepared=0，管理日志确认至 citus_registered。
此阶段尚未包含控制地址登记到 node_map 的完整产品投影及全 add-node 编排。

`learner49-import-r73` 成功创建本地 OID 18138 的空副本，但在导入描述符 67
时报错。原因是旧历史中索引 66、67 是同一 PLSN 45 的精确别名；导入旧代码
要求每个 Raft 描述符都使 PLSN 加一，而已修复的完整恢复校验允许精确别名。
r74 删除重复且不一致的导入循环，统一走完整 RDL/物理逐字节核验和 inventory。
历史 Raft 索引与字节不修改，物理记录必须唯一且连续；同 PLSN 不同内容仍拒绝。
首次失败现场和部分导入文件保留，正在重启及同邀请 UUID 续做验证。

r69–r72 的 112 份结果和有界日志已归档到 `validation/evidence_r69_r72/`，
SHA256 全部核对通过（3,264,332 字节）；没有复制凭据或整套 PGDATA。

r74 导入续做通过：沿用邀请 0f7a84cf-6786-4cec-9673-0811f28f5179，从已保留的
部分导入文件恢复，节点 49 导入到 Raft 194 / ParWAL 148，基线仍是
PLSN 99..136（Raft 143..180）；随后物理 restore 成功。
`metadata-projection-r74` 也通过，新增产品函数从已提交 RDL 取地址、再核验
目标实际 PostgreSQL 身份，最后重建 Citus 元数据参与者的 node_map 投影；
重复调用不重建已有副本，也不授予任何投票权。

`learner49-admission-r74` 的首次接纳和相同请求重试成功，RLI 为 ACTIVE、
仍是非投票 learner；随后正常停止/启动时，日志/配置恢复但应用位置在验收
180 秒内未追平，脚本记录失败。已确认旧描述符离开共享 ring 后，每个旧索引
单独读持久日志并提交一笔投影事务，批量应用只覆盖 ring 内历史。
r75 正在把 ring 外数据组描述符也按最多 32 条从独立 RDL 读取；仍保留 DTX
记录的逐条顺序和 SQL 提交后的应用游标发布，未以提高 last_applied 代替恢复。
另修复 Citus 放置桥接仅按端口匹配的问题，改为同时匹配节点地址和端口；
不同机器常用同一 PostgreSQL 端口，不能把它们当成同一目标。两项待编译/验证。

r75 七节点正常恢复通过，数据组 102012 在 2/3/49 上最终为 196/196/196，
节点 49 自动恢复为非投票 learner。`route-endpoint-sql-r75` 将生产 UPDATE
原样抽出，在真实 PG 临时表内验证同端口不同地址、反向地址、停用节点、
未知地址、多放置及重复执行；通过，但这不是跨机器迁移网络验证。

`learner49-membership-r75` 已实际提交 JOINT 197 / FINAL 198，并完成重复请求
核对和节点 49 停启；首次脚本在恢复状态查询的暂态 55P03 上直接退出，属于
验收轮询缺少重试。`learner49-membership-r75-r2` 未重做变更或再次重启，继续
同一次现场观察后通过：三个保留副本均恢复配置 [3,49]，节点 2 仍非投票，
原基线文件 SHA256 不变，所有检查节点 VACU=on、prepared=0。

同时真实观察到路由仍是 primary=3、secondary=[]、term=37；同任期成员变化
没有更新旧的主路由报告。这一缺口尚未闭合。r76 正在实现带组 generation、
配置 index/term 的路由阶段、同配置冲突拒绝、旧配置/旧任期报告的单调应用，
以及基于独立控制 RDL 的相同请求重试。代码尚未完成隔离验收，不能清理源副本。

r73–r74 的 61 份结果与有界日志（1,812,240 字节）已导出至
`validation/evidence_r73_r74/`，保留首次导入失败及恢复超时，未包含整套 PGDATA。

r76 已实现版本化副本路由：generation、配置 index/term 与主任期共同约束投影，
同版本冲突拒绝，旧版本/旧任期不回退；未知回复按独立 RDL 的原始字节去重，
过时待定请求先确认其真实提交/应用，再记录 superseded 并处理当前配置。
`replica-route-apply-r76`（真实 PG 临时表执行生产函数）和
`r76-test_routing_report.log`（生产去重代码+真实 RDL）通过。
同时修正尚未安装的扩展 SQL 尾部误拼入 Makefile 的编辑错误；没有用该错误版本
初始化数据库。上述组件结果不等于真实路由发布验收通过。

`upgrade-local-capture-r76` 的真实停启恢复失败，保留完整日志和各轮状态：
102012 的节点 49 当选 term 38，控制 PRIMARY 日志 388 已提交，但节点 49 的
控制应用反复在文件号交接时超时。交接 ParWAL 已独立持久，SQL 回滚后下一轮
又生成交接记录；3 秒应用期限还短于单个 5 秒复制 RPC，不能保证阶段收敛。
源副本没有清理，成员 FINAL 198 未更改。

r77 已接入当前 leader epoch 内的最后一条 FILESET_UPDATE 精确 RDL 校验：
仅相同文件集且已提交时复用；未决日志尾/捕获事件须等原请求完成；旧任期、
其他身份及后续不同文件集不能证明交接。纯文件号交接的回复未知不再误报成页面
截断分叉；异常仍传播，读闸门保持关闭。专用应用连接保留 200ms 锁等待界限，
语句期限改为 30 秒，避免在正常复制期限之前固定取消；没有放松共识确认条件。
`r77-test_handover_retry.log` 已通过生产查找函数+真实 RDL 的提交/未知、重开、
checkpoint、截断、身份/任期和最后文件集测试。首次组件夹具遗漏被抽取函数的
依赖而编译失败，单独记在 `r77-handover-component-first-failure.txt`。
两库编译通过，正在相同七节点目录执行真实恢复验证，尚未记录通过结论。


r77 七节点真实恢复与已提交前缀逐条哈希核对通过（upgrade-local-capture-r77）。
实际观察到节点 49 term39 的 FILESET_UPDATE 237 独立提交后，首次控制应用
因复制认领超时回滚；下一次自动重试复用同一已提交交接，完成升主，没有再追加。
replica-route-live-r77 首次发布和重复调用通过；1/2/3/49 的版本化副本路由及
Citus 主放置一致，持久请求 applied=true，VACU=on、prepared=0。
这仍不是业务副本迁移或源清理验收。r78 开始增加切换后的全投票副本物理核验，
重用 learner 的真实基线、ParWAL、RDL、回放检查点检查，保留角色差异约束。


r78 正常停启和已提交前缀核对通过（upgrade-voter-proof-r78），但
voting-replicas-r78 全投票副本核验失败：节点 3 先因物理回放 48<187 被拒，
实际追到 187 后仍因 locmap 验证失败。voter-mapping-diagnostic-r78 证明
基线仍为 36..39，而合法交接已将远端文件号从初始源 2 改为当前 leader 49；
旧恢复检查把可变 locmap 错误地要求为最初基线文件号。不是实际页面丢失的证据，
也不能忽略这一检查后清理源。

r79 改为从身份绑定的已提交 RDL 提取持久回放检查点时的 FILESET_UPDATE，
再严格比对当前远端/本地文件映射、原始基线、OID/relfilenode 和检查点；
更换基线仍须新的受控协议。新增投票副本核验保留角色/配置/任期/日志固定边界。
对完整已提交历史的核验移出长时间 transition 锁，结尾加锁重查全部边界；
合法冲突截断不能改变已经固定的 committed 前缀。源端删除一次重复全量物理
核验，未缓存或放松任何持久证据。已提交 PLSN 改从独立 RDL 读取，避免物理
条目离开共享 ring 后错误返回 0。上述改动正在组件和真实集群中验证。


r79 组件 mapping_history 首次夹具在同目录创建同组第二个 journal，被文件身份
门禁拒绝；改为独立临时子目录后通过，首次失败日志保留。data_prefix、原基线
选择、committed replication cursor、handover retry 回归均通过。
真实升级重启失败并触发节点 3/49 的进程段错误：新映射校验在组槽位发布之前
调用了要求 ctx.log 非空的普通 journal 打开器。已停止本轮七个测试节点，
保留 upgrade-mapping-history-r79 和 r79-crash-stop 的故障证据。
r80 将该恢复前校验改成直接用持久 RLI 绑定文件，最低提交位置来自原始导入
收据；已有槽位时额外约束其 commit。它不创建组或清零任何历史，仍先验证后
发布。修复待真实重启验证，不能将这次崩溃写成正常恢复通过。


r80 编译及 pre-slot 映射组件回归通过：抽取真实恢复 helper，以真实 RDL 测试
尚无槽位的 NULL ctx.log、已有槽位、导入/当前 commit 下界、错误身份及锁释放；
仅 PostgreSQL 锁设施使用桩，真实进程恢复另测。
upgrade-preslot-mapping-r80 已通过：同一失败目录重新恢复，2/3/49 数据组均为
241/241/241，FINAL 198 和所有此前已提交字节不变，控制组稳定恢复，VACU=on、
prepared=0。节点 49 上次 fast stop 超时后使用 immediate stop，属于进程恢复，
不是真实断电测试。voting-replicas-r80 全投票副本物理核验正在执行。


voting-replicas-r80 的两次全投票副本物理核验均通过（Raft 241 / ParWAL 188）；
角色负例和事务内调用被拒。后续路由复核被测试客户端 60 秒期限取消，首次
超时保留。voting-replicas-r80-r2 沿用原请求继续路由复核成功，没有重做成员
变更或复制；原物理核验不重复。总体投票副本核验与未知路由回复续做通过，
仍没有业务迁移或源清理授权。

新增 onboarding_readiness.sql，将各分片要求的投票副本数量、全部物理恢复
证明、全体元数据节点的版本化路由/Citus 放置、节点身份及未决事务一起核对。
这是激活前检查，尚未移除写入围栏；新 SQL 正在验证，完整激活/迁移仍未完成。


second-group-join-r80 已完成第二组 102013 的真实邀请 100、FULL/END 101..104
（PLSN 60..63）、物理恢复、RLI 接纳以及 JOINT 105 / FINAL 106；源 3/目标 49
均完成全投票副本核验。路由步骤失败，首次错误保留：初始放置恢复校验把 Citus
可能返回的不带 schema 的 shard_name 再交给调用者 search_path 解析；路由函数
使用固定 pg_catalog,partdist 路径，无法解析 public 的物理表。这是名称解析缺陷，
并不是该已接纳分片必须重新清空。r82 将名称验证改成逻辑表命名空间和解析后的
物理标识符匹配，并区分首次空堆检查与正常恢复的错误提示。待编译/真实复验。

r82 正常七节点停启、配置 198/106 和全部已提交 RDL 字节核对通过。
second-group-join-r82 复现原始放置 3 降为 follower 后缺少物理回放基线，
全投票副本核验拒绝；namespace 修复验证通过。首次失败保留，不能以当时
能够读取本地表或拥有完整 RDL 替代已追平证明。
r83 正在接入原始副本首次降级恢复：正常共识日志 OP_REBASE 固定恢复 UUID，
当前物理可恢复 leader 生成定向 FULL/END，目标保留原 RLI、任期/投票和所有
Raft/ParWAL 历史，通过真实物理重放恢复。独立 RDL 的原始请求禁止换 UUID
重复重建；尚未证明物理恢复时，leader 就绪及全投票副本核验继续拒绝。
新增实际 RDL 组件测试已通过请求未提交、合法截断、回复重试、UUID 冲突、
完整 FULL/END、重新打开及损坏请求检查。仍在编译/真实集群验证阶段。
同时将 replay_set_locmap 的发布放到本地 PG checkpoint 完成之后，避免在
checkpoint 未完成时将新映射暴露给回放恢复。此改动不是日志确认持久化方案
的替代，而是两个物理 redo 来源之间的顺序约束。

r83 两扩展编译、七节点恢复及配置/已提交前缀核对最终通过；期间控制组多次
切换任期，日志显示同步心跳耗时超过 1.5/3 秒选举期限，并有 durable_log 锁
等待。r83-control-diagnostic 保留活动查询和日志，不能因最终收敛声称负载下
可用性已解决。r84 将目标初始化与恢复后的只读状态检查分离：初始化取得的
AccessExclusiveLock 自身会 WAL-记录并分配本地 XID，不能让完成核验再套用
初始化的“未分配 XID”前置检查。只读状态端点不能初始化存储或生成基线。

r85 静态检查发现新恢复描述符还必须满足 SQL 投影/重复 AppendEntries 的 JSON
载荷契约；将 OP_REBASE 的规范载荷改为 JSON 对象，并在真实 RDL 组件测试中
增加实际编码输出的 JSON 解析/字节身份核对，通过且编译通过。该修正发生在
第一次真实 OP_REBASE 写入之前；没有遗留非 JSON 恢复条目需要手工补写。

upgrade-original-recovery-r84 在 360 秒收敛期限内失败；失败结果及日志保留。
数据组 102013 仍为 FINAL106/[3,49]，控制组反复选举，不能标成正常升级通过。
为分开容量/调度与物理协议验证，r85 仅在七个专用测试目录将选举期限调为
30000ms（此前 1500/3000ms，小于实际观察到的 10–15 秒 tick）。CPU、内存、
成员/持久化检查均不改变。同时测试的状态轮询复用各节点连接，仍为每次独立
autocommit，避免一次轮询反复建立十几个需要全量恢复检查的新 backend。
这不是默认配置的产品修复，也不证明负载下的可用性；相关边界仍待修复/验证。

upgrade-original-recovery-r85 已通过（仅说明 30s 选举期限的隔离集群正常恢复）：
全部已提交前缀逐条哈希不变，102012/102013 成员仍为 [3,49]、配置 198/106，
VACU=on、prepared=0。原始副本真实恢复测试正在执行，不能提前标成通过。
代码审查还确认现有物理接纳缺少完整跨节点 schema 指纹，仅有 OID/relfilenode
和 fileset(role,ord) 校验；正常空表夹具不会触发这一问题，非空业务迁移前必须
补齐列布局、索引定义/顺序、类型/排序规则等物理兼容验证。


original-replica-recovery-r85 失败证据已保留。真实 OP_REBASE 116 固定 UUID
497138fe-39ca-4481-ba50-2f59a1bf5866；事务内及错误目标负例正确拒绝。
首次 FULL 从 PLSN69 开始，CTRL_CLOG 87 未及时获得多数派；同 UUID 后续
重试又从 89 发射不完整 FULL，尚没有完整 END、目标恢复或清理授权。
r85-recovery-failed-status / r85-prefix-after-failure 保存两端状态和原始日志摘要。
数据组随后在同一任期 47 连续追加大量 OP_NOOP：DTX 恢复屏障仅查当前
commit 是否同任期，回复未知时不断添加新条目，而后台追平仍在消费旧前缀。
这是产品重试缺陷，不是测试夹具问题。

r86 将 DTX 屏障接到已使用独立 RDL 检查的 term-barrier 路径：选取同任期已有
待确认条目续做，先取得历史提交证明，再重建决议 SQL 索引；不改变 VACU
业务流程、不使用 SQL 行可见性计票，也不丢弃未知结果尾部。
RDL CRC 从逐字节 8 次位运算改成固定 IEEE 查表，保留所有字节、身份、CRC、
同步及目录校验，不缓存恢复结果、不改磁盘格式。实际旧实现对照组件通过
不同种子、错位地址、分段计算及大缓冲区；本机隔离 CPU 测量约 0.184/0.491s
（诊断值，不作为性能承诺）。编译、read-window、term-barrier、original recovery
plan、local-ingress、configuration checkpoint 组件通过。原失败目录七节点已
正常停止，正在升级并沿原 UUID 验证恢复；完整业务迁移仍未通过。


r86 真实重启期间继续观察到新增 NOOP，不能将 DTX 路径修复写成全部重试已解决。
日志将新增条目定位到 pg_raft_promote_prepare_ex 的 SQL 升主准备路径；它调用
通用 group_propose(OP_NOOP)，同样必须复用既有屏障。r87 将该入口也统一到
term-barrier，并在同步尾部确认时先发送已知落后成员缺失的有界前缀，避免
持续发送无法满足 prev_index 的请求而挤占后台追平。确认仍来自独立持久日志，
没有直接修改 match_index、成员或提交水位。正在编译和真实升级复验。
r75..r86 证据已导出 311 个文件、12,264,574 字节至 validation/evidence_r75_r86，
逐文件 SHA256 已列于 sha256.json；其中 r86 升级在导出时仍在运行，最终结果
需要另行保留，不能把该导出时点当成成功记录。


r86 升级最终超时失败：节点 49 的 last=287、commit=171；首次证据保留。
r87 不再重复追加同任期屏障，但发现此前积压恰好填满普通窗口：独立 RDL
last=298/term48、commit=171/term47，现任期49；因此新任期屏障也被普通
127 条上限拒绝，无法按 Raft 当前任期规则提交旧尾部。r87-full-ring 保留原始
RDL边界；明确取消该轮验证以修复，不记作通过或等待超时通过。

r88 增加唯一、严格的新任期 OP_NOOP 缓存准入例外：普通数据/配置继续受
窗口背压，同任期重试复用日志，只有 term 大于尾条目的屏障可越过缓存窗口。
RDL 仍先完整 fsync，再发布缓存；被挤出的缓存条目仍完整保留在 RDL，由
既有日志缺页读取和恢复路径读取，不截断未确认历史，也不直接前移 commit。
实际 RDL + 生产缓存函数组件验证了两个新任期跨窗、旧未提交条目字节仍在、
同任期/普通提案拒绝、同步失败后不发布以及重开未知结果；不代替真实多数派
验证。首次旧 membership 提取夹具漏了先前引入的 delivery 字段/函数而编译
失败，已仅补齐夹具，失败日志保留于 build-r88；build-r88-r2 回归与编译通过。
所有测试节点停机后完成增量编译；正在同一失败目录重启，未删除历史或手工
补元数据。端到端迁移、源清理及缩容仍未通过。


upgrade-original-recovery-r88 已通过：同一失败目录正常恢复，数据组 102013
在任期50写入唯一屏障299并实际获得多数派，随后交接记录300提交/应用；
两端 last/commit/applied 均为300。此前171之后未提交的日志没有被删除，
所有原先已提交描述符的逐条哈希不变。组102012成员仍[3,49]/FINAL198，
组102013仍[3,49]/FINAL106，控制组及路由收敛；VACU=on、prepared=0。
barrier-retry-live-r88 已通过：同一 leader 上连续三次真实 OP_NOOP 请求均获得
历史提交结果，独立 RDL 内 NOOP 条目集合没有增加、任期/成员不变。这同时
验证通用 SQL 升主入口的去重接线，不只是独立组件。原始副本恢复仍沿 r85
的 UUID 续做中，尚不能据此声称物理恢复或业务迁移通过。

r88 原始副本恢复未通过：CLOG 基线逐条同步确认超过 120s 语句期限，完整
END 尚未生成；原请求继续保留，不删除未确认日志，不重新初始化目标。
首次超时和取消记录保留于 original-replica-recovery-r88、r88-clog-timeout。
r89 将基线 CLOG/独立 PREPARED 记录改为最多八条一批确认：每条仍先经过
独立 LOCAL_INGRESS 持久捕获和 ParWAL 本地 fsync，批次及最后尾部都确认
成功后才允许发 END。没有后端全局延迟确认开关，异常不会影响下一事务。
同时修正 batch 提案对本地 ingress 已物化描述符的判断：已逐字节去重验证的
同任期连续条目可以批量发送；跨任期、不连续、别名和读取失败走原日志驱动
的逐条确认。已提交的完整连续批次可以返回历史结果，不生成新提案。

r89 新组件覆盖 CLOG 精确载荷、空洞、独立 2PC、部分尾批及第三批确认失败；
批次分派覆盖已有同任期日志、历史提交、跨任期/空洞/别名、部分/失败提交。
这些组件中的存储和网络是桩，只证明生产发射/分派逻辑，不代替集群持久化
或多数派验收。首次测试编译暴露混合缩进警告和测试日志桩丢弃参数的问题，
均已修正，初次失败保留于 build-r89；build-r89-r2 组件及两扩展编译通过。
独立 RDL、ingress 和 original recovery plan 的已有相关回归也通过。
七个专用测试节点正常停机后完成编译，未修改其他数据库环境。r89 同目录
重启及原 UUID 恢复正在运行；迁移、源清理、缩容闭环仍未通过。

r89 同目录重启已通过，原有已提交日志逐条哈希不变、两个数据组配置仍为
198/106 和 [3,49]，VACU=on、prepared=0。原始副本恢复随后未通过：源 49
转成 leader 后尚未完成物理追平便再次失去任期，后续原 UUID 请求均因源证据
不足而暂停；本轮还没有进入新的完整基线发射，不能声称批量优化已实测解决
超时。upgrade-original-recovery-r89 与 original-replica-recovery-r89 分开记账。

r89-source-readiness 和 promotion-guard-r90 的真实观测发现旧升主快路径仍有
缺口：原始节点 3 没有 replay slot，SQL follower 位点为 0，但独立 RDL 已提交
物理边界为 166，且已有不完整原始恢复请求；旧代码在 SQL 位点为 0 时直接
返回可服务。测试表仍保留写栅栏，本轮未以此状态运行或宣称业务迁移通过。
r90 将升主统一为当前任期屏障→独立 committed PLSN→持久身份/基线/物理
来源校验→必要回放→PG WAL/事务/发号收尾，去掉零 SQL 位点的放行依据。
已有原生副本也执行收尾；WAL 推进或事务/发号恢复失败须续做，不能仅警告
后发布路由。此修改不改变 VACU 的业务提交协议。

r90 实测又暴露身份核验与事务的耦合：升主屏障/关系锁分配本地 XID 后，
只读核验也触发首次 bootstrap 的“不能有 XID”检查。r91 保留首次初始化
的限制；已有副本继续核对不可变 RLI/初始基线/控制组分配，并核对关联目录
元组 xmin，拒绝使用当前事务自己尚未提交的身份、关系或分片目录修改。
单纯分配 XID 不再使完整的历史身份失效；这不是用 SQL 可见性替代独立日志。
代码已编译通过；同目录升级、未提交目录修改回滚负例以及原 UUID 恢复复验
正在进行。首次 r90 失败证据保留，尚不计作该恢复问题已经通过。

r91 同目录升级、promotion-guard-r91、recovery-catalog-xid-r91 均已通过。
原始节点缺少物理恢复证据时，升主不再返回可服务；已有副本分配本地 XID 后
仍可只读核验，当前事务更新 shard_identity（包括值不变的 UPDATE）会被拒绝，
回滚后恢复核验，首次初始化仍拒绝显式事务。原 UUID 的物理恢复仍未通过：
首轮基线超过 120s，随后出现任期变更、锁超时和源物理证据未追平。失败保存于
original-replica-recovery-r91/result.json 及各节点日志；不是测试夹具错误。

r92 修正满缓存窗口下的精确数据日志重传：先查找独立日志中的既有命令，
只有确实需要新索引才等待容量；批次已有部分追加时先复制该前缀，不在拥有
复制认领位时等待自己才能推动的 commit。新提案仍执行锁内容量检查。
新增满窗口回归先在原实现失败（full-batch-retry-r92-before），修改后通过
（full-batch-retry-r92-after）；此项是生产函数提取组件，不等于真实多数派验证。

r93 针对实测接收 8 条耗时 7—13s、心跳也等待日志锁的问题，增加独立 RDL
加锁范围遍历，并接入 follower 前缀校验、leader 精确命令去重。每次打开仍
完整验证身份、CRC、事件顺序并同步文件与目录；逐条描述符验证仍保留，
只把相同文件的 inode/路径检查从每条一次改为遍历前后各一次。没有持久内存
缓存，没有减少必要刷盘，也没有把 pending 记录当作 committed。实际 RDL
组件覆盖提交边界、未提交尾巴、精确内容、边界、回调失败、合法截断、检查点
和扫描期间文件被替换后的拒绝；原有窗口读取/CRC 回归及批次重传组件通过。
隔离集群正常停机编译中，尚未计作基线超时已解决。

upgrade-original-recovery-r93 已通过，同目录保留的已提交描述符哈希不变，
控制组和数据组配置恢复，VACU=on，prepared=0。原始副本基线复验仍发生
120s 超时；现场 r93-baseline-active 记录了完整请求期间的 advisory 锁等待，
接收批次仍有约 6.6s 耗时。不能将范围遍历优化计为迁移验收完成。

r94 在两个基线准备入口完成授权检查后，释放成员状态转换锁再获取物理表
排他锁/发送基线；复制认领位仍由请求持有。每个本地持久捕获额外校验本次
基线发起时的 group、term、generation 和稳定 config_index；任期或成员变化
使发射中止，保留不完整日志，同 UUID 续做，没有 END/清理权限的捷径。
异常路径清除后端作用域。并把本地 ingress 恢复的逐条 inode 检查改为同样
的加锁范围遍历：完整重演配置、epoch、anchor、PLSN 和精确字节检查不变。
这些修改尚待编译/集群验证，不能视为成员切换期间的基线故障测试已通过。
r94 的隔离维护请求预算拟设为每语句 300s（之前 120s 失败证据保留），要分别
记录真实耗时和锁/恢复修复效果，不把增加测试期限当作性能或安全修复。

r94 编译和同目录升级已通过，原有已提交日志哈希、两个数据组配置、VACU=on
及 prepared=0 均保持。原 UUID 基线仍未通过：前两次真实发射分别约 93.78s、
184.82s 后因多数派不足暂停，随后等待物理追平。此次并非 120s 语句期限导致，
不能把延长维护预算计作修复。失败日志继续保留，未删除历史或清理源。

r95 将 follower 的一批 AppendEntries 改为持有一次完整的状态转换锁：首条
验证完整独立日志前缀，后续连续成功条目只在同一请求、同一锁内复用刚证实的
前缀。每条的 RDL 和精确 ParWAL 字节仍分别同步；最终重查控制身份后才推进
本批 commit 并答复。去掉这个入口无实际批量效果的延迟刷盘开关，避免它在
子事务异常后残留。后续 RPC 必须重新证明前缀，部分批次仍返回未确认。
新增批次生产分派组件覆盖锁范围、部分拒绝、NULL 尾项、末尾身份失效及重试
重新校验；已有任期串行化组件通过。它们使用 PG/内层边界桩，尚非真实集群
持久化验收。r95 编译、同目录升级、原 UUID 恢复及恢复后重启验证排队运行。

r95 编译和同目录升级通过。真实 follower 日志中的八条批次分别耗时约
4.0s、6.2s，均完成持久确认；原 UUID 的 FULL/END 首次提交成功：PLSN
310..347、Raft 512..549，仍绑定原 OP_REBASE116。该次发射约195.8s，随后
重新读取独立历史返回 baseline_committed。目标实际回放及回放后重启仍在
验证，不能把源端 END 提交视为迁移/清理/缩容闭环已经通过。

r96 针对重启恢复重复扫描 ParWAL 的问题增加有界批量物理核验：最多32条、
通常至多1MiB，单条较大记录单独处理。对已存在记录一次扫描逐一比较全部
头部及字节，重复历史别名也逐个核对；各涉及段文件和目录同步完成后才写
检查点。缺失或不完整尾部仍走原有逐条精确修复，不跳过缺口或改写冲突字节。
Raft 完整恢复接入新入口，并保留独立日志锁与物理检查之间的锁顺序。SQL
扩展升级尚未登记新入口时，完整执行旧逐条核验；不会跳过物理证明。
真实临时文件组件覆盖32条/别名、缺失/残缺/重复/内容冲突以及模拟段同步、
目录同步、检查点和close错误；通过。PG边界有桩，仍需数据库实测。真实
SQL核验、回滚、检查点写/文件同步/目录同步错误和原请求重试已编排，尚待
编译及同目录验证。没有修改用户现有运行环境。

r95 目标原副本实际恢复和同 UUID 再次恢复均成功（约97.2s、76.5s），基线
及持久检查点均为347。随后全投票集核验因目标物理证明RPC超时失败（约
78.7s，55000/outcome unknown）；没有把目标已可回放当作全成员证明成功。
为避免无代码变化地重复这个扫描瓶颈，向仅负责该测试的 Python 进程发送
SIGINT；首个产品超时与主动中止记录分别保存在 original-replica-recovery-r95
及 stop-repeated-readiness-r95。未停止数据库、未改数据文件或清理副本。

append-batch-live-r95 首次补充测试遗漏新连接的 peer_hello_v2，收到0 0，
属于测试夹具错误及正常身份拒绝；未改产品门禁。r95-r2 夹具补上真实公共
证书、节点身份握手并核对返回身份，再测试同一历史批次。首次记录保留。


### r96：物理核验与原副本重启验证通过

本轮保留 r95 首次握手遗漏的测试夹具失败；补齐真实 peer_hello_v2 后，历史 AppendEntries 批次重传、冲突拒绝、尾项 NULL 拒绝及 SQL ROLLBACK 后重试通过。r96 两个扩展实际编译通过；新的批量核验 API 在真实 RDL/ParWAL 上验证 32 条记录、别名与完整字节，并验证检查点写入、文件同步、目录同步模拟错误及原参数重试。该项不等于新共识条目的断电验证。

原副本恢复继续使用操作号 `497138fe-39ca-4481-ba50-2f59a1bf5866`；完整基线仍为 ParWAL 310..347 / Raft 512..549，未重新初始化、替换 RLI 或重建分片。重复恢复通过，全部投票副本物理核验通过。随后正常停止并启动七个测试节点，两组分别保留 FINAL 198 和 106，投票集均为 [3,49]；恢复后全部副本证明、相同恢复 UUID 重试以及两组路由更新和重复请求均通过，VACU 始终 on、prepared 为 0。`continue-r96-r2` 全阶段成功；这仍不是非空业务迁移或源清理验收。

### r97：表启用实现进行中，首次表级联查失败已保留

首次 `table-readiness-r97` 在嵌套远端调用中遇到 voting replica 3 超时，源日志说明完整物理 readiness RPC 超过固定 30 秒。该失败与 r96 已通过的独立检查分开记录。新增可配置的完整物理核验等待上限（默认 120 秒）不改变心跳和日志确认的等待期限，不取消物理或身份检查。

正在接入控制日志表启用授权、固定本地 CHECK 约束释放、与约束同一 PG 事务的完成记录及重复请求确认。通用控制提案不能直接提交 OP_TABLE_ACTIVATE；SQL 包装不关闭 VACU。跨节点 schema/索引与 TOAST 兼容性验证必须先成立，缺少相应实现时授权前拒绝，不能据空表测试解除业务写入限制。该新流程尚未完成实际验收，不具备部署条件。

### r97–r100：表启用、物理 schema 与诊断路径的实际进度

r97 的两个扩展编译和七节点升级已通过；组件夹具第一次遗漏生产路径的 `data_entry_size_matches_hex` 依赖，修正夹具后重测通过，未改变产品确认条件。首次表级联查超时及第二次重启后路由过期、远端错误被 Citus 包装成 P0001 的记录均保留。不能把这些失败写成表启用通过。

新增表启用协议已接入控制日志：固定 `OP_TABLE_ACTIVATE` 授权、精确请求重试、各节点授权投影、仅由验证过的 C 入口释放两种固定 CHECK 约束，约束修改与本地完成记录在同一 PG 事务中提交。通用控制提案不能提交此操作。此时尚未完成真实端到端启用验收，业务写入仍被保留的约束阻止。

新增不可变本地 `tuple_schema` 文件保存系统标识、关系 OID/文件定位器、本地 TOAST OID、列物理布局和 CRC；文件与父目录同步后才可用于恢复验证。旧副本升级先审计现有页面，遇到外来 TOAST 引用拒绝自动认可。物理 WAL redo 后按本地布局修正堆元组的 TOAST 关系引用，保留 value ID/长度；该操作也覆盖原生 redo 返回 BLK_DONE 的重试。源目标 SQL 检查比较列、索引物理序号、内置类型/排序规则及 PG 版本；暂不支持的 schema 形态有明确诊断。此项尚待非空 TOAST 数据迁移验证，不能由空表布局一致推断其完全正确。

r98 首次构建返回成功，但启动因缺少 `access/detoast.h` 而报未定义 `VARATT_EXTERNAL_GET_POINTER`；失败日志保留。补齐头文件，并把隐式函数声明作为编译错误。r98-r2 两扩展构建、安装、七节点启动通过；七份本地 schema 通过实际 API 创建和校验，配置 198/106、投票集 [3,49]、已提交 RDL 前缀以及 VACU=on/prepared=0 均保持。升级恢复测试通过。

r99 实际 schema 检查发现 PG16 已移除 `lc_collate` 配置项，改为读取 `pg_database` 的 locale/provider/version。随后两个数据组四份投票副本布局/索引/locale 相同且都具备 shard-XID evidence，schema readiness 和两组路由同步通过。但完整联查在诊断包装的 PL/pgSQL EXCEPTION 子事务处失败（25001），没有产生启用授权或解除约束。

r100 将诊断改为固定核验语句的独立本地连接，核对节点 incarnation/system ID/cluster UUID，保留底层 standalone 限制，返回原始 SQLSTATE/message/detail/hint；不执行调用者提供的 SQL，不修改 VACU 设置。连接丢失或超时明确返回 unknown，不能视为完成或回滚。编译、重启、真实联查以及约束原子回滚/未收回复/同请求重试测试正在继续。

截至该记录，尚未通过非空业务副本迁移、源清理及缩容闭环；全状态快照安装、可用的完整退休清理和更多故障验证仍待实现，不能部署。

r100 实际构建、七节点升级及表级完整 readiness 均通过（readiness 约235.6s，包含 schema 联查和两组路由同步）。固定诊断 RPC 对不存在的数据组返回明确 55000 结构化原因；通用 OP_TABLE_ACTIVATE 提案被拒绝。表启用授权已在控制日志 index 514 提交，所有相关节点投影确认。两个模拟事务错误（第一处约束修改后、完成记录写入后）均验证约束和记录一同回滚；真实 libpq 发出请求且故意不读取回复，由新连接确认已提交记录后断开旧连接，同请求重试成功。这是未收回复验证，不是断电测试。

高层 activate_table 首次失败于 PL/pgSQL `status` 变量与 node_map 列同名，已补全表别名。r101 原授权续做又暴露固定 Citus RPC 只接受单列结果，而嵌套路由命令返回两列；失败仍保留原授权 514 和 node49 的完成记录，没有重建表。r102 将内部路由 RPC 限定为 `SELECT detail FROM shardpg.sync_replica_route(literal)`；原始语句解析仅新增固定 detail 字段投影，仍拒绝表达式、过滤、别名、连接、子查询和多语句，并保留无前置写入/独立提交的检查。新增实际负向语句验证与原请求续做。

r102 同时补写本地 ABI 描述比较（字节序、Datum/long 大小、对齐、浮点格式等），并在对象删除钩子覆盖级联删除对物理副本的影响；索引 ALTER 和整库/整 schema REINDEX/CLUSTER 也不能绕过不可变物理布局保护。上述新增部分正在编译和隔离验证，尚未宣称通过。


## 续修：表启用完成及对象保护失败（r102–r104）

r102 二进制构建和七节点正常重启升级通过，历史 RDL 前缀、成员配置与 VACU 设置保持一致。r103 首次完整执行 `shardpg.activate_table('public.r29_witness_probe')` 并重复执行成功，始终使用原授权 index=514、operation=`a3787aeb-01c9-43d6-9702-afa1ff39639a`。当前投票副本移除写入栅栏并记录原子 PG 回执；已移除的 node2 副本仍保留栅栏。未重新生成授权，没有手工修改路由或元数据。

r100 已验证两处注入错误分别回滚栅栏删除和回执插入；另一次请求完成后客户端没有读取原回复，独立连接观察提交并同请求重试成功。这是回复丢失验证，不是真实断电。

r102 模式级保护测试首次失败：node3 的四种危险操作均被预期拒绝，node49 的 `DROP SCHEMA public CASCADE` 在对象删除钩子之前取得部分排他锁，与重放进程形成死锁（40P01）。事务已回滚，不能将该次失败算作保护通过。r104 将模式范围检查提前到 ProcessUtility，在级联遍历加锁前拒绝，仍保留底层对象删除钩子。正在复测。

证据位于容器 `evidence/activation-resume-r103`、`schema-guards-r102`、`upgrade-schema-guards-r102`；原失败保留。上述表仍为空，此时没有通过非空业务迁移、源清理或缩容验收。


## 续修：新业务连接的捕获身份初始化（r104–r106）

r104 的模式保护复测通过，两台 worker 的四类操作均返回明确 0A000，回滚后表 OID、filenode、tuple_schema 和既有启用回执一致。切换 102012 的 leader 至 node3 后，首次业务夹具因新记录尚未应用而提前失败；保留该失败，在 r104-r2 中对只读就绪证明有界重试，未重放任何业务写入。

r104-r2 的两个分片投票副本验证和路由协调通过，但业务尚未写入：第一条 `SELECT count(*) ...` 的 VACU 分支在 `CALL partdist.dtx_handoff()` 写 PREPARE 标记时报“no committed local leader epoch for capture”，协调者返回 participant prepare failed。独立 RDL 仍包含 node3 的 term=61 纪元记录 index=281，随后 ABORT 决议进入历史。这次是实际业务路径失败，不能计为业务验收通过。

根因在于身份账本是后端私有缓存，而新业务连接可能没有执行过 Raft 管理 SQL。捕获回调在 ParWAL 锁内依赖该缓存；后台进程恢复成功不等于新连接已加载凭据。r106 增加写入前的 prepare-capture rendezvous，在获取 ParWAL 锁之前从可信持久身份、RLI 和控制 RDL 加载本连接身份；DATA 排空、事务标记、决议和控制记录的本地追加入口均接入。捕获时的实时角色、成员配置、已提交纪元和独立 ingress 持久化检查仍保留，没有新增自票或绕过 VACU。正在编译及真实复测。

同时，成员验证/提升路径直接比较源目标物理 schema 与 ABI；VACU 内部连接不再把 master/coordinator/workerN 改为 127.0.0.1，并按登记端点长度处理主机名，超过支持范围时明确拒绝而不截断。这两项也待本轮运行验证。

运行状态重新核实：控制组当前投票成员为 `[1,2,3,49]`；node51/57 身份 active 但未取得投票权。不能将地址/身份接纳误记为成员提升。

## 续修：业务捕获、真实控制组扩容和命令接线（r106–r109）

本段更新前述时点状态。检查点提交为 `47195c5`，其后的修改仍保留在工作区；没有推送或部署。所有实测仍限于 `shardpg-complete-repair-20261102` 的 `/work/scale-e2e-v8`，未操作用户其他环境。

r106 的两个扩展构建、正常重启、既有已提交前缀和配置恢复通过。新业务连接的首次 VACU 只读事务成功；第二个分片的只读事务在决议复制阶段返回结果未知：node3 的 Raft index 568 / ParWAL 358 已保留，但首轮 follower RPC 遇到锁超时，未及时获得多数派。随后后台继续复制和事务收尾；r108 停机前所有节点原生 prepared 均为零。此轮没有执行业务 INSERT，不能记为业务提交/回滚或非空迁移通过。失败与运行现场保留在 `business-vacu-r106`。

新增 `node_admission.sql` 已接入 `shardpg.add_node`：使用独立持久操作意图和固定 UUID，依次处理身份、地址、learner、JOINT、FINAL，再执行固定的 Citus 元数据阶段。地址登记不赋予投票权；不更改 peers。接口核对节点身份、证书、二进制格式、事务钩子、配置、进程/组容量、服务认证及未决事务；超时保留原请求。新函数同时更新安装 SQL 和升级定义。

r107 实际将 node51 从非投票身份提升为控制组成员，FINAL index 539，投票集成为 `[1,2,3,49,51]`。之后 Citus 登记因旧 R11 提交钩子误接管纯元数据事务而失败，原请求及已提交成员配置保留。r108 将纯元数据提交许可绑定到经原始语句解析验证的固定独立事务；业务分片一旦参与就拒绝该例外，事务结束清除许可。不是通用关闭 VACU 的开关。

r108 实际续做同一 node51 请求成功，随后完全相同的 `shardpg.add_node('127.0.0.1',18751)` 再次执行成功；五个成员的 Citus 节点及分片元数据一致，VACU=on，prepared=0，所有七个节点的 peers 均未修改。证据在 `node-admission-live-r108`。这证明了当前隔离现场的控制组加入和 Citus 登记/续做，不代表全新 PGDATA 准备、业务副本迁移、源清理或缩容已经验收。

r108 同时接入对同一已持久化提案索引的有界复制重试，最终按 RDL 中原始操作、语义 payload 及精确物理字节确认，而非只看索引已提交。新增组件测试发现无物理载荷的控制条目由解码器表示为空字符串；初版将它误判为缺失，r109 已修正，实际 RDL 文件上的未提交拒绝、合法冲突截断后的旧请求拒绝、精确载荷确认及重新打开测试通过。PG 边界使用桩，该项不是集群故障验收。r109 构建及业务实测仍在继续。

`shardpgctl` 改为读取持久成员配置与节点身份，检查全部实际成员，包括已提交加入但尚未写入 Citus/node_map 的目标；发现地址顺序或子集差异不再视作投票成员差异，同号地址冲突仍拒绝。已登记目标可按原参数交由服务端核验并续做；`--check` 不发起变更。准备节点也核对持久成员号冲突，保留原有 PGDATA 标记和配置校验。更新后的 62 项 CLI 单元测试通过；仍须实际 CLI 验证，不能以 mock 结果替代集群验收。

当前尚未完成：非空两分片 VACU 业务验收、真实业务迁移、目标重启后证明、源退休清理、节点排空缩容、完整状态快照安装及全部故障矩阵。已实现的配置快照仍是保留完整日志前缀的配置检查点，不能称为完整状态快照/InstallSnapshot。当前不满足部署条件。整 PGDATA 自洽回滚及节点克隆仍按约定暂缓。


## 续修：CLI 真正续做通过，业务批量确认仍需修复（r109–r110）

r109 两扩展构建、七节点正常停止/启动和历史提交前缀、成员配置恢复通过。实际 `shardpgctl add-node --check` 用时约72.5秒，相同端点的 `add-node` 重试约145秒，均成功；原意图 UUID、FINAL 539、投票集 [1,2,3,49,51] 和 peers 保持不变。证据在 `cli-node-resume-r109`，不再只是 CLI mock 验证。

r109 两组所有投票副本核验和路由同步通过，但业务验收未通过：第一分片的只读 VACU 事务完成，第二分片 PREPARE 时批量复制 index 581..582 / ParWAL 369..370 遇到 follower 锁超时，原批次保留、返回结果未知；随后协调者尝试 ABORT 时请求超时。没有执行 INSERT，不能算业务提交/回滚或迁移通过。r108 对应失败是 index 300..301 的批量路径，而已修的单条路径不足以覆盖它。两轮首次失败均保留。

r110 源码为同一批次增加现有等待预算内的重传，按原始操作、语义 payload 和精确物理字节验证已提交的连续前缀；不因同一索引被合法替换就错误返回成功。一次打开独立 RDL 验证整个批次；投票成员参与前台确认，learner 和已移出的交付目标仍由后台追平。提案包装层在正常返回及 ERROR 时均恢复后端 RPC 上下文。实际 RDL 文件组件测试及批量派发组件测试通过，但此处尚未编译安装或集群验收。随后验证仅在上一轮退出后编译，避免编译与业务争用临时容器的2核资源。

现场还发现旧自动归队逻辑依赖旧 SQL 成员集和 divergence 标记，反复排队重供；当前持久日志/回放证明与旧标记的协调仍需修复，不能直接删除标记或关掉检查。完整迁移、清理、缩容和故障验收仍未完成，不能部署。


## 续修：真实大字段事务失败及批量日志重试（r110–r111）

r110 构建、七节点正常重启、已提交日志前缀和成员配置恢复通过。真实业务事务向两个不同 worker 上的分片各写入 32768 字符，两条 INSERT 返回，但 COMMIT 在约74.9秒后返回08006，不能当成提交成功或直接重发。现场等待采样显示 PREPARE 批量日志复制与 dtx_refresh 竞争组锁；首次失败、SQL返回和等待链保存在 business-vacu-r110。

后续只读核对确认 DTX61441 的首分片 ParWAL 281 是 ABORT 决议，两个协调副本均能解码同一记录，已提交 ParWAL 边界均为282；native prepared和VACU pending为零，协调事务行已清理，两个主副本都查不到本次业务ID。尝试直接读取 follower 壳表被原有保护拒绝，未绕过该保护。直接将DTX ID用作分片XID查询得到的clog状态不构成事务状态证明，两种编号不可混用。第二数据组仍有未提交尾部，保留用于重启恢复，不手工截断。

r111 修复发送前对整批已捕获日志的重复全历史扫描：一次验证RDL视图查找精确条目，旧任期、别名或不连续索引仍走原有逐条路径；复用索引之前，在组过渡锁内、RDL锁外分批核验并同步对应ParWAL。最终仍以原始命令及精确物理字节确认已提交前缀，描述符存在本身不算自票。真实RDL文件组件覆盖旧任期/别名、未提交替换、缺口和物理核验拒绝，PG与物理核验边界有桩；两个扩展实际构建通过。集群恢复和新业务验收正在运行，尚不能记作通过。

管理RPC错误诊断同时保留有界SQLSTATE、message、detail和hint，排除可能携带连接上下文的PG_EXCEPTION_CONTEXT。该改动不扩大纯元数据原生提交例外。业务副本迁移、源退休清理和缩容闭环仍未完成；配置快照仍是保留完整前缀的检查点，不是完整InstallSnapshot，当前不满足部署条件。


### r111 真实恢复通过，切主因 XID 水位回退阻塞

r111 七节点升级恢复通过，第二组先前未提交尾部收敛至 index629，已提交历史与成员配置198/106保持。随后按产品接口将102012从node49转交node3；node3当选term71，但升主前置报`shard 26300 claim interval exceeds half-circle`，服务路由仍指向49，未放行写入。本次尚未INSERT。保存连续错误后只中断验证脚本的轮询，保留数据库现场；该轮不能算业务成功。

水位文件的实际值为alloc=8193、claim=16384、alloc_plsn=283；node49同组alloc/claim均为16384。根因是`shard_xid_receive_alloc`把更晚ParWAL中的旧事务分配水位直接覆写到本地状态。r112在可信回收边界限定的半圈内合并本地分配、已认领和收到的水位，保留更高的已消费边界，同时仍记录更晚的ParWAL位置。正常启动对已有、校验有效的claim>alloc记录采用同样的保守上界并持久化，既不清零历史，也不回退claim或重发旧号；存在半圈歧义的历史仍拒绝。正在构建与实测，尚未宣称修复验证通过。

另两项r112源码修改：后台dtx_refresh只重建独立RDL已提交范围的决议索引，并非阻塞地申请复制认领位，真实COMMIT/ABORT写入者仍要求当前任期屏障；prepare_learner_storage重试遇到ACTIVE时核验原始接纳回执及表身份，不重做STAGING或创建表。这两项同样等待真实验证。r109–r111的109份原始结果/有界日志已归档，失败与修复前现场均保留。


### r112 构建、正常恢复与实际升主

r112 两扩展构建通过；DTX后台刷新边界、32位/缩短环事务编号合并组件测试通过（均不替代真实集群测试）。七节点正常恢复、完整已提交前缀保存、配置198/106及控制配置539恢复检查通过，证据在`upgrade-schema-guards-r112/result.json`。实际从49向3受控切换102012时，node3日志在22:43:36记录保留claim=16384覆盖旧alloc=8193，随后登记新主、文件集交接及所有投票副本物理校验完成。没有修改水位文件或人工更新路由。双分片业务事务仍在测试中。

正在接入迁移用的本地恢复观察接口`pg_raft_group_local_recovery_status`：直接复用实际投票接纳的物理验证路径，核对独立RLI/基线回执、RDL与ParWAL、成员配置及持久回放位置；原始副本与learner的授权来源分别为控制组与数据组邀请。已移出的副本不能返回当前就绪证明。SQL物理状态接口读取该证明，作为重启前后观察的依据；观察本身不授予投票权或清理许可。本段新增接口尚未编译或运行，不能算验收完成。


### r112 大字段业务失败与 r113 在途修复

r112 两个32KB INSERT返回，但COMMIT在79.3秒后返回08006；DTX65537尝试ABORT时ParWAL289未及时获得多数派。不能记为提交或回滚成功。原始错误、持续等待样本和锁观察保留在`business-vacu-r112`。一次诊断误调用了不存在的无参`dtx_has_pending()`，42883记录是夹具错误，不是产品的pending状态；后续必须使用带DTX编号的`dtx_pending_exists`核对。r113停机前七节点原生prepared均为零，但这本身不证明VACU最终决议，需恢复后继续查证。

等待记录揭示后台恢复逐条捕获记录反复打开/校验整个RDL，在transition锁内进行多次全历史成员重放和物理扫描。r113把实际`data_ingress_reconcile`改为最多32条的批量路径：一次验证完整历史和各条的独立epoch/anchor/字节，释放RDL锁后批量核对/同步ParWAL，重新打开并核对原捕获、last/commit不变，才逐条持久化描述符和resolve记录。不会在此推进commit或确认投票；错误保留恢复证据。CRC改为等价的八字节分片查表，仍检查每个历史字节、保留原多项式与文件格式、同步及目录验证。两扩展构建通过，新C提取测试的首轮因测试夹具缺少头文件/换行等未编译通过，原日志保留；修正后复测中，尚未部署到运行集群。

同时新增`shardpg.prepare_replica_move`产品准备入口与持久原始邀请/源目标身份记录，按固定管理RPC完成新learner邀请、单分片存储、定向基线、导入回放、接纳、当前恢复核验以及正常重启前后观察；已有其他分片不重建。这一入口尚未集群验证，不能称完整迁移。自动baseline源身份改绑仍不支持：若原源失去leader资格会明确暂停，保留原请求。源清理、缩容以及完整InstallSnapshot仍未完成。当前不满足部署条件。


### r113 实际恢复与 r114 接收路径修复

r113 两扩展构建及七节点正常重启通过，已提交前缀与配置198/106、控制配置539保存。DTX65537已从两份首分片ParWAL确认持久ABORT，相关业务行不存在，pending和native prepared均为零。r113再次向两个不同worker各插入32KB业务值，INSERT返回，COMMIT约64.6秒后返回08006（协调者ABORT请求超时）；这不是业务提交成功。之后只读核对确认DTX69633同样持久ABORT并已收尾，未重放业务写入，也未人工补决议。证据分别为`outcome-r112-after-r113`、`business-vacu-r113`和`outcome-r113-before-r114`。

r114实际接收路径`append_data_batch_locked`在组过渡锁内用一次RDL打开核验连续批次：先验证任期、持久前缀和成员状态，逐条同步独立描述符后发布缓存，释放RDL锁后批量核对/同步ParWAL，最后才重新检查节点身份并推进接收提交边界。相同请求核对原始字节，任期冲突仍进入已有截断协议；失败不确认、不推进commit。物理端一次扫描后只追加checkpoint完全对齐的连续尾部，每条仍保留原同步边界；部分尾部、缺口或旧checkpoint回到原精确修复路径。跨扩展批次按1MiB拆分，大但有效的记录不再被批量内存上限误判为存储故障。

两扩展r114构建通过；真实RDL组件验证单次打开、追加先于缓存发布、结果未知后原请求重试、部分已有后缀、任期冲突、字节冲突拒绝、物理核验失败、描述符同步EIO及重新打开恢复。ParWAL真实临时文件测试覆盖一次扫描的已有记录/别名核对、29条连续尾部追加、重复调用不追加、缺口/坏尾/旧checkpoint拒绝，以及模拟同步、目录、checkpoint、close错误。PG和部分物理边界有桩，不是集群崩溃或真实断电证明。首次测试夹具宏语法和递减任期错误已修正，失败记录保留。`component-retry-r114/result.json`通过。

新增产品接口`shardpg.switch_replica_move(operation_key)`复用准备阶段的身份、正常重启证据和持久UUID，依次执行真实提升JOINT/FINAL、必要的受控主切换、移出源JOINT/FINAL、全投票副本核验及路由/业务激活。结果未知时查询原UUID，不生成新请求；JOINT已提交的重试先完成原FINAL再申请稳定配置证明。它保留源文件，不授权清理。目前尚未实际调用验收。首次SQL安装因CASE表达式缺少括号失败，已修正，恢复/重新安装验证进行中；原失败在`upgrade-schema-guards-r114`。

当前正常业务验收仍未通过。完整迁移、源退休/清理、缩容、全状态快照安装和故障矩阵尚未完成；禁止把组件或控制组加入结果写作完整闭环成功。当前不满足部署条件。


### r114 实际结果与 r115 退休接线

r114重新安装SQL及七节点恢复通过，控制commit587、数据组commit459/710，历史已提交前缀、配置198/106与539保留，VACU开启且native prepared为零。业务向两个worker各写入32KB，两次INSERT返回，COMMIT约54.0秒后仍返回08006。实际32条批次接收降至约4.2–4.6秒；后续4条批次一次耗时6.886秒，超过6.2秒RPC时限，参与者准备未及时完成。未增加超时来宣称修复。DTX73729已由只读核对确认持久ABORT，两个首分片副本均有相同已提交决议，业务行不存在且pending/native prepared为零。证据在`business-vacu-r114`、`outcome-r114-before-r115`。监测脚本本轮因读到写入中的JSON而退出，这是夹具错误；后续结果发布改为原子替换，读取方亦处理瞬时空文件，原错误保留。

r115将SQL诊断投影的一批描述符合成一条UPSERT，并先筛掉已完全相同的行。原先ON CONFLICT WHERE条件为假仍锁元组并改变xmax，反复维护引入不必要的事务和锁开销。新逻辑仍从独立RDL读取，不将投影当作共识依据；并发变化由守卫UPSERT及后续循环对账修复。

新增实际C接口`partdist.pg_raft_group_retire_removed(group_id,removal_uuid)`：核实本地身份和RLI、已应用的稳定配置、该节点既非voter也非learner，以及同一移除请求的已提交JOINT/FINAL；将组标为closing，阻止新引用，现有事务或后台scope未释放则返回draining。引用排空且native/VACU未决事务为零后，独立持久化RLI RETIRED，再令槽位失效；最后一个正常资源回调释放槽位，不在持有指针时直接清空。SQL回滚不能撤销已持久的退休记录。日志、hardstate、基线和物理文件全部保留，接口本身不授予清理许可。

r115两扩展构建、生命周期组件、实际RDL接收组件及ParWAL组件通过。仅隔离故障构建增加`pg_raft.test_retirement_exit_after_sync`，在RLI同步完成后、返回前退出backend，生产构建没有该开关。其编译通过，尚未执行真实退休故障验收。首轮退休SQL安装未关闭Citus DDL传播，导致元数据DDL误走业务参与者登记并被拒绝；已为升级SQL加入固定的本地DDL事务边界，未扩大原生业务提交例外。首次失败保留在`upgrade-schema-guards-r115`，重新安装及恢复验证进行中。

r112–r113的80份JSON/JSONL和有界日志已导出到`validation/evidence_r112_r113`并逐项核验SHA256，共3359433字节。r114–r115原始证据仍在专用容器，待本轮验证后导出。正常双分片业务、业务副本迁移、源物理清理与缩容尚未验收通过；完整InstallSnapshot未完成，不能部署。


r115重新安装与七节点恢复已通过（`upgrade-schema-guards-r115-r2`）：控制commit594、数据组504/749，完整旧提交前缀和既有配置保留。新的真实业务验收在运行；退休脚本`validation/retirement_live_r115.py`已准备，尚未执行，不把脚本存在当成验收结果。


### r115退役实测通过，r116小记录提交回复超时

r115的32KB双分片事务仍失败（DTX77826，COMMIT约68.8秒后08006）；之后从两个协调副本已提交ParWAL确认ABORT，相关行不存在，pending/native prepared为零。证据为`business-vacu-r115`和`outcome-r115-before-retirement`。

`retirement-live-r115`实际通过：对已移出配置的node2/group102012，显式事务、仍是voter以及错误UUID均被拒；持有旧事务引用时返回draining且不提前落RETIRED；引用释放后，在独立RLI同步完成、回复前退出backend，原UUID重试恢复retired并释放槽位。认证后的旧RV/Append均被拒，Raft日志、hardstate、seen及baseline哈希不变；正常停启后退役身份保持，另一组仍可用，所有表与历史文件保留。本次是backend进程退出，不是真实断电，也不是源物理删除或完整迁移验收。后续测试不得再要求node2/group102012以活跃组恢复。

r116改用256字节的真实双worker记录定位业务路径。两个参与者完成准备，协调者进入持久COMMIT及时间戳附加，客户端COMMIT仍在65.5秒后返回08006。只读查证DTX77827为同一正时间戳的持久COMMIT，两主副本业务行与原校验和一致，pending/native prepared已清零（`outcome-r116-before-r117`）。没有重发INSERT。该结果证明结果未知可查证，不等于正常客户端提交验收通过；UPDATE回滚步骤尚未执行。

本轮新增源码将外层协调RPC的预算与单次控制RPC分开：原prepare+10秒只足够一个子请求，却覆盖准备、不可撤销COMMIT选择、TSO与带时间戳决议的多个独立步骤。新增`shardpg.coordinate_timeout_ms`及嵌套请求最低预算，保持prepare投票时限和持久化规则；错误上下文给出原DTX/协调分片编号并标明结果可能已持久。此改动尚未构建、实测，不作为持久化修复或业务成功证明。

现开始对已查证提交的r116业务分片使用真实prepare_replica_move接口。完整成员替换、源清理、缩容和完整InstallSnapshot仍未完成，仍不满足部署条件。

### r116迁移部分完成与r117恢复

r116对非空业务分片102013的实际迁移准备未通过：原操作`move:4:0:49:51`及邀请`72ba70df-7ab8-4a56-93ec-1a15096167f0`已保存，目标表身份及learner邀请已完成，最高确认阶段为target_prepared。历史前缀传输反复遇到固定5秒RPC超时；基线CLOG发射期间又出现record697未达多数派，原错误和日志保留在`prepare-business-migration-r116`。没有重新初始化目标或手动截断尾部；后续普通复制将已捕获尾部收敛。源副本与业务数据保留，未切换成员或清理。

r117仅把带完整前缀的管理传输改用既有物理验证预算，普通心跳时限不变；CLOG基线每32条确认一次，与普通Raft批次对应，每条独立持久边界不变，END前仍确认全部尾部。两扩展构建及实际临时文件的retired-storage/基线批次组件测试通过，证据为`build-r117`和`build-r117-final`。组件错误注入不是完整集群故障或断电验证。

源清理运行路径已接入并编译：当前目标恢复证明、原FINAL、重启身份和路由均需匹配；先持久退役RLI、排空回放worker并写独立retired_storage标记，再在同一PG事务中删除精确本地关系和登记清理回执。回滚保留源表且不撤销退役；已提交后丢回复用原回执续做。COMMIT回调才释放回放槽位，防止提前移除物理刷盘保护；worker在释放认领前关闭其旧文件和事务映射。共识日志、hardstate和归档ParWAL保留，旧的孤儿目录清理器跳过退役存储。这条清理路径尚无正向实际验收，不能据此宣称源清理完成。

七节点正常升级恢复、控制/数据组收敛、已提交RDL字节前缀保持、原已提交业务行校验以及退役副本不重新入组均已通过。首次夹具把GUC显示值3min误当作应等于字符串180000，产生AssertionError；修正为读取pg_settings.setting后仅继续未完成断言，没有再次安装或重启。原失败在`upgrade-recovery-r117`，续验通过在`upgrade-recovery-r117-r2`。全部节点VACU开启，prepared/pending为零。随后沿用原请求运行迁移准备，结果待验。


### r117真实learner接纳与r118物理恢复观察修复

r117沿原邀请完成node51/group102013的独立基线接纳：FULL/END为577/697，物理回放699，Raft last/commit/apply收敛到919；node51仍是不投票learner。随后原请求通过源端核验，推进至重启前观察，但物理状态返回false，故没有切换投票成员、路由或清理源。`prepare-business-migration-r117`保留首次错误、等待样本及原请求；定位确定性缺陷后只中断该Python测试进程，未重建副本或修改操作阶段。

观察接口有三项实际缺陷：在PL/pgSQL异常子事务内调用要求独立自动提交的C恢复验证器而得到25001；目录检查受Citus物理表可见性与未限定命名空间影响；follower被错误要求具有leader专用捕获fileset。r118改为先在独立语句内执行C验证、显式对照逻辑表命名空间及物理表名、按角色验证捕获fileset或回放locmap。新增locmap恢复读取将已校验字节与同一常规文件inode、文件同步、目录同步和路径复查绑定，并逐项比较本地role/ordinal/locator；C验证仍需远端映射对应已提交RDL、独立基线/RLI、ParWAL及回放检查点。没有向follower人工登记捕获文件或放开能力门禁。

r118首次构建发现新增fstat/lstat缺少sys/stat.h，失败保存在`build-r118`；已补头文件，续建及实际恢复验证待结果。源清理同时补上与DROP原子提交的数据组SQL发现投影删除；独立RDL/hardstate及归档ParWAL继续保留。完整迁移、缩容、全状态快照安装和故障矩阵仍未验收，不满足部署条件。


r118续建与retired-storage/locmap实际文件组件均通过（`build-r118-final`）。七节点正常恢复、完整旧提交前缀、原业务行及退役副本不复活验证通过（`upgrade-recovery-r118`）。真实目标node51的`replica_physical_status(102013)`已返回physical_ready=true：catalog、locmap持久字节及本地映射、独立基线/RLI、RDL配置和ParWAL699/回放699均匹配，仍是learner；较早node3升主尚未完成时被正确拒绝，未当作通过。随后继续同一迁移请求的重启前/后及重复执行验收，结果待验。


`prepare-business-migration-r118`真实通过：原操作键及邀请未变；重启前重复请求均为await_target_restart，node51正常停启后返回learner_ready，再次重复仍learner_ready；独立基线回执哈希不变，目标完整恢复证明通过、仍非投票成员，源已提交256B业务行和MD5不变。期间一次源端空AppendEntries未及时确认，原请求重试成功；另外认证诊断以当前实际term78/已提交边界发空AppendEntries约0.995秒返回`78 1`，未增加心跳预算或造进度。首次r118脚本误改了r116结果证据目录名，在任何SQL前FileNotFoundError，修正后运行；夹具错误单独保存在`prepare-r118-fixture-start-failure.json`。

新增CLI prepare-replica/switch-replica/cleanup-replica，均连接协调者且只执行一条固定自动提交管理语句，严格核对阶段/操作键和必需布尔证据，待重启或排空用退出码2、完成0、失败或未知1；不自动重启目标或跨阶段删除源。CLI解析和错误语义组件通过（`cli-staged-r118`，mock服务，仅CLI证据），实际switch-replica已开始验收。指南已修正此前“控制组仍全部禁用”等过时描述，明确当前配置快照是保留前缀检查点。完整闭环和缩容仍未通过，禁止部署。

r116迁移失败、r117构建/恢复/接纳及物理检查错误等49份JSON/JSONL和有界日志已导出到`validation/evidence_r116_r117`，共4087612字节，并逐项核验SHA256。


首次真实CLI switch-replica在约185秒后准确返回结果未知：提升请求`bfc8e73c-4dcf-409c-af5c-0c5351836ea6`的JOINT已在RDL索引922持久化，commit仍921；没有生成新请求或清理源。随后重试暴露产品编排缺陷：只续做已提交JOINT，未先续做durable_uncommitted状态，而目标稳定前缀检查因此拒绝，造成原变更无法由该入口推动完成。已修改`switch_replica_move`，对原UUID已观察到的未提交JOINT先调用原事件的C持久历史/双多数派路径，确认后完成FINAL，再执行稳定物理核验；未提交后缀不被当成已提交配置。修复仅安装管理函数，不改成员或记录，实际续验在运行。首次失败在`switch-business-migration-r118/cli-switch-1.log`。


### r118成员提升已提交，r119管理确认修复（继续验收中）

r118同一提升UUID通过JOINT922及FINAL923；node3/49/51均观察到稳定投票成员[3,49,51]、config923、last/commit/apply923，配置检查点为retained_prefix_checkpoint。源49仍保留存储，移除源、路由完成和清理尚未通过。原CLI第5次失败的node3日志明确原因为“target has not durably acknowledged the exact committed data prefix”，而非证实物理数据损坏；后续在选举/恢复中出现前提尚未满足。

新增r119将管理物理验证之前的真实空AppendEntries使用同一有界replica_verification_timeout_ms预算，完整保留认证、term、prev/index/term、独立日志持久化确认和最终物理证明；不修改普通心跳期限，不发布伪造match、自票或提交位置。所有接收错误、较高/较低任期、拒绝及超时均保留失败，较高任期正常退位。投票副本的错误主消息现在携带具体原因，以免Citus远程调用丢弃DETAIL。恢复期间无有效leader改报55000及重试提示，避免把当前选举状态误报22023参数错误。这是管理路径可完成性修复，不是以延长超时替代持久化修复或其故障验证。

一次额外物理诊断在90秒截止取消；恢复检查的取消按现有策略撤销临时readiness，随后待普通恢复续做，不能将该观察当成纯无影响查询或正常成功。为了安装修复，仅对确切的r118测试psql和Python runner发SIGINT，保留KeyboardInterrupt、首次返回和repair-cancellation.json；未改任何成员、请求、阶段或业务行。随后正常停止七个标记测试节点，构建及重启验证在进行。

r119两扩展构建及实际管理barrier函数的请求/错误策略组件测试通过（build-r119）。组件以libpq/PG桩模拟失联、超时、拒绝、旧任期、坏回复、同步错误和较高任期，明确不作为真实持久化ACK证据。七节点已正常启动并正在核对重启后的FINAL923、完整已提交前缀和原业务行。r118的55份证据共2099049字节已导出至validation/evidence_r118并逐一核验SHA256。

r119升级中的成员收敛、配置检查点923、全部旧提交字节前缀、退役副本不复活和VACU/pending校验已通过。末尾业务读取夹具只等Raft当选，没有等待异步物理升主完成，因此源49的副本壳保护正确报0A000；原失败保存在upgrade-recovery-r119。未重装/重启或放开副本访问，只续做业务读取断言，随后普通升主完成，两个分片原256B业务行/MD5保持、七节点VACU开启且prepared/pending均为零，upgrade-recovery-r119-r2通过。正在同一迁移键与UUID上继续真实CLI成员切换。


### 2026-11-04：r119–r122，成员替换成立，迁移清理尚未闭环

r119在原操作 `move:4:0:49:51` 上实际提交了源成员移除 FINAL 931，数据组102013的当前成员为 `[3,51]`。原49仍保留物理副本。后续CLI未完成路由/业务激活，不能写成迁移成功，更没有执行源物理清理或节点缩容。

r120修复了handover-only FILESET在发射函数作用域结束后，被PRE_COMMIT重试误当作物理修改而标记分叉的问题：每个被触及分片的“可能修改物理状态”分类保留至PG事务结束，后续真正修改可单调升级分类。初次编译失败为ereport宏内errno引用，首次RLI权限测试错误为root绕过权限限制，均保留证据；改为postgres运行的22个真实文件/进程RLI测试通过。

r121独立重启验收通过，已提交RDL字节前缀、组102013配置931及已退役node2/group102012均保持。新增全节点RLI终止封存和全局RNI_RETIRE的实现：只有相同UUID的控制REMOVE_JOINT/FINAL已提交、目标不再是voter/learner并提供持久本地排空回执后，才可撤销身份。RNI恢复重放同样验证这些条件。组件测试通过；节点级封存、全局撤销的正向集群验收尚未执行。两次身份测试失败分别是夹具漏提取解码依赖和新身份与夹具另一节点重复；修复夹具，未放宽身份检查。

警告恢复首轮r120遭遇物理排他锁分配PG事务号后，被嵌套“独立事务”检查误拒绝；r121调整检查顺序并保留固定函数内的受控许可，未扩大业务提交例外。r121重试仍拒绝，是因为3、49、51三个副本都带有旧通用复制失败警告，既有“其他当前投票副本必须无警告”条件不成立。独立诊断 `diagnose-handover-r121-r2` 中，3和51的物理页/引用CLOG指纹、schema及所需恢复坐标一致；角色与节点身份的差异符合预期。不能仅据这些相同值撤销全部警告，因此没有手动删标记、重供基线或清理源。原重试脚本通过SIGINT及其专用SQL的取消停止，最终记录KeyboardInterrupt；随后尝试SIGTERM时该进程已不存在，未终止任何数据库实例。

r122新增只读 `shard_log_image_status(oid,bigint)`，将真实当前页面与保留日志的完整页镜像比较，并将引用到的CLOG槽与日志基线比对。该路径只支持完整未裁剪前缀、固定fileset、无SMGR create/truncate历史以及最终完整基线后无页面/事务状态改动的受限场景；历史块数不会在遇到新FULL时清零，以拒绝丢页后更短基线的伪一致。输出不授予警告归档、成员切换或源删除权限，Raft独立RDL的认证仍需单独绑定。新增Raw CLOG读取避免诊断触发旧PREPARED兼容转换写入。r122两扩展编译、原组件测试、七节点重启及提交前缀恢复已通过；真实页镜像比较验收正在执行，未开放更宽的警告恢复条件。

工作区另补入节点缩容持久意图、原UUID控制成员移除续做、本地封存、全局身份撤销、固定Citus元数据删除和存活节点地址投影核销的SQL运行路径。原生Citus提交例外只增加固定的纯元数据remove操作，其前置条件核实控制FINAL、目标本地封存及全局身份撤销；外层remove_node仍使用普通管理事务。源码中的阶段诊断更新比当前容器SQL安装更新，后续须重新安装核对。CLI缩容预检仍拒绝开放，尚未完成正向集群验证，不能作为已可用功能交付。

最新证据保存在唯一隔离容器 `/work/scale-e2e-v8/evidence/` 的 `build-r120*`、`build-r121*`、`upgrade-recovery-r121`、`reconcile-handover-r121`、`diagnose-handover-r121*`、`build-r122`、`upgrade-recovery-r122`、`log-image-live-r122`。未修改用户现有运行环境。正常完整流程、完整InstallSnapshot、迁移清理与缩容故障矩阵仍未完成；不满足部署条件。


### 2026-11-04：r123–r124，真实日志镜像校验与损坏拒绝

本轮沿用已提交的 `47195c5` 检查点继续实现，没有重置工作区。r123 修复 FULL FILESET 记录的 reserved 字段解释：FULL 使用目标节点号，HANDOVER 才要求为零。两扩展编译、组件测试和七节点正常重启通过，已有提交前缀、数据组最终成员与已退役组保持。页镜像校验仍遇到缺页错误，原失败及停止重试的记录已保留。

进一步只读解析真实 ParWAL，定位到 TOAST FSM 中从未被历史日志引用的全零空洞。PostgreSQL `log_newpage_range` 会省略 PageIsNew 页。r124 仅接受整个保留历史都无该块引用、当前逐字节全零、且文件长度等于历史最高块位置的空洞。曾经有日志记录的页后来清零、非零未记录页、缩短文件均不能走此路径。真实副本比较通过：29 个块、6 个引用 CLOG 状态、1 个全零空洞，FULL/END 为 577/697，诊断边界 708。该单节点诊断没有法定人数，也不授予恢复或归档权限。

`log-image-corruption-r124` 在全部七实例停止后，分别修改 node51 的一个零空洞字节、截短 FSM、修改已有页字节、修改引用 CLOG 槽。每次仅启动该节点调用真实产品比较器，四项均拒绝；随后停库恢复原始字节并核对哈希。恢复后的正常比较通过，原告警内容始终不变。这是模拟文件损坏测试，不是真实断电测试；原始备份仅留在专用隔离容器，没有作为用户数据导出。

r124 新增固定 C 观察接口，将独立 Raft 恢复校验、物理镜像和指纹在同一只读观察中组合，避免物理排他锁分配 XID 后被后续只读校验误拒绝。只读许可不能归档告警。告警恢复路径要求所有当前投票副本提供相同、与独立 RDL 验证前缀绑定的完整图像和事务状态证据，最终在成员过渡锁内再次核对；不再仅依靠副本之间的相同指纹。新增分项失败诊断和测试构建专用的失败注入。该组合路径正在做完整集群验证，尚不能作为已通过的恢复验收。

r124 首次编译的 JSONB 复制宏名错误已修正，首次失败日志未覆盖。后续编译和组件测试通过。正常迁移清理及缩容闭环仍未通过，不满足部署条件。r119–r123 的 189 份结果、命令日志和失败尾部已导出到仓库 `validation/evidence_r119_r123`，SHA256 清单核验通过。


r124 完整集群恢复验证已通过：`upgrade-recovery-r124` 保持已提交前缀及退休身份；`log-image-live-r124` 在3、51两名当前投票成员上通过，实际前缀已到709，错误边界及显式事务被拒绝。`reconcile-handover-r124` 的4个产品失败注入均保留原告警，随后分别通过本地独立恢复、对端认证、RDL绑定图像与指纹、最终过渡锁重验后归档两份旧告警。归档证明保留在各自 ParWAL 目录并写入测试结果；重复请求返回no_warning。两副本physical_ready=true，node51正常读到原VACU提交行及原校验值。移出的49副本仍保留原文件与告警，未人工清理。

真实CLI switch续做正在执行。首轮202.7秒后返回副本3提交前缀ACK的55P03锁超时，工具明确提示结果未知与原操作键。原请求继续重试，原源存储未清理。这次失败保留在`switch-business-migration-r124/cli-switch-1.log`，不计为流程通过。

另新增但尚未安装验收：节点排空JSON诊断，列出具体分片/回放/事务/历史阻塞；完成的节点移除重试通过原意图、RNI退休身份、原控制FINAL和当前元数据核验，无需再次访问已退役端点。CLI缩容门禁未开放。


### 2026-11-04：r125–r126，迁移续做与目标逻辑表激活

r124 第二次 CLI 在 617 秒后客户端超时，成员原移除 FINAL 已持久，旧 SQL 仍重做不相关整表激活。已按确切 runner 和外层管理 backend 取消，保留两次首次错误、原请求 UUID 与源物理文件。r125 依据原 promotion/remove UUID 的实际 FINAL 顺序跳过已经完成的成员动作，仍执行当前存活副本恢复证明和源隔离校验。激活限定为本次目标物理表及目标逻辑表，沿用原控制日志中的整表授权，业务 VACU 不变。SQL 已在七个隔离节点安装。

r125 CLI 在 270.9 秒后暴露新的产品缺陷：目标物理副本已成功提交解除围栏回执，但通过后续 Citus 元数据同步得到的逻辑表从未带原围栏，也没有本地解除回执。重复重试已停止，原失败在 switch-business-migration-r125，成员及源数据未清理。r126 允许仅对空的同步逻辑元数据表重建本地激活回执：认证访问协调节点，核实原激活授权、协调者原回执、当前节点身份、完整节点和分片元数据；物理分片依旧严格要求原围栏或原回执。两个真实产品故障点均回滚回执，缺失物理回执仍拒绝，正常逻辑回执提交及精确重复成功（metadata-activation-r126）。原 switch 操作正在续做，尚未记为通过。

r125/r126 已安装节点退役存储诊断、节点级完成重试观察及真实组清单联合检查。联合检查覆盖 shard_identity、实际共享运行组和旧 raft_group 表，避免漏查没有旧表行的已接纳组；独立 RLI 退役且无运行槽位的组可以保留历史。节点级完整缩容尚未执行，CLI 缩容门禁仍未开放。

工作区另正在补迁移清理回执的协调节点持久副本，目的为源节点退出后的历史完成观察；尚未安装或正向验收。历史完成不作为当前目标健康证明，更不授予再次删除权限。CLI 的完成态解析测试已通过 68 项，不能代替真实迁移验收。


r126 首个真实 CLI switch 已在 266 秒返回 route_committed；第一次相同操作 SQL 重试也通过，原 learner/promotion/removal UUID 不变。测试还在完成最终成员、正常业务读取与未决事务断言；源物理关系仍保留，不能据此认定完整迁移清理通过。r124–r125 的 84 份证据共 2199651 字节已导出到 validation/evidence_r124_r125 并验证 SHA256，未导出数据文件或凭据。

后续 r127 待安装代码增加清理回执的协调节点副本和历史完成查询：必须从当前真实源身份读取原子提交的清理回执，并再次通过现有 C 清理端点核对 RLI、关系缺失及回放封存，才能记录完成；源退出后只返回历史完成，明确不声明目标当前健康。缩容完成观察同样核对原控制 FINAL 与退休身份；CLI 可在节点登记已删除后读取该状态。70 项 CLI 单元测试通过。新增缩容预检仍保留未完成整体验收的能力门禁，并将实际运行组、历史回执冲突和缺失封存标记纳入存储检查。


r126 的第二次相同 SQL switch 也返回 route_committed，随后测试夹具断言源49物理表不存在。核对确认是 Citus 默认目录隐藏：原查询未设置 citus.override_table_visibility=false；修正观察后同一 OID/relfilenode 18187 确实存在，磁盘主文件仍在。未修改产品或重跑成员操作。首次 AssertionError 保留在 switch-business-migration-r126，仅在 switch-business-migration-r126-resume 续做剩余存储、当前副本证明及业务读取断言。该误判与此前实际产品激活缺陷分开记录。


switch-business-migration-r126-resume 已通过：源关系 18187 与实际文件保留；最终成员 [3,51]，当前目标51通过真实副本验证并正常读到 id=1160001、length=256、原 MD5；1/3/49/51 无未决 PREPARE。r126 原文件保留夹具 AssertionError，续做结果单独标明 passed，不覆盖首次证据。完整第一组清理与第二组已承载业务目标迁移、节点缩容仍未通过，下一步安装 r127 完成态与诊断 SQL 后实际执行清理。


r127 完成态、退役清单与新的缩容诊断 SQL 已安装七节点，未改变 C 二进制和原请求 UUID；空操作完成查询、实际清单及目标逻辑 schema 与协调者匹配通过。清理首轮在保留副本验证阶段被真实55P03锁超时阻止，尚未封存或删除源。旧远程包装器将远端错误包装成P0001，使测试没有进入续做。新增 cleanup_replica_move 分阶段诊断，保留原消息、包装 SQLSTATE 与可能已提交标志；丢失原SQLSTATE时只表述55000前置条件/结果未确认，不伪造远端代码，不推断回滚。已重新安装，使用同一操作与UUID继续清理。原失败和注入开关恢复0的证据保存在 cleanup-business-migration-r127。r126 的11份证据已导出并核对SHA256。

### 2026-11-04：r128，首次安装完整性与退休身份写锁竞争

复核当前安装 SQL 时发现，更新 `replica_physical_status` 的嵌入段曾误删其后约 2086 行基础定义，包括 DTX 表、回放接口、管理远程调用和诊断视图。现有节点仍保留这些旧定义，增量安装因此没有暴露缺失。已从已提交检查点准确补回这一缺失区间，保留当前物理恢复证明和后续所有新模块；与 HEAD 的声明集合比较无缺失。在唯一临时容器 node57 的新数据库 `r128_fresh_install` 中实际执行 CREATE EXTENSION citus、pg_partdist、pg_raft 全部通过，核对必要接口、空业务元数据及 VACU 开启，原节点身份不变。证据为 `fresh-extension-r128-r4`。此前三次夹具问题分别为错误假定 node57 尚未接纳、安装共享目录路径错误、原 passfile 仅匹配 postgres 数据库；原失败均保留，没有用放松产品检查解决。测试临时凭据文件已删除且不归档。

`cleanup-business-migration-r127-r2` 先返回 source_draining（4 个在途引用），随后多次在 RLI 退休持久化阶段遇到 EAGAIN。现场 /proc/locks 表明是正常拓扑监控持有短期共享读锁，单次写锁尝试反复失利；源尚未删除，操作确认阶段仍为 route_committed。已只取消该专用清理脚本及其 SQL，保存取消时的 unknown 状态与原请求 UUID，并确认测试注入开关恢复0。

新增 `raft_retirement_publish`：在组过渡锁保护下，对原条件持久转换进行最多2秒的可中断重试，只重试 EAGAIN；每次继续校验原身份、历史和见证，同一 UUID 解析可能已完成的写入，不使用离线阻塞锁，不绕过持久化和文件同步。数据副本退休和整个节点封存均调用此路径。七个测试实例正常停止后正在编译与恢复验收；尚未宣称新清理路径通过。正常完整闭环与完整 InstallSnapshot 仍未完成，不满足部署条件。

r128 两扩展编译和 RLI 组件测试通过。正常重启时发现原 r127-r2 被取消的调用已在源49持久退休 group102013（sequence=5、原移除 UUID、FINAL=931），但清理尚未提交。`source-retirement-observe-r128` 确认 RLI=retired、无运行槽位、原物理表/身份行仍在、无清理回执、测试开关0。原恢复夹具仍等待该源作为活跃组恢复，属于错误预期；已停止该只读检查，不修改产品身份。`upgrade-recovery-r128-resume` 验证源保持退休，保留原日志已提交字节前缀，当前投票成员3/51及另组3/49恢复，旧node2退休记录不变，七节点VACU开启、无PREPARE/待收尾事务，通过。这是实际取消后结果未知和正常重启的恢复证据，不是断电证据；原请求继续清理，无新邀请或手工补元数据。r127的14份证据已导出到 `validation/evidence_r127` 并核对SHA256。

r128 清理首轮返回 replay_draining，退出事务后回放线程释放文件。第二次原请求触发真实故障点1（持久回放封存后、删表前），PG回滚后源表/身份行保留、回执不存在，RLI仍为retired；普通读取被0A000副本壳表保护拒绝。夹具错误地只接受55000，因此该轮结果保留为失败，不修改为passed。续做夹具接受已观察到的合法拒读，并额外调用 replay_enable 验证持久退休封存不能被普通回放启用撤销。

清理续做的SQL现先读取源独立RLI：仅在原组、原节点和原移除UUID已退休时省去重复的“退休前”恢复证明；真正物理DROP的固定C端点仍每次重新向协调者核实完整存活副本、目标恢复及路由证据。未退休时保留原退休前证明，RLI本身不授权删表。完整模块精确替换嵌入安装SQL，避免再次跨越相邻定义。`install-cleanup-resume-r128` 已在无管理请求在途时完成七节点安装；后两个实际回滚故障点及成功清理正在 `cleanup-business-migration-r128-resume` 验证。C二进制保持r128。

`cleanup-business-migration-r128-resume` 已通过：replay_enable 对持久退休副本返回55000；故障点2（DROP后）和3（回执写入后）均真实回滚，源表/身份行保留、无已提交回执，退休RDL/hardstate等历史哈希不变。实际 `shardpgctl cleanup-replica --operation-key move:4:0:49:51` 首次成功返回complete（117.94秒）；源物理关系、分片身份、回放槽和旧组发现行删除，原子清理回执及协调者完整副本已提交。相同请求重复保持同一回执；源正常停止时，原prepare/switch/cleanup三个CLI命令均返回历史complete、无需源探测且明确不证明目标当前健康。源正常启动后原请求仍complete，退休组无运行槽位、共识历史不变、源另一个分片身份保持，目标51的业务行及MD5不变。测试错误与产品结果分开：r128首轮仍保留过窄错误码断言的失败，续做结果单独保存。

第一业务分片的真实成员切换、路由和源清理闭环现已有证据；目标此前为空，仍不足以满足“目标已承载其他分片”的完整验收。已继续启动 `prepare-populated-target-r128`，向现已承载group102013业务的node51迁入group102012，后续仍须源49排空、节点级缩容及新的VACU提交/回滚验收。未开放缩容门禁或声明部署就绪。


### 2026-11-04：r129，已有业务目标上的接纳续做缺陷

`cleanup-files-audit-r128` 通过：按保留 locmap 核实源49/group102013的堆表、索引、TOAST及其索引的实际文件、分段及fork均不存在，持久 retired_storage 标记保留。

第二个业务组102012迁入已有group102013业务的node51时，首次RLI STAGING发布遭遇EAGAIN，第二次生成基线，第三次已写接纳回执与never-voted硬状态后在ACTIVE发布遭遇EAGAIN。第四次管理重试仅根据RLI仍为STAGING决定再次导入，被正确的历史参与检查拒绝。这是产品阶段编排缺陷，不是应该放松的历史保护。已取消仅该runner及其精确外层SQL，保留原邀请`3cc21a22-0526-497b-83e7-1a530e7d4ef3`、原操作键、全部文件和首次失败日志。没有重新初始化或手工补元数据。

新增独立接纳回执观察接口，在组过渡锁内验证RLI、回执校验和、原身份、原源与邀请。缺失回执但已有历史/seen/hardstate时仍拒绝；有回执时，准备接口续做原admit，由原C路径重新核实RDL、ParWAL、物理基线、schema及硬状态，再完成ACTIVE。观察接口本身不授予投票或清理权限。运行时RLI有界重试推广到初始STAGING/ACTIVE和learner接纳，仍只重试EAGAIN。

增加仅故障测试构建可用的接纳边界注入：回执后、硬状态后、ACTIVE后，以及硬状态/ACTIVE后的backend退出。尚未将其写成真实集群验证通过。r129首次编译在ereport宏内部引用errno失败，已保存原编译日志并改为事先保存errno；`build-r129-r2`编译和真实文件锁的3项新组件测试通过。组件测试覆盖短期锁等待、持续争用不确认且不改历史、见证缺失不重建，不能代替PG进程故障测试。首次quiesce夹具引用不存在的r129 fresh-install证据，未执行停库；修正为已有r128证据后七节点正常停止。当前正在原数据目录上启动并验证恢复，正常第二次迁移、缩容和完整快照仍未完成。


r129 正常恢复通过（`upgrade-recovery-r129`）：原已提交RDL字节前缀保持，控制组[1,2,3,49,51]、数据组102012的[3,49]+learner51及102013的[3,51]恢复；目标51/group102012仍为原STAGING、无运行槽位，新观察接口识别原持久接纳回执。源49/group102013保持已清理且退休。

`learner-admission-faults-r129` 实际验证回执后ERROR、硬状态后ERROR、硬状态后backend退出、ACTIVE后backend退出。前三者保持原STAGING及冻结的RDL/回执/阶段文件；最后一次身份成为ACTIVE但仍只有learner资格，客户端未收到成功回复。没有模拟真实断电。随后产品 `prepare_learner_storage` 首次遇到55P03，两秒锁超时；原请求续做成功返回previously_admitted_storage，没有再次导入或重建。续做夹具最后把JSON数组与psycopg2元组直接比较导致AssertionError，原文件保留；`learner-admission-verify-r129` 只补做规范化比较及原身份、回执、旧业务分片身份、故障开关0和非投票成员状态核对，通过。未重复已完成的四个故障注入，也未将原失败结果改成passed。

完整原CLI迁移准备现继续于`prepare-populated-target-r129`。重启后原基线源3失去leader，计划先由现任49使用实际领导权转交恢复原源，再续做原请求；尚未声称目标已承载业务的第二组迁移或节点缩容通过。第二组首次失败及实际源文件审计的10份证据已导出至`validation/evidence_r128_populated`，736304字节、SHA256逐一核对。


r129首次迁移续做在原源3的惰性回放尚停477、要求632时被拒绝；日志表明回放线程随后正常完成478的fileset、479的定向FULL、631的END和632的映射，约28秒后追平。没有删除告警或改动游标。r2经过真实副本证明与领导权转交使3成为新任89的leader，但夹具立即访问旧控制路由49导致P0001拒绝；r3改为等待已提交控制路由与当前任期匹配，再核验物理就绪。原失败分别保留，属于阶段异步完成时验收脚本等待不足，不等同于导入被历史错误阻断的产品缺陷。控制路由已核实为3/term89、配置579，正在核对目标既有业务分片并继续原CLI准备。

另发现容量预检只统计旧raft_group行，可能漏算独立接纳的数据组。工作区SQL已新增node_group_capacity，联合实际运行组和本地schema预留，退休且无运行槽位者不占新槽；迁移准备只增加目标尚未预留的组，避免相同请求重试重复计数。这些SQL尚未安装或验收，CLI探测仍使用旧计数，待在途迁移结束后统一接入和验证，不能记为已解决。另记录领导权转交RPC返回campaign_not_sent可能实际上已发送但回复未确认，后续须修正此结果语义及诊断；现有迁移上层会重新观察真实leader而不会仅凭该字符串切路由。

r129构建、恢复、接纳故障及续做的31份证据共1103024字节已导出至validation/evidence_r129并逐一核对SHA256；正在进行的迁移未包含在该批导出中。


验证范围补充：r129的四处接纳注入调用的是实际C接纳接口；其后prepare_learner_storage续做发生在ACTIVE已经发布之后。因此“STAGING且回执已存在时，高层准备接口选择admit而非import”这一新增编排分支仍需要在另一份新的真实邀请上单独注入并验证。不能把本次直接C接纳的成功扩大成该高层分支已验收；当前组已ACTIVE，不会为了重测回滚RLI或恢复旧文件。


r129-r3 的真实 CLI 准备已通过：原请求依次返回 await_target_restart，目标51正常停启后返回 learner_ready，再次执行仍为 learner_ready。目标原有group102013的身份与业务行校验保持；新group102012的基线FULL479/END631、ParWAL完整前缀、RDL/配置、持久回放633及当前非投票身份相互核实。原邀请及准备意图未变，没有源清理权限。正在执行第二组真实JOINT/FINAL及路由切换。

`install-capacity-r130` 已在七个隔离节点安装并验证实际组容量：目标51为[0,102012,102013]，高于旧raft_group计数；源49已清理的102013不再占用槽位。CLI改为读取同一真实容量接口；已完成add的原请求不会因后续迁入填满槽位而被误判为新加入，但超容量和未决事务仍拒绝。71项CLI单元测试通过；此类单元测试不代替真实成员协议验证，实际满容量扩容重试尚未现场验收。二进制仍为r129，容量SQL更新未重启数据库。


领导权转交的诊断修复已写入C源码，尚未编译安装或实测：管理RPC使用本次转交的有界等待预算；回复丢失后仍观察实际leader，不再声称campaign_not_sent；只有观察到目标在更高任期成为leader才返回transferred，其他节点当选或本机仅退位不会误报成功。目标必须是稳定已提交配置的投票成员。当前在途成员切换仍运行r129原二进制，不中途替换库。


第二组切换首次CLI在259.59秒返回结果未知，原移除UUID `2f767c7f-a26b-4211-9523-081e5cdec07b` 的FINAL740当时已持久但提交位置仍739。原键续做于233.54秒返回route_committed；当前源49不再投票，3/51稳定配置及检查点均740/term89。正在验证重复请求及业务读，尚未清理第二份源。该首次返回保留为未知结果，不能当作已提交或失败回滚。迁移准备及容量修复的19份证据已导出至validation/evidence_r130_preparation，1543620字节，哈希逐一核对。


验收辅助查询曾误把scale_operation的evidence列写成detail，PostgreSQL返回42703；仅影响该次只读进度观察，未执行变更，随后读取正确列。另已准备正常目标重启后的配置检查点/RDL前缀/双业务行验证，以及节点封存前已有认证连接的投票/追加拒绝检查；这些新增验收脚本尚未运行，不计作通过。


r129第二组切换的CLI和相同SQL请求均已返回route_committed，但后续目标leader读验收失败：旧C接口返回campaign_not_sent，之后600秒内目标51未成为leader，未见目标接受竞选日志，配置仍为3/51、term89、FINAL740，原源49仍完整保留。本轮失败文件未覆盖。C修复同时加入有界认证连接重试（每次仍严格核对身份）、源任期变更检查及真实竞选回复丢弃的故障开关。r131将只在当前runner结束且管理/事务排空检查通过后正常停止七个专用节点，保存原前缀并构建验证。


`quiesce-r131` 已通过：逐节点核对无在途管理操作、原生prepared与VACU pending均0、业务VACU开启，保存当前成员配置和分片/节点身份后正常停止仅该fixture的七个实例。开始r131增量构建；不重复RLI代码未变化的组件测试，后续验证真实竞选回执丢弃与持久恢复。


r131两扩展构建通过（Raft实际重编译，partdist仅SQL/CLI文件变化）；保留既有三个编译警告，未描述为零警告构建。第二次迁移的原CLI未知结果、成功重试以及后续转交失败的7份证据已导出validation/evidence_r130_switch，856701字节，SHA256逐一核实。现在只向已停止的专用fixture安装该构建，后续恢复及真实RPC故障测试尚待结果。


首次upgrade-transfer-r131仅在离线读取前缀时失败，steps=[]，没有安装或启动：夹具错误地把控制组的V3/52字节头当成数据组V4/64字节头。代码明确规定这两种格式同时存在，并非历史损坏或需升级文件。r2按组号核对对应magic/version/头长；保留首次失败和原脚本，不改任何RDL字节。后续配置重启验收的同类读取也已修正。


`upgrade-transfer-r131-r2` 通过：七个实例正常启动，所有已激活组恢复原配置/检查点，当前已提交日志前缀字节保持；分片身份和节点不可变身份保持，VACU开启、prepared/pending均0，新故障开关默认off。node47是从未接纳的准备实例，不将其强行当成投票/控制历史完整的成员。开始真实转交与竞选回复丢弃验证，源49/group102012仍待清理。


r131真实转交测试中，故障开关仅丢弃已执行的竞选RPC回复，节点51在term91实际当选，3退位，配置740/term89保持；调用观察真实领导权后返回transferred。随后夹具连接51超时，原结果保留为失败。transfer-leader-live-r131-resume不重复竞选，仅继续核实角色/路由、现任leader同目标幂等、follower自目标拒绝、真实副本证明、业务行及故障开关off，已通过。switch-populated-target-r131-resume亦通过，原切换UUID、源存储及目标既有分片身份保持，业务VACU开启且无未决事务。现在以原操作键执行第二份源清理；正常闭环尚缺目标再次重启、迁移后新事务及整节点缩容。


r131构建、恢复、真实转交及回复丢失的34份证据已导出validation/evidence_r131_transfer，共3168333字节，逐份SHA256核验通过。清理期间一次只读观察误用attempt_stage列名，返回42703；表中实际列为attempted_stage。未执行数据变更，已修正该辅助查询，不计作产品清理失败。


cleanup-populated-target-r129通过：第二组CLI首次145.04秒返回source_draining/replay_draining，原键重试112.90秒返回complete。相同SQL请求及源49正常停启后仍返回历史complete；源102012的heap/index/TOAST实际文件、身份行、回放槽与组槽均不存在，原退休RLI及RDL/hardstate字节保持，持久retired_storage与清理回执存在；已清理的102013未复活。目标51原有分片身份及新迁入业务行保持。至此“目标已承载其他业务分片”的第二次迁移—成员切换—源清理已有实际证据；还未通过整节点缩容及迁移后新VACU事务验收。


第二次业务迁移及源清理的6份证据已导出validation/evidence_r131_cleanup，共36287字节，SHA256逐份核对。membership-restart-r130已经完成目标51正常停启，并把该隔离目标容量设为实际所需3组；首次恢复观察遇55P03锁超时，原失败保留。resume仅继续原恢复观察、完整已提交前缀/配置检查点/双业务行验证及满容量add-node原请求幂等测试，不重复重启或变更成员。


目标重启续做已确认配置检查点、原提交前缀与容量3/3；实际CLI add-node --host 127.0.0.1 --port 18751在无空余槽位时于174.99秒返回0，原节点身份保持。两组业务恢复核验仍在执行。安装SQL一致性检查按23个实际函数定义逐一比对，当前node_admission、replica_move_prepare、replica_move_cleanup、node_removal定义均嵌入安装脚本；最初按整个模块连续文本比较未匹配，是安装脚本有意将add_node定义放在前面的布局差异，不是发现遗漏函数。


membership-restart-r130-resume通过：目标仅3个槽位仍完整恢复控制组和两数据组的原配置检查点、已提交RDL字节前缀及分片身份。源49两组均保持退休且无槽位，两个业务行及MD5保持，VACU开启且prepared/pending均0。group102013第一次证明在peer认证连接阶段暂时失败，原调用记录保留，原参数重试73.56秒取得完整voting_replicas_verified；未跳过身份校验或物理证明。随后真实路由同步和业务读通过。这是正常重启/保持完整前缀的配置恢复，不是完整InstallSnapshot或断电测试。开始迁移后跨两个真实worker的新VACU提交和回滚验收。


目标重启及满容量重试的9份证据已导出validation/evidence_r131_restart，共1339028字节，SHA256逐份核对。另补入business_replica_verify_r132验收：待新VACU提交/回滚完成后，对每个实际登记节点核对prepared/pending、对两数据组执行真实物理副本证明，并核对回滚没有移除旧已提交RDL前缀；此补充尚未运行，不计为通过。


r132实际业务结果：business-vacu-r129在两实际worker(3/51)完成新事务81921，COMMIT于76.11秒返回成功；紧接读取因参与者尚PREPARED且询问超时返回40001。保留原失败，不重复INSERT/COMMIT。observe-business-r129-r132核对两副本原ParWAL：协调102012的COMMIT_DECIDED位置644、带TSO时间戳决议645（CTS2600007）、FORGET650；原PREPARE642，参与组102013的PREPARE718和终局721/723。两条新业务行及MD5完整，prepared/pending最终0。进程崩溃/断电未在此测试发生。

另发现失败读取81922的两份不可反转否决票已登记，而dtx_coord_tx长期留在OPEN。当前SQL新增dtx_rejected_plan在原事务行锁下冻结已知参与集，再由实际dispatcher调用原Raft决议接口写ABORT；只接受明确false票，未以超时、缺票或SQL索引缺失推定中止，原决议路径仍仲裁已提交COMMIT。预检、退休和缩容增加协调登记检查，避免prepared/shared pending均0却漏报。72项CLI测试通过。已在唯一临时fixture安装SQL，正在观察原81922自动收尾，尚未记为修复验收通过。部署包按最终同名函数定义同步；两次编辑脚本因原安装文件保留旧同名定义而停止，未影响运行环境，随后按最终定义更新。


rejected-transaction-r132通过：原81922没有被人工重新提交或删除，由实际后台把明确否决转换为协调组102012的ParWAL651、kind2、verdict2、参与集[102012,102013]；3与51的提交前缀均包含相同ABORT。随后协调登记、分支与原路由自动收尾，三个业务相关节点prepared/shared pending/协调登记均0。修复前新增SQL预检实际拒绝这一遗留登记，修复后返回0。原81921的首次业务失败与只读观察10份文件共1494595字节已导出validation/evidence_r132_business_failure并逐份核对SHA256。开始仅续做已确认提交后的读取、新的真实双worker回滚及副本验证，未重复原INSERT。


business-vacu-r129-resume-r132已读到原81921的两条完整数据，并在两个实际worker上UPDATE、确认事务内可见修改后收到ROLLBACK成功。随后校验用的只读事务81925因协调者18751的自连接5秒超时得到08006/结果未知；未重新执行业务写入或回滚，原失败保留。resume2先等待全部登记收尾时，发现node2仍持有旧事务36867的OPEN及单份false票；该节点group102012已退休，现任3/51完整已提交ParWAL均无36867记录。原路由仍在。既有leader-only后台确实漏掉旧协调者登记，不能靠删除记录通过预检。r133源码现让原否决计划按当前路由调用实际leader的Raft决议，跨所有地址确认参与者收尾及原路由删除后才移除旧登记；旧组不再提案。尚未安装或验证。

后续审计发现需单独处理的边界（未修复、未验证）：FORGET后SQL决议索引被删除，dtx_lookup_decision/dtx_has_commit_decision只查活动索引，晚到的原决议请求可能被当作从未决定，必须从保留的已提交历史恢复终局证据/墓碑后再仲裁。不得用原已提交业务事务注入相反决议来损坏当前验收现场；先实现恢复来源和同结果重试，再验证该请求不产生矛盾记录。DtxPendingSweep原生prepared兜底尚遗漏shardpg_fc_前缀，也需修复并做真实PREPARE/重启测试。上述边界继续阻止部署结论。


r133首次SQL更新只提交了node1，node3被既有dtx_dispatch_cursor的UPDATE锁阻止，返回55P03；整节点事务回滚，原36867未变化。此为可重复升级脚本的实际锁竞争：INSERT ON CONFLICT仍锁已存在游标。初始化改为先检查可见singleton行，仅真正首次创建时INSERT，保留并发初始化的唯一约束保护，不清零游标。r2保留原失败并重新执行升级；当前仅SQL变更，未重启/替换运行库。转交接收端新增实际节点身份校验，错误集群/节点号/实例标识在调用Raft决议前拒绝。


historical-coordinator-recovery-r133-r2通过：原node2/group102012的退休RLI及Raft历史文件哈希未变，36867由现任组持久ABORT后自动删除原协调/分支登记及路由。没有手工决议或删表。business-vacu-r129-resume3-r133确认先前只读81925在3/51的ParWAL733均为同一ABORT（参与集[102012,102013]），恢复后重新读取回滚后的原两行完全一致；最终所有登记节点VACU开启，native prepared、shared pending、coordinator registrations均0。已确认的INSERT与ROLLBACK均未重复。此前resume2因这笔旧登记等待超时保留为失败，后续成功单独记录。

business-replica-verify-r132通过：两组实际voting_replicas_verified、3/51业务行及MD5、回滚前已提交RDL字节前缀均核实，源49两组仍无槽位。一次过早启动该验证脚本在前提assert处退出（没有建立输出目录或执行SQL）；随后continue-r133严格等待前提完成后运行成功。首次节点移除只执行预检，因旧add_node请求仍停citus_registered而拒绝；无控制移除、封存或Citus删除发生。对应操作键add:1dd4d518-2667-43e5-848c-a9fed74262ae:49:41a9f045-2f7e-4ab4-82a6-4d7bf48689ef保留。当前正在用实际CLI add-node原地址续做，需重新验证已提交身份、稳定成员及元数据后才能进入complete，不能手工修改操作表。


r134原add_node首次CLI在连接协调者前超时，SQL未发送；保留失败日志。使用已有--connect-timeout 20参数续做后158.14秒返回0，同一操作键从citus_registered进入complete，原created_at、节点身份、控制配置及源退休历史保持，未重建任何副本。CLI新增对psql连接建立失败与执行期/嵌套RPC超时的区分，73项测试通过。remove-node-protocol-r134随后全部真实预检通过，仅CLI能力门禁尚闭；夹具误用SELECT shardpg.remove_node而非公开SELECT * FROM形式，被独立语句解析器以25001拒绝，未执行成员变更。CLI源码本身已经使用正确形式；仅修正新的r2夹具，不放宽解析器。

第二阶段后续修复已开始写入工作区但尚未编译、安装或验证（不能计作当前r134运行版本）：新增dtx_outcomes.sql，由RDL提交界限内的ParWAL重建终局/时间戳及FORGET后的保留证据，SQL缓存和独立重放游标同事务提交；接入仲裁、时间戳重试与原生prepared收尾查询。已加入shardpg_fc_原生prepared兜底。当前隔离运行库仍r131、数据库事务SQL仍r133-r2；在途缩容测试不会更换这些库或SQL。后续需检查询问与peer决议路径、实际旧历史导入、同结果/相反请求重试、回滚及重启后恢复，再构建验收。


r135节点49缩容协议完整验收通过：原请求fde12bf8-73f9-45a2-baed-fc8f26912ddc的JOINT670/FINAL671及RNI退休672已恢复核对，存活成员1/2/3/51的控制配置、身份撤销、Citus、节点映射、路由和实际副本均一致。目标封存前建立的认证连接，在封存后及正常重启后均不能投票或追加，硬状态/见证/控制RDL字节未被拒绝请求改写。目标离线时，实际CLI remove-node及两组cleanup-replica原请求均code0；重启后仍保留原退休seal和同一请求结果。首次r134-r2在FINAL提交而目标应用未完成时安全暂停；r135新增精确身份、UUID、FINAL及应用进度的有界等待，原键续做成功，未人工快进或删除记录。该结果验证SQL协议及CLI已完成重试，首次CLI移除仍待验收。仅这一guarded流程将改为核对现有C能力及真实控制历史，旧单步迁移/数据组通用能力不开放。


r134/r135的40份原始结果和失败日志已导出validation/evidence_r134_r135，共4686485字节，逐一SHA256核对。r136实际CLI node57首次预检未通过，报控制leader近期多数派应答不足；未发起成员变更，原日志保留。代码审计发现group_quorum_alive_excl在可能耗时的身份恢复之前取now，之后较新的成功ACK会被ack<=now误拒；修复在日志锁内与ACK同时采样时间，针对并发ACK的真实选择器组件测试通过，尚待实际CLI复测。

第二阶段r137源码补充：恢复用的ParWAL读取明确区分缺失与非DTX记录，并与CRC校验的已提交RDL描述符中info/flags及完整载荷逐字节比对，避免只凭可变物理文件或SQL缓存重建终局；全前缀/别名序号连续性由RDL恢复接口检查。晚到的COMMIT完成请求须保持原协调组和已选择的参与集。事务询问绑定控制RNI中的四字段身份，并支持最长127字节地址、最多32个候选，不再静默截断为63字节。上述C/SQL尚未安装；准备先排空及正常停启专用fixture构建r137，不重复业务INSERT或手工清理历史。


quiesce-r137首次在node3身份观察返回55000后停止，steps=[]，没有停机或安装；日志保留。r2按原历史重试观察并区分已封存node49的退休状态接口，成功核对七个实例prepared/shared pending/协调登记均0、VACU开启、稳定配置及原身份，然后正常停止全部七个专用实例。源49退休seal保持。开始r137构建；73项CLI测试及DTX refresh边界组件测试通过，宿主无cc的组件启动失败单独记录，实际C组件在专用容器内运行。组件测试不能替代真实集群验收。


r137构建通过并已启动七实例、逐节点安装匹配SQL，恢复观察仍在进行，尚未通过。发现节点退休后身份恢复新增的retirement_prefix_valid逐条调用rdl_get，每次重新核对文件所有权，导致每次认证都重复大量路径检查；控制选举在本专用容器内出现36～45秒tick，超过30秒选举时间。r138工作区将该处改用完整、前后核对所有权的rdl_visit_committed遍历，保留全部记录、CRC、JOINT/FINAL和原UUID检查；新终局恢复接口也改用同一遍历避免逐条路径扫描。此优化尚未构建/安装，不改在途r137实例，不把运行缓慢归因成已证明的磁盘损坏。


r137的恢复观察在控制组持续未稳定选主时主动结束，仅结束自身只读观察客户端，未终止数据库进程/业务事务；证据recovery-observation-interrupted-r137保留当时各组状态和日志，upgrade-outcomes-r137不记passed。r138再次排空并正常停启专用七实例，四项实际组件（RNI完整回放/退休与替换验证、前缀遍历、真实多数派存活选择器）及两扩展构建通过。upgrade-prefix-r138通过：控制组稳定leader1、提交/应用678，保留原配置671；全部原配置检查点、已提交RDL字节前缀、分片和节点身份保持，49的退休seal保持，VACU开启且所有事务登记清空。完整源码哈希已留档。开始真实终局历史验证，尚不能把新DTX实现记作已验收。


outcome-history-r138通过：3/51的原业务81921均从独立提交RDL及逐字节匹配的ParWAL重建chosen644、DECISION645/CTS2600007、FORGET650。双方已无活动dtx_decision行，仍能通过本地及身份绑定网络查询返回同一COMMIT；错误节点incarnation拒绝，未知事务返回未知。实际事务内删除缓存/游标、从原日志重建再ROLLBACK，原终局及Raft/ParWAL历史保持。随后迟到ABORT返回原COMMIT、不同候选时间戳的record_commit返回原2600007、complete_commit和choose_commit重试保持，未追加矛盾DTX记录。原INSERT/ROLLBACK未重复。fresh-extension-r138也通过：新数据库从安装包创建三扩展及新RDL/终局接口，原节点身份保持。开始实际CLI节点57加入—重复—移除闭环。此前构建/失败/重启的62份证据5641066字节已导出validation/evidence_r136_r138_recovery，SHA256逐份核对。


r138实际CLI node57预检通过，首次add-node已完成真实控制成员加入及Citus登记，原操作键complete；最后设置自定义显示名时接口被独立语句解析器拒绝，CLI返回1。该失败是产品接口不一致，不能把节点当作未加入或再次初始化。r139只将set_node_name加入固定管理函数及三个值参数白名单，并把CLI改为SELECT * FROM形式；不授予原生业务提交例外。73项CLI测试通过，正在正常停启及原请求续做，随后真实首次CLI缩容。

另有r140源码修改尚未安装/验证：活动决议投影改由RDL绑定的canonical outcome修复，已越过的旧投影游标不再掩盖零PLSN伪行；有效查询排除零PLSN回退行，分发读取canonical终局，FORGET追加前重新核对原始决议及完整参与者ACK。修改不触及当前在途CLI运行库。需要真实缓存故障、回滚和新VACU业务验证后才能计作验收。


r139重启和六类管理调用边界测试通过。实际CLI原add-node重试175.47秒code0，自定义edge57在控制日志686应用到五成员；再次相同请求184.33秒code0，原配置681及身份不变。首次remove-node预检通过，移除命令224.03秒返回identity_retirement结果未知，原UUID ef6dfc6e-c9a2-4d92-b928-2ddfe41a2d1d保留。随后只读观察确认JOINT687、FINAL688及RNI退休689已经提交，目标本地seal为688/term354；没有重做或人工补状态。首次续观在其他节点读请求状态遇55P03，未发起管理变更。

r139补充SQL修复正在唯一fixture安装：目标已seal时预检使用其不可变退休证明，协调者核对四字段身份、原端点和移除UUID；存活节点仍必须是active。退休请求返回未知或传输错误后，有界观察实际committed RNI再进入后续阶段，超时诊断保留原回复。修复没有恢复封存节点投票资格，也不删除/跳过成员日志。原CLI缩容续做尚未通过，不能将日志689已提交写作元数据删除完成。

r139原请求缩容续做已通过（cli-node57-r139-resume2）：实际CLI的remove-original-retry与remove-repeat均返回0，原UUID、操作键和created_at不变。四个存活成员均为稳定配置688、投票集[1,2,3,51]，身份历史689保持节点57退休；Citus、node_map和路由不再引用57，原本地退休seal保持，事务登记清空。此前已提交但答复未知的请求得到实际续做，没有手工补进度或清理元数据。至此已有真实非默认节点准备/加入、两个非空业务分片迁移至同一目标、源清理、目标重启、VACU提交/回滚和实际CLI节点退出的分段验收证据；初次流程出现的产品失败与修复重试仍分别保留，不能表述为全流程首次无故障通过，也不代表故障矩阵或完整快照安装已验收。

r138/r139终局恢复、CLI首次失败、原请求续做及最终缩容的80份文件共6636708字节已导出validation/evidence_r138_r139，逐份SHA256核验通过。r140已在唯一临时容器开始正常停止、构建、恢复及新业务事务验证；结果未产生前不计通过。

r140构建及upgrade-delivery-r140通过：七实例正常重启后原配置检查点、已提交日志前缀、节点/组身份和49/57退休seal保持。delivery-projection-r140在故障注入前把非阻塞dtx_refresh的busy=false误当失败，属于测试夹具预期错误；r2改为有界等待后通过。原81921的FORGET后终局仍是COMMIT/2600007；事务内注入旧版零PLSN缓存后，虚构决议不出现在有效查询，ACK不追加FORGET，投影修复后ROLLBACK保留原终局和提交位置，两副本一致。

fresh-extension-r140在node2新数据库r140_fresh_install执行CREATE EXTENSION citus时失败（3F000，当前数据库无partdist schema却尝试查询旧分片18038）。保留原数据库和失败日志，不重新建空节点规避。源码核实共享fileset枚举缺少数据库过滤，DROP扫描也只凭OID查询当前数据库目录；同时捕获/补扫映射只用relNumber，存在跨数据库/表空间同编号误匹配问题。r142将映射改为完整RelFileLocator，DDL枚举及DROP通知核对数据库；启动只从保留的完整fileset恢复物理身份，不从缺少数据库字段的checkpoint猜测。保留单实例单ShardPG管理数据库限制，普通其他数据库应不触碰现有分片。

r141/r142补齐DtxApplyDecisionByDtxid的部分失败返回，SQL投递失败保留未决登记；原生prepared恢复在真正子事务内执行并检查全部本地判决，异常回滚后不继续尝试收尾；决议/时间戳询问使用身份校验连接和有界RPC，prepared扫描限定当前数据库。VACU原有DtxFinishPrepared亦检查pending，这些改动不是声称原故障已经越过了该最终保护。新增仅故障构建可用的投递失败/模拟ENOSPC开关，默认关闭。实际函数组件测试与两扩展构建通过，但尚无真实预备事务故障验收。r142正在正常停启，随后在原失败数据库重试安装及新业务事务验证；native_delivery_fault_r143脚本已准备，尚未运行。

### r142–r145：实际新库安装恢复、退主可用性阻塞与继续验证

`fresh-extension-r142-resume` 在此前失败的同一个 `r140_fresh_install` 数据库中通过，没有 DROP/重建数据库。实际安装 citus、pg_partdist、pg_raft，原受管数据库节点身份保持，新的普通数据库没有串用原分片的物理捕获键。物理捕获索引以完整 RelFileLocator（表空间、数据库、文件号）为键；仍只支持每个实例一个 ShardPG 受管数据库，不能将本次测试表述为多受管数据库支持。

`business-vacu-r142` 和 `business-vacu-r142-r2` 都在发送业务 BEGIN/INSERT 之前失败，未产生待查证的新业务提交。首次测试选用了尚未收敛的控制路由；续测等待实际数据组 leader 和协调节点路由一致，随后发现节点 51 的控制日志仍落后（观察时 697 对其他节点 702），因此节点 51 尚未收到退主通知，仍保留“已升主”标记，物理回放拒绝继续。保留 `demotion-observation-r145.json` 与 `control-lag-observation-r145.json`，不能把这一错误直接解释成数据损坏，也不能手工删除标记。期间确有离线目录编译与活跃集群争用 CPU；后续构建改为先正常停止专用测试实例，再编译、启动和验收。

r144 修复 native PREPARE 恢复时向本节点询问协调决议的连接路径：远端继续使用已验证的 Raft peer 连接；本节点采用独立回环 SQL 连接，并核对 ACTIVE、集群 UUID、节点号、PG system identifier 和 incarnation。它不放开 Raft 的 self-sender 禁令，也不改变业务 VACU 提交协议。真实编译与连接分支组件测试通过；集群恢复检查仍在执行，不能将脚本存在记为故障测试通过。

r145 新增配置状态等价校验优化：在完整配置形状/身份校验后，比较所有被编码的字段，避免在每条普通日志的状态推进上重复构造两个快照并计算 CRC。磁盘/网络解码的 CRC、身份、配置来源及多数派验证保留。逐字节差分测试将生产校验结果与原规范快照序列化等价关系比较，包括未使用数组、非法计数及失败不修改状态，已通过。真实控制日志副本上的性能对照、完整组件回归、重启恢复和业务复测尚待执行。

下一轮真实业务夹具同时等待所有四个活跃控制成员的提交/应用位置及路由收敛，再做双 worker 的 VACU COMMIT/ROLLBACK；随后才注入决议投递失败、模拟 ENOSPC 和 PREPARE 后进程崩溃。`native_delivery_fault_r143.py` 尚未实际注入，不能宣称故障恢复已通过。此前 r139 正常扩缩容、真实迁移和源清理证据仍保留，但最新恢复后业务复测未通过；完整 InstallSnapshot/压缩后恢复及全面故障矩阵仍未完成，不满足部署条件。

r144 的只读验证被明确取消并保留 `observer-cancel.json`、`KeyboardInterrupt()` 和日志尾部：取消时已结束逐组收敛循环，正在最终逐节点身份核对，因此不能宣称完整恢复通过。没有取消业务写入或管理成员变更。随后 `quiesce-r145` 核对七节点 VACU 开启、native PREPARE/共享 pending/协调登记均为零、原配置稳定，再正常停止原实例，保留所有数据和独立历史。

`profile-identity-r145` 在停止后的 node51 控制日志副本上调用实际身份重放实现，10 次完整恢复的结果和修改前账本逐字节一致；旧版 0.217 秒、新版 0.459 秒的单组墙钟测量不支持提速结论，包含文件同步和调度波动，不能作为集群性能或安全验收。`build-r145` 的七项成员状态/配置编解码/状态机/真实 RDL 重放/身份退出验证/成员请求协议回归，以及两个扩展编译全部通过。`profile-runtime-r145` 三次真实节点身份查询耗时约 1.24、0.18、0.84 秒且身份一致；未达到附加调试器阈值，没有 attach。新集群验收仍在进行。

r142–r144 的 81 份结果与有界日志已导出到 `validation/evidence_r142_r144`，总计 6,223,996 字节，逐项 SHA256 核验通过。归档不含 PGDATA、口令文件或实体数据文件。

### r145–r147：业务超时的原结果核实与恢复负载修复

`upgrade-membership-r145` 完整通过：七实例正常启动后原身份、退休封存、成员配置及配置检查点保持，已提交 RDL 前缀逐条哈希一致。`business-vacu-r145` 等到全部活跃控制成员的路由和提交/应用位置收敛后，两个数据组分别取得真实物理副本证明；验证中出现的锁超时与认证连接失败均保留。随后事务 94209 实际执行两个非空业务 INSERT，但 COMMIT 于约 84 秒返回 08006/结果未知，不能计作业务通过。没有重发 INSERT 或人为提交/回滚 prepared。

`observe-business-r145-r146` 从两节点的已提交前缀及对应 ParWAL 核实：协调组 102012 的 PLSN 687 为 PREPARE，689 为 ABORT 决议，691/693 为分支中止记录；两副本 canonical 查询均返回 ABORT/0。另一组的原 PREPARE 与中止记录也一致。native prepared 和共享 pending 已清空，原协调登记一度仍在。`dispatch-recovery-r146` 安装 SQL 后观察到原 94209 登记和路由均由正常后台清除；随后的数据核对 SELECT 产生新只读事务 94210，又遇 prepare 超时，因此整项测试保留为失败，不能以原事务收尾替代业务验收。恢复进程对未知参与集的历史 ABORT 保留终局，没有伪造完整参与集或 FORGET。

本轮新增源码修复（不属于检查点提交 47195c5）：

- 原生准备事务恢复使用身份绑定的独立本机连接，以完整 CommandComplete/ReadyForQuery 确认收尾；有界等待采用配置中的 prepare 预算。明确错误和结果未知不再继续补写后续记录或打印“已闭合”，下一轮核对原 GID 与 canonical 决议。SQL 字面量按 libpq 转义。
- 本地主副本历史及交接文件集证明改用持锁的完整范围遍历；仍逐条解码、重放成员配置和核对任期/本地写入权限，在范围前后检查文件身份，不再逐条重复文件身份系统调用。物理基线、ParWAL 字节及最终状态复核未移除。
- dispatcher 每类每轮至多处理一个候选，失败也推进公平游标；尚未 FORGET 的历史终局在确认投递后仍周期重访。新增重试时间仅为调度提示，回滚或丢失会提早重试，不能授予 ACK、决议或源清理权限。新协调登记绕过历史重试延迟。后台轮询由 250ms 调整为 1s。路由删除答复未知时保留协调登记，继续原请求。

`quiesce-r147` 正常停止七个专用实例，未修改其他环境。新构建的 7 项组件测试和两个扩展编译通过；组件涵盖原生/SELECT 应答边界、身份连接选择、真实 RDL 交接查询、本地主历史任期/成员边界及配置重放。它们不能替代真实 prepared 崩溃或断电验证。现有未使用函数和缩进编译警告仍存在。r147 正在原数据目录中恢复和复测，结果未出前不记通过。

只读性能诊断尝试仅针对自己在临时 node3 打开的 backend 附加调试器，容器拒绝 ptrace，未取得栈，也未更改宿主或容器的 ptrace 设置。r145/r146 的 53 份结果和日志已导出 `validation/evidence_r145_r146`，共 3,615,063 字节，逐项 SHA256 验证通过。真实准备事务故障注入尚未开始；完整 InstallSnapshot、迁移基线源切主后的自动续做、旧数据升级及受控重新加入等仍未完成，当前不满足部署条件。


### r147–r151：真实 PREPARE 超时与旧告警自动恢复接线

`upgrade-recovery-r147` 完整通过：七实例原身份、成员配置、配置检查点、已提交 RDL 前缀及两个退休封存保持；94209/94210 均从两副本保留历史读到 ABORT/0，遗留登记完成收尾。`business-vacu-r147` 在两个数据组均通过实际物理证明、路由一致后开始新事务，事务内确认上一轮 94209 的业务行不存在。新 INSERT 的 COMMIT 约 55.73 秒返回 08006，原事务号 98305、协调组 102013。该测试失败，没有重发 INSERT，也没有进入原生 prepared 故障注入。

`observe-business-r147-r150` 核实两份原历史一致：102013 的 PLSN 766 为 PREPARE，768 为 ABORT 决议（参与集 102012/102013），770 为分支中止记录，772 为 FORGET；两副本 canonical 均为 ABORT/0。102012 的 PLSN 705/708/710 为原 PREPARE 和中止记录。原生 prepared、共享 pending、协调与分支登记均自动清空。等待现场有独立日志锁等待，日志显示 follower 的一次批量接收约 6.51 秒，超过当轮 5.6 秒 RPC 预算；未收到确认没有被计票。尚不能把这一条耗时观察当作完整性能根因。

只读 `observe-replay-r150` 发现两个副本保留着 07:11 的旧复制挂钩告警：node3/group102012 与 node51/group102013。其回放槽已 armed，未报告损坏或 failed，但旧后台反复选择重新供给基线，没有走现有的完整保留日志/物理页/事务结果对比恢复接口。新代码先核对稳定投票配置与目标的四字段身份；仅对这一明确的旧告警调用完整证明接口，并重新检查回放健康。回复必须是完整单一结果和 ReadyForQuery，断线/超时仍保留原副本、按结果未知续做；证明不足不得清除告警。若带告警的副本自身当选 leader，扫尾也会为它排恢复任务，而不只查远端。

r150 两扩展编译和新应答边界组件测试通过，正常重启恢复检查通过。但真实调用 `local-warning-gap-r150` 首先命中新 SQL 的字符串引号错误，因此这项调用记作产品失败，不能算恢复成功。引号错误和本机 leader 的调度遗漏已在后续源码修正，r151 正在构建、重启和真实自动恢复观察；结果未出前不记通过。新测试没有调整 PREPARE 预算、修改 peers 或人工删除告警。组件测试使用 libpq 替身，只证明本地应答处理，不代表网络故障和持久化验收。

迁移准备的工作区新增修复：目标已经持久保存原接纳凭据时，允许保持原基线来源/节点身份/邀请 UUID，向当前真实 leader 验证并继续重启验证。凭据尚未保存、当前配置不再含原 learner，或者来源身份变化时仍拒绝并给出诊断。此 SQL 已随 r150 安装到唯一临时集群，但新的接纳后换主迁移验收尚未运行，不能计为通过。

r147 首次失败、两次只读观察及 r150 构建前记录共 54 份、3,113,875 字节已导出 `validation/evidence_r147_r150_preparation`，逐份 SHA256 核验通过。归档不含密码或 PGDATA。新增验证脚本已安排原请求接纳 node47、两个非空分片准备、接纳后换主重试、真实 JOINT/FINAL 与重启后的配置检查点核对；这些脚本尚未开始执行。完整故障矩阵、完整 InstallSnapshot、通用旧目录升级/受控重入仍未完成，当前仍不满足部署条件。


### r151–r152：恢复失败证据与有业务历史的副本核验

r151 原目录重启验收在连接节点 51 时超时退出（SQLSTATE 未返回），不是日志损坏结论，后续业务、成员变更和清理未执行。其已完成观察仍保留：原身份与稳定配置未变。进一步运行日志显示两个问题：单副本旧组反复尝试需要独立副本的证明；静态完整页镜像证明明确不支持基线之后的业务页/事务状态变更。两类情况不能通过删除 `diverged` 或重写物理页解决。

r152 实际源码新增：后台恢复工作者和扫尾查询采用有界完整回复读取；单个任务只尝试一次，由维护扫尾重新发现未完成工作，避免长时间占据队列；本机告警不再跳过其他分片的远端检查。证明入口在物理锁/同步前先拒绝缺少至少两个稳定、完整应用投票成员的配置。静态镜像失败输出分片、实际 PLSN、基线 FULL/END 和最后事务状态位置。

新增 `handover_peer_observation` 与 `pg_raft_group_reconcile_handover_warning_from_peer`，供带旧告警的当前 leader 使用。它要求所有投票副本的身份、完整 RDL/ParWAL、基线、配置和恢复位置成立，物理文件、模式及行引用的事务状态摘要全部相同，并至少存在一个无告警、持久回放位置等于同一物理边界的正式 follower。不能用另一个 leader 的未回放尾部替代该证据。最终重新核对本机任期/配置/提交及物理摘要后，才由原受控入口同步保存证明、归档原告警；不修改页面、日志、游标或成员。双边都有告警仍需原完整镜像证明或其他已验证恢复路径。此接口不会开启任何成员能力门禁。

r152 两扩展编译及完整回复组件测试已通过。原目录恢复、实际错误注入、自动告警恢复和后续 VACU/成员切换仍在执行，不能将这些源码写成已验收功能。配置快照仍是保留完整前缀的检查点，尚未实现完整状态 InstallSnapshot。之前 r150/r151 的运行失败、只读观察、正常停止及 r152 构建记录共 56 份、4,208,584 字节导出至 `validation/evidence_r150_r152_preparation`，逐份 SHA256 核验通过。没有导出密码或 PGDATA；仍不满足部署条件。


### r152–r155：真实终局元数据差异、回滚回调顺序与检查锁修复

r152 原目录恢复通过。物理证明的 8 项实际负向注入（两个分片分别注入页面、文件长度、事务状态及远端检查错误）全部保留原告警；首次 r152 检查因夹具没有容忍锁超时而失败，r2 容忍瞬时锁冲突后完成上述检查。关闭故障后自动恢复等待 1200 秒仍失败，不能记作恢复通过。后续业务、node47 接纳、三投票成员故障测试没有开始。

只读诊断保存四份堆原始字节；两副本堆只差本地 TOAST owner，现有规范化已涵盖。真实差异是行引用的已回滚事务 CLOG：102012/xid36865 与 102013/xid32769 的 start_ts 在来源副本为 2600014、另一副本为 0，其他槽字段相同。进一步读取原 ParWAL，确认普通 ABORT 标记缺少分片 xid 与 TSO start_ts（只有本地墙钟）；不能声称这些缺失字段可由原标记恢复，也没有直接改 CLOG 文件。保留全量比较与告警。

本轮新增修复：ShardXid 的 ABORT 回调在清空 xact_map 和 TSO 前，按原有固定上限保留标记所需身份；稍后 PartWAL 回调用该上下文生成 ABORT，事务结束清空，未更改 PRE_COMMIT/PRE_PREPARE 顺序。这个内存副本仅延长回调寿命，不是持久恢复来源。COMMIT/ABORT 的实际回放同时写入记录携带的 TSO start_ts，而不是只依赖先前 PREPARE；保留已有 prepared 身份，已有非零 start_ts 冲突拒绝回放。

恢复观察在 AccessShare 之后等待 AccessExclusive 的锁升级曾出现 40P01 死锁。物理页和镜像检查改为条件获取排他锁，争用返回 55P03 并让整条管理语句重试，不再带共享锁等待升级。原前缀、页面和终局验证保持。另补充旧镜像证明的廉价前置拒绝，以及 peer warning 字段必须显式存在的校验。

r155 三项组件测试与两扩展编译通过。回滚标记测试实际执行生产函数，覆盖 256 分片、清空原缓存后的标记、跨分片/跨事务不串用与显式事务号；终局测试覆盖正确字段、冲突拒绝和模拟同步答复未知后重新同步。r155 首次构建在测试脚本抽取多行宏时失败，修正夹具后通过，未隐藏首次记录。七个专用实例已正常停止并保留原文件，正在安装和重启验收。尚未证明旧状态差异恢复、真实业务复测或全面故障安全；仍不满足部署条件。


### r155–r156：受控共识修复接线（验证进行中）

r155 原目录正常重启验收完整通过：七节点原身份、配置检查点、已提交 RDL 前缀及退休封存不变，历史 94209/94210/98305 均保持 ABORT/0，原生 prepared、共享 pending、协调登记为空。锁回归首次被 Citus 的直接 shard LOCK 防护拒绝，属于夹具准备失败；续测在 node3 的真实读锁下得到预期 55P03、连接继续可用、原告警不变。第二目标启动后是受保护的副本壳表，零行 SELECT 也被产品正确拒绝，整项双目标夹具保留为失败；不能记为两节点全部通过。没有关闭副本访问防护。

r156 对旧版普通回滚的 start_ts 缺失新增专用恢复路径：当前 leader 与全部当前投票成员先核验身份、完整 RDL/ParWAL、配置/恢复坐标、文件模式、物理页及完整事务状态。辅助摘要只为判断是否允许提出修复，限定现有终局为 ABORTED、global_xid/parent_xid/commit_ts 都为零、远端 start_ts 为零或与来源一致。不同非零时间戳、其他状态字段、页面/长度、解码能力不匹配均拒绝；该辅助摘要不能归档告警或授权成员变更。

允许后追加新的 ParWAL CTRL_ABORT_METADATA 记录，通过现有独立 RDL 持久化与多数派复制。它选择来源现存的启动时间作为本次共识修复值，不冒充从旧 ABORT 标记恢复了不存在的字段。目标只在已提交回放中补齐缺失值，重试允许同值重新同步，不允许创建终局或修改其他槽字段。节点/组代际、任期及稳定配置约束贯穿追加。失败时保留原告警，下一次沿同一日志记录恢复；只有完整摘要重新一致后，才走原持久证明及告警归档入口。没有改 peers 或放开成员能力函数。

此实现已经接入旧告警后台恢复；直接 SQL 发射函数要求内部已核验许可，普通超级用户调用也不能绕过前置证明。对带 MultiXact 的堆引用，比较明确拒绝，尚未支持其完整事务状态证明。r156 组件回归及两扩展构建通过，最终补齐策略对缺失摘要和无可解释差异的拒绝后再次构建通过。正在原目录重启，随后用保留的真实差异验证生产策略、回放写入前/持久写入后错误和同条记录续做；这些实际测试尚未出结果。没有宣称真实断电验证。

r152 至 r155 构建前的 40 份记录已导出 `validation/evidence_r152_r155_preparation`，共 2,570,023 字节，SHA256 全部核验。仍未满足部署条件；正常迁移闭环的后续新验收及三投票成员 PREPARE 崩溃测试要等待此真实恢复完成。


### r156–r157：日志锁竞争误封存修复

r156 原目录恢复已通过，但后续真实修复预检得到 NULL，并非单纯夹具问题：node3 和 node51 的组 102013 都在永久 manifest 文件锁被短暂持有时收到 EAGAIN，`raft_journal_open` 把它当成完整性/I/O 故障，永久设置硬状态失败。首次失败日志、NULL 观察和被中断的只读重试均保留。尚未提出元数据修复记录、未进入回放错误注入，也未执行后续新业务或成员切换。

r157 新增结构化打开结果，仅实际 flock 争用设置 lock_busy。运行路径释放内部 LWLock 后可中断地等待，重新取得身份与提交下界，再重新打开并完整验证；等待期间不确认日志、不计票、不推进位置。读写/文件同步/目录同步即便同样返回 EAGAIN，也仍是持久化失败，不能按竞争重试。真实文件锁与生产打开函数的组件测试通过，涵盖 manifest/data 两种锁、取消、保留原提交字节，以及 EAGAIN 同步、EIO、损坏和缺失历史仍拒绝。两扩展编译通过，七实例已正常停止后正在原目录恢复；没有人工清共享故障位或改文件历史。

该修复的实际 SQL 取消/释放恢复、旧 ABORT 元数据共识修复及后续业务闭环仍待验收。当前不满足部署条件。

r157 原目录恢复验收通过：全部原节点/组身份、稳定成员及配置检查点匹配；原已提交独立日志前缀保留；94209/94210/98305 的历史中止终局不变；未决事务为零，VACU 保持开启；49/57 退休封存不变。`journal-lock-live-r157` 的实际测试也通过：在 node3/102012 和 node51/102013 上分别持有真实 manifest flock，确认等待期间日志文件不变，释放后原调用恢复；持锁期间 statement_timeout 返回 57014，同一连接后续可用，组无永久故障，所有业务副本重新对齐，无需再次重启。它验证文件锁与 SQL 取消，不等同于进程崩溃、ACK 故障或真实断电。

r155–r157 构建前后与首次失败的 75 份证据已导出 `validation/evidence_r155_r157_preparation`，共 5,374,444 字节，逐份 SHA256 校验通过。共识元数据修复的真实回放错误测试正在进行，结果仍待定。


### r157–r158：真实策略 SQL 错误与修正

`abort-metadata-recovery-r157` 取得四份实际物理观察后，在准备生产策略 SQL 时失败：JSON 箭头表达式后直接接减号，运算符优先级使 PostgreSQL 尝试解析 unknown - unknown，返回 AmbiguousFunction。这是产品 SQL 错误，不能归类成夹具错误。失败发生在所有修复追加和回放注入之前；原告警保留，观察故障恢复为 1，回放故障为 0。

r158 为提取出的 fingerprint 加上明确括号。`abort-metadata-policy-r158` 使用实际 PostgreSQL 执行修正后的原生产表达式，对上述四份真实观察进行 18 项正反向检查，全部通过。这里仅验证策略 SQL；并未宣称共识修复、回放错误或告警归档已经通过。七个专用实例随后正常停止，正在构建并安装修正后的运行路径。

r158 原目录重启通过。重启后 102013 一度由 node3 当选，测试用现有协议转交到 node51；退主回放标记由正常控制日志应用清除，中间的角色/尾部未追平错误均保留，没有人工改标记。新现场四份物理观察及安装后的 18 项策略检查通过，直接 SQL 发射被内部许可校验拒绝。

实际修复已分别追加 PLSN 719（102012）和 782（102013）。写入前错误测试通过，原告警和缺失值保持；持久写入后错误在两个节点均实际触发，原告警检查仍通过。随后测试断言错误地要求整条记录的所有槽都已完成，导致 `abort-metadata-recovery-r158` 记为失败：实际 fault=2 在第一条槽写入并同步后即报错，记录分别有 2/3 条槽，缺失槽在最后。该失败不能改写为整项通过，也不能当作产品丢失持久写入。清理测试故障后，后台已沿原记录自动完成修复并归档原告警。正在单独验证每个记录的已提交 RDL 描述符、完整原前缀、所有槽、持久完整比对证明及重复请求不新增记录；没有回写旧数据来重造失败。

`abort-metadata-resume-r158` 已通过独立续做验收：四份实际副本各保留一条原修复记录，PLSN 与已提交 RDL 描述符及原始 payload 逐一对应；原已提交前缀的任期及内容保持；2/3 个槽均为各自应有的 ABORTED 和时间戳，其他字段不变；原告警内容的 SHA256 与归档一致，证明包含至少一个无告警 follower 且全部物理指纹相同。实际在线投票副本核验和重复修复调用通过，后者返回 no_warning，未追加第二条记录。所有测试故障为零、未决事务为零、VACU 开启。保留先前错误断言为失败，仅将该续做检查标为通过。整条多槽记录完成后的回复丢失未测试；这里的真实错误发生在第一槽同步之后，不能扩大解释。后续新 VACU 业务验收已开始。


### r159：真实 COMMIT 的前台索引刷新缺口

`business-vacu-r151` 在两个真实参与节点执行 INSERT 后，客户端 COMMIT 返回 08006：`dtx_record_commit` 未找到原协调分片和参与集对应的 COMMIT 选择。不得将该错误当成回滚，也没有重新发送 INSERT。原事务 102401 在两份协调副本上保留同一历史：PLSN 724 为 COMMIT 选择，725 为带原时间戳 3100003 的决议，729 为 FORGET；prepared、pending 和协调登记自动收尾。两行 1510001/1510003 的 256 字节长度及 MD5 均与原测试一致。自动提交的跨分片查询也复现相同错误；随后通过显式 BEGIN/SELECT/ROLLBACK 读取原数据，并等待该只读事务的登记自动清空。初次数据检查过早要求异步登记已经清空，因此夹具断言失败，后续仅观察原收尾完成，没有删除登记。

生产代码存在确定的语义缺口：`dtx_refresh` 是后台使用的非阻塞接口，认领位繁忙时返回 false；前台 `dtx_record_commit` 忽略其返回值，将尚未刷新的 SQL 索引当成完整依据。`dtx_choose_commit` 也只在选择前刷新旧前缀，新 kind 6 达到多数派后仅更新投递表。因此新增 `dtx_refresh_required`，前台必须等待同一复制认领位，成功重放独立 RDL 所界定的已提交 ParWAL，或者返回可诊断错误；后台仍保持非阻塞，不接管未提交尾部。新 COMMIT 选择在自主请求返回前同时更新可重建的 canonical 索引。索引事务失败不能抹去已持久化的共识记录；恢复仍从原前缀重放。协调分片、参与集和先选择后分配时间戳的限制保留。

原失败、原决议和数据核对共 14 份结果/日志归档至 `validation/evidence_r159_original_outcome`，1,340,794 字节，SHA256 全部核验；不含密码或 PGDATA。新增实际锁竞争验收使用正常 SQL 行锁阻塞重放，不修改任何元数据：验证后台跳过、前台等待/取消、原请求返回同一 CTS、非 leader 拒绝及不同参与集拒绝。源码组件测试已通过，但它使用 PG/network 替身，不能替代上述集群测试。r159 正常停库完成、隔离构建及后续实际验收继续中；这些未完成步骤不记通过，仍不满足部署条件。


r159 后续结果：两扩展编译通过；首次 SQL 安装误触发 Citus DDL 分发，被 VACU 的无数据分片分支检查拒绝，记为升级夹具错误，未执行任何业务写入。原七实例保持运行，改为逐节点 `BEGIN; SET LOCAL citus.enable_ddl_propagation=off;` 安装同一组固定函数定义，未关闭首分片业务流程，也未重做编译或重启。`upgrade-recovery-r159-resume` 完整通过，原身份、退休封存、成员配置与配置检查点、全部原已提交描述符及事务历史保持。`foreground-refresh-r159` 实际 PostgreSQL 并发测试通过：持有正常 SQL 行锁的后台重放占住复制认领位；尽力刷新返回 false，前台必需刷新能取消（57014）且原连接仍可用；前台时间戳请求确实等待锁释放，随后返回原 3100003，重复调用同样返回原值。非 leader 返回 55000，改变参与集被拒绝；前后任期、配置及日志边界不变。新的双分片业务事务测试继续中，之后才接纳 node47 和运行迁移/故障验收。


### r159–r161：准备阶段期限与合并复制路径

`business-vacu-r159` 的真实新事务 106498 在 COMMIT 约 45.27 秒返回 08006，原因是参与者准备失败或超时；没有进入 node47 接纳，也没有重复 INSERT。原历史在两份协调副本一致：102012/PLSN 740 PREPARE、742 ABORT 决议、744 分支 ABORT、746 FORGET；canonical ABORT/0，prepared、pending 和协调登记自动收尾。102013 的原 PREPARE/ABORT 记录也保留。日志存在重复复制和锁等待，不能仅凭这些日志断言某个单一耗时根因。

r160 使用三个低频只读采样连接观察 pg_stat_activity、阻塞者、分支票与 native prepared。第一次夹具误把 GUC 展示值 `30s` 当作 `30000`，在任何事务开始前失败；r2 改读 pg_settings 的规范数值，没有改动超时或事务协议。实际只读事务 106499、实际写事务 106500 的 COMMIT 分别约 44.53/64.74 秒成功返回；写事务的两个准备票接近原 30 秒期限。原新行 1600001/1600003 校验通过，失败的 1590001/1590003 不存在，两副本保留相同原决议与 CTS，后续观察事务的登记也正常清空。这是诊断负载下的两笔成功，不覆盖完整扩缩容验收，也不能证明正常流程已稳定。

r161 源码已接入 `PartDistDtxPrePrepare`：仅对已登记的 VACU 分支，在本地 DATA 完成 PG WAL/独立入口/ParWAL 原有持久化后追加 DTX_PREPARE 和事务状态标记，再通过原 `PartWALFlush` 一次确认完整前缀。减少中间单独复制 DATA 的往返，不放松最终 quorum；native EndPrepare、正票和自治登记的相对安全顺序保持。旧模式、无登记或非 VACU 分支保持原路径。新增局部 DATA drain 没有跨调用的“跳过复制”标志，其异常清理恢复后续 flush 行为；失败不得到达正票。组件测试验证生产 wrapper/flush 的错误清理，但存储、RPC 和 EndPrepare 使用边界替身，真实持久化与故障验收另行执行。当前正在隔离编译/重启及新业务验收，尚不能声明此优化已通过或已可部署。


r161 的组件测试和两个扩展编译通过，七个原数据目录的正常重启恢复验收通过。首次 `business-vacu-r161` 在业务写入前调用物理副本核验时超过 300 秒语句期限，未执行 BEGIN/INSERT，保留为失败；不能写成 PREPARE 优化失败或新的未知事务。只读诊断观察到主机 CPU、内存及 I/O 压力，尚不足以把全部延迟归因于资源。保持原参数重试后第一个核验约 27 秒通过，继续路由与另一组核验后已开始新的真实业务事务。未扩大协议或语句超时。33 份构建、重启、首次失败及只读观察记录导出至 `validation/evidence_r161_recovery`，共 2,216,618 字节，SHA256 全部核验；后续业务结果仍待定。

r162 工作区另补充 CTRL 的物理修改分类：经过结构检查的 ABORT_METADATA 与 PRIMARY_HANDOVER 保持为元数据修改，避免复制失败误覆盖原分叉告警；同一分片的实际 DATA 写入仍覆盖此分类并要求物理分叉检查。该改动不跳过复制、日志持久化或共识策略。此改动尚未编译安装，不计入当前 r161 集群结果。


`business-vacu-r161-r2` 的事务 110593 已在约 36.95 秒成功返回 COMMIT，随后立即读取因决议问询无答复返回 40001，整项仍记为失败，不能改写成 COMMIT 失败。独立观察在 node3/node51 都确认原 COMMIT/3300002，PREPARE、kind 6、带时间戳决议、分支结束及 FORGET 的原记录仍在；prepared、pending 和协调登记正常清空。`business-vacu-r161-resume` 仅重读原行、核对长度/MD5，并对两行执行真正 UPDATE/ROLLBACK，回滚后数据保持原值且收尾为零。未重复 INSERT、未人工结束 prepared 或编辑元数据；此续做通过不抹去首次立即读取失败。

正在以真实 CLI 将原准备节点 47（显示名 edge47）加入控制组，后续接纳/迁移继续复用原节点身份。新增终局读取优化以 SQL 行为定位线索，重新读取指定位置的已提交 RDL 描述符和完全匹配的 ParWAL 决议后才返回原 CTS；已有终局不再为重放游标抢行锁，缺失终局仍走完整重放，不推定 ABORT。该 SQL 修改尚未安装/验收。计划在迁移准备前顺序验证旧路径真实锁超时、新路径同锁下读取、缺失终局不推定以及事务内错误 SQL 缓存被真实日志拒绝。


### r162–r163：原节点接纳追平与准确阶段诊断

node47 的 `add-node --check` 通过；首次真实 `add-node --node-name edge47` 在身份 activate 阶段返回未知/待完成。来源日志保留具体原因：目标尚未确认当前任期的固定控制前缀。独立只读观察为来源 commit/applied 774，目标 journal commit 359、applied 358、配置仍为早期 index153，voters仍是[1,2,3]且local_voter=false。目标RNI已经STAGING，但控制配置历史仍在后台逐条传输和应用，未获得投票权。相同端点重试使用原activate UUID 6d9f3900-71c5-453d-96e2-643a5efdef73，没有重新初始化或换请求。

实际源码补齐：扩容在尝试激活前同时等待目标控制配置、commit和applied，不再仅检查RNI state；等待超时输出原operation key、身份状态、目标/要求的提交及配置位置，保留原请求。C层身份切换失败主消息也携带具体未满足条件，避免经Citus管理RPC只保留主消息后丢失DETAIL。最终C层激活证明仍完整执行，不将SQL观察当作授票依据。这些接纳诊断源码暂未安装，正在运行的原请求重试仍使用r161安装版。

r161原提交、立即读取失败及续做的12份证据导出至 `validation/evidence_r161_business`，1,355,909字节，SHA256核验通过。仍未满足部署条件；新目标的真实数据组接纳、迁移、清理、缩容及故障验收继续推进。


r164 接续核实：r162 原请求第六次重试停在多数派健康预检，首次与后续失败仍保留。新的只读观察确认现有四个控制投票成员均 commit/applied 774，node47 已前进到 756、配置检查点688，仍为非投票身份，未因超时或预检失败擅自切换成员。

`outcome-read-lock-r162` 已在真实节点3和51通过：旧函数受正常 replay 行锁阻塞并返回55P03；新函数在同锁下核验 RDL+ParWAL 后返回原 COMMIT/3300002 和 ABORT/0。不存在的事务仍走重放并受锁阻塞，释放后返回无结果；事务内将 SQL 缓存时间戳加1，被真实日志核验拒绝XX001，ROLLBACK后原行和原CTS保持。新函数已逐节点安装，VACU保持开启。该结果不意味着所有问询延迟问题解决，部分查询耗时仍超过两秒。`upgrade-admission-r164` 仅安装原请求被动追平等待及阶段诊断定义，未修改身份、配置、进度或操作记录；随后用原activate UUID继续CLI接纳。失败/观察/问询测试及SQL安装共37份证据导出至 `validation/evidence_r162_r164_inquiry`，2,737,160字节，SHA256全部核验；后续真实成员加入结果单独记录。


r164 第二次续做完成真实控制组 JOINT777/FINAL778，稳定投票集为[1,2,3,47,51]，node47和leader均commit/applied779、配置检查点778。Citus协调登记、节点登记、同步及元数据核验均成功，原scale_operation为complete。CLI随后设置edge47显示名时答复未知，整次CLI仍失败；测试只允许此前阶段的可重试错误，因未预期命名未知而停止，保留原失败。没有换身份或新建请求；命名原日志779待独立核验和同参数重试。

r165 对实际后台负载补充调度修复：apply worker每轮前后原来各发一次完整membership_status，引发重复控制日志恢复及独占日志锁竞争。现仅以控制组共享游标决定是否继续下一轮，首次真实SQL应用始终执行，恢复缺失或过时的调度提示不会跳过该次应用；真实SQL路径的身份、日志、持久化和事务提交检查保留。32次批次上限和无进度让出保留。组件测试覆盖提示缺失/过时、SQL失败、连接重建、无进度以及批次上限，已通过；这不是实际恢复证明。CTRL元数据分类组件也通过，两个扩展正在七个专用实例正常停止后编译。learner晋升错误主消息追加具体前置条件，避免管理RPC丢失DETAIL。未修改其他实例或放松多数派条件。


r165 两扩展构建及七节点原目录恢复验收均已通过：原五成员控制配置/检查点778、全部原已提交描述符、节点/组身份、49/57退休封存及已知终局均保持。新任期369的控制日志已追平，业务组102012/102013原配置分别恢复且原CTS不变。恢复过程中有实际55P03锁等待，按原恢复检查重试后收敛，没有修改超时或补元数据。23份停库、构建、启动及恢复记录导出 `validation/evidence_r165_recovery`，1,581,909字节，SHA256全部核验。r164成员切换及命名未知的15份独立证据导出 `validation/evidence_r164_admission`，1,192,075字节，同样核验通过。当前继续原CLI命名/幂等检查及数据组接纳，未计作迁移闭环通过。

### r166–r167：名称未知结果与终局问询继续修复（验收未完成）

r165 实际 2 秒 SQL 期限问询仍有一轮节点3、51同时57014；其他两轮只有51返回原COMMIT/3300002。原 `inquiry-latency-r165` 失败保留，不以扩大期限代替修复。r166源码去掉已知终局正向路径重复的 `committed_plsn` 恢复读取，改用 `committed_data` 自身固定组生命周期、校验完整已提交前缀及请求上界，再逐项匹配实际ParWAL；不存在的终局仍要求完整重放。该改动的真实锁竞争、错误CTS及超出提交历史的缓存PLSN拒绝、原期限问询待安装验收。

只读证据确认节点47名称已经应用，而原 `node-name:47:edge47` 意图的 `journal_index` 仍NULL、applied=false。源码旧实现只在fresh=true时发送提案，重试永远只读NULL；这是确定的产品重试缺陷，不能靠继续重试或手工补索引解决。r167接入独立RDL的精确命令查找，包含已提交和未提交尾部，在原追加过渡锁内去重。仅带display_name的名称命令进入该路径，普通存活状态变化仍保持原追加语义。所有新名称变化持久保存独立UUID及集群/节点incarnation，同一请求继续使用原意图；A→B→A创建三个不同命令。旧丢答复意图保留原字节用于核验。按待完成意图/提交索引选择最近请求，不依赖机器时钟排序；命名与加入/移除串行。源码已修改，实际编译、原目录恢复、原CLI续做和真实取消/重复改名验证仍在继续，未计通过。

r165未知名称的七次原参数CLI重试及实际2秒问询失败，20份结果/日志导出至 `validation/evidence_r165_pending`，834,969字节，SHA256逐项核验。r167首轮组件编译失败为测试夹具缺少ctype.h，并非产品源码编译错误；原失败保留。修正夹具后，生产精确查找函数在真实重开RDL上的已提交/待提交、名称版本及合法尾部替换用例通过，两扩展构建通过。七个专用实例正在原目录上恢复验证，没有重做初始化或编辑请求意图。

r167 原七目录恢复已完整通过：控制稳定五成员及配置检查点778保持，两个业务组原配置、所有原已提交描述符、身份和退休封存均保持；原COMMIT/ABORT与CTS全部核对，prepared/pending/协调登记为零。27份停库、构建（含首次夹具失败）与恢复记录导出 `validation/evidence_r167_recovery`，1,592,067字节，SHA256逐项验证。匹配的新名称管理函数已逐节点安装通过，正在同一原CLI请求上继续核验命名和完成态。尚未发生本轮源清理或缩容，不将恢复通过记为闭环通过。

r167 原CLI首次恢复返回0（约190.45秒），完成态重复调用停在当前多数派健康预检（约93.71秒），没有进入新成员变更，保留为未通过。14份名称SQL安装、原CLI完成及重复预检失败导出 `validation/evidence_r167_admission`，811,729字节，SHA256核验。随后仅正常停止本测试中已退休、排空并完成原目录重启核验的49/57；当前五个成员继续运行，未修改其他实例或配置。

r166五个当前成员的正向终局查询函数已安装。节点3、51的真实replay行锁、缺失终局仍等待、错误CTS拒绝、越过已提交前缀PLSN拒绝及回滚恢复全部通过。保持2秒SQL期限的三轮问询均至少有一份副本返回原COMMIT/3300002；六次中仍有一次51超时（57014），不声明所有单副本延迟解决。现继续原完成态CLI请求，业务迁移/清理尚未进入。

r168额外补齐待完成名称的排他检查与移除前检查，防止调用者取消后释放会话锁、另一节点抢用已持久预约的名称，或者缩容遗留未确认名称命令。源码已写入独立模块与完整安装SQL，等待真实取消/冲突/续做验收。CLI多数派失败现在给出control_quorum阶段、具体leader端点、两个观测布尔值及配置/投票集，明确不把缺乏近期持久应答直接断言为某节点离线；畸形多数派回复亦显式拒绝。75项CLI单元测试通过，`validation/r168_cli_tests.json`记录命令、产物哈希及原工具输出位置；这些mock测试不作真实集群安全证明。

r168原完成态CLI续做已通过，所有五节点原身份、控制配置、名称和无未决状态核对完成。停退役节点、正向问询真实测试及完成态原请求共14份证据导出 `validation/evidence_r166_r168_inquiry`，1,200,575字节，SHA256核验。

`node-name-retry-r167` 在实际五成员集群通过：原索引779得到独立RDL确认；同参数重复无新增名称命令；A→B→A用不同UUID/索引。真实请求在自主名称预约已提交后被取消（57014），原意图applied=false/index=NULL保留；节点51抢用该名称返回55000，节点47移除明确停在preflight，随后原名称请求正常完成。另一请求在独立RDL已观察到提交后取消，重试返回同一原索引且只保留一条命令。全程未手工写入/删除意图、配置或路由，VACU保持on。名称SQL安装及上述真实测试2份详细JSON导出 `validation/evidence_r167_r168_names`，23,904字节，SHA256核验。已开始原51→47的102012/102013非空分片迁移接纳，尚未记完成。

### r169：实际数据组接纳与迁移期间 leader 更换（进行中）

组102012的原请求 `move:4:-2147483648:51:47` 和邀请 `d456a562-752b-40fb-8ca5-13fdac3fee1d` 保持不变。第一次CLI返回baseline_pending；第二、三次分别因目标已收到commit1183但applied仅128/672而拒绝确认。后台随后正常追到1183，第四次原参数CLI返回await_target_restart，目标仍为learner，投票集仍[3,51]，不允许清理源。这是持续应用的滞后，并未证实永久卡在环容量128；未人工推进游标。

现有投票副本51的物理核验先出现55P03和一次replay_catchup超时（applied770、要求1052）。只读观察随后确认其物理回放已经追到1052。真实锁采样看到普通心跳持有组过渡锁，管理barrier在该锁上超时；没有修改锁超时、关闭检查或取消心跳。原核验后来通过，Raft提交/应用1183、物理PLSN1052一致；正常transfer_leader将组从节点3交给51，任期112→113。随后继续原迁移请求，验证基线来源不因leader更换而改变，目标正常重启和成员晋升尚待后续验收。

进行中快照与只读观察共14份、72,346字节已导出 `validation/evidence_r169_migration_progress`，SHA256逐项验证；包含首次失败，不是整项通过结果。本轮仍未完成两分片迁移、源清理和节点51缩容，部署结论仍为不满足。

随后新leader下的原CLI仍返回await_target_restart；目标47正常停止、启动后，原CLI返回learner_ready，原基线回执SHA256与迁移意图完全保持。晋升首次答复返回0，独立日志观察为JOINT1186已持久但commit1185，按原UUID `3a9dbc64-fee0-401a-92f5-58d3da9e3e35` 重试后JOINT1186和FINAL1187均已提交。第三副本的全量物理核验与后续第二分片尚在进行。

r169实际SQL修改仅补齐成员请求诊断：无异常但返回0时，明确区分原配置持久未提交、FINAL持久未提交、JOINT已提交待FINAL、未在本地观察到请求及无法读取状态。请求提交错误和后续状态读取错误分别保留，避免后一个错误被吞掉后仅看到null。已在五个当前节点安装并逐一比较原/新成员接受谓词完全一致，VACU保持on；无元数据行修改、无成员条件放松。该安装记录位于容器 `evidence/upgrade-membership-diagnostics-r169`，新增错误分支的真实触发结果另行记录，不以安装成功代替故障验证。

r170进度：102012的三投票副本物理核验及原业务行长度/MD5核对已通过。第二个真实分片102013正在迁入同一节点47：目标新增本地OID27054，原102012/OID27042及登记时间保持；原操作键 `move:4:0:51:47`、邀请 `8a3a0c46-9f38-422c-9975-f39f93fd18c5`。首次CLI约457.29秒返回baseline_pending，已发出base_plsn838，目标恢复尚未确认；正使用原参数续做。阶段快照、首次失败和SQL诊断安装共12份、46,993字节导出 `validation/evidence_r170_first_group`，SHA256核验通过。本轮两个分片的整体接纳、两组重启恢复、源清理、缩容及后续故障验收仍须继续。


### r171：管理阶段只读查询与第二分片换主续做

第二分片102013的第二、三次原CLI因applied96/640落后于commit1363返回未就绪，后台追平后第四次约140.82秒返回await_target_restart。原投票副本3首次物理核验超时（applied822、要求1102），原参数重试后通过；正常transfer_leader由51交给3，任期114→115。新leader上的原准备请求约135.23秒仍返回await_target_restart，正继续目标正常重启；未更换邀请、来源基线或操作键，源副本保留。

新增实际产品命令 `shardpgctl operation-status --operation-key <原键>`，只读展示协调者原阶段、最近尝试、结果、成员请求UUID、最近20条事件及重启观察。函数为STABLE，只读管理表，明确返回current_consensus_checked=false/source_cleanup_authorized=false；不调用其他节点或推进Raft恢复。查询不依赖写入预检，因此不会仅因成员离线或未决事务而无法查看历史；但仍由服务端核对协调者角色和超级用户权限。recorded/退出码0仅表示观察成功，不把unknown或失败变成完成；not_observed/退出码2不证明远程请求从未执行。

实际安装至五个活跃临时节点通过。真实只读事务内核对原迁移记录与UUID，缺失键查询不创建记录，非超级用户及worker入口均以42501拒绝；三次真实CLI在default_transaction_read_only=on下验证原迁移、缺失键、错误入口，全部符合预期。证据 `evidence/operation-status-r171/result.json`；80项CLI测试通过，仓库 `validation/shardpgctl_status_r171_tests.log`。未改业务协议、成员接受条件或阶段记录。此项不是迁移及故障闭环验收，部署条件仍不满足。

r171的4份完整状态查询结果和CLI日志（34,644字节）已导出 `validation/evidence_r171_status` 并逐项核验SHA256。第二分片目标正常停启成功，原CLI于约255.56秒返回learner_ready；原迁移意图、基线回执及目标已有分片身份仍完全一致。

102013使用原晋升UUID `ee5544dd-ee6c-48c5-954e-b53d3fffe137` 完成JOINT1366及FINAL1367，原基线回执SHA256为 `0ecc8cd33e241cefb5c209652d296e4616714b3ca3787f2ae42079988f0beced`。r169新增的成员错误诊断在这次晋升中没有触发，不能将正向成功计为那些错误分支已经验收。两个业务组的目标47均已晋升；第二组的三副本物理核验和最终两组重启核验仍在执行。

闭环验收脚本追加了缩容后的真实跨节点业务提交、UPDATE/ROLLBACK、旧行全集核对、未决事务归零及退役源日志不变检查；仅通过正常leader转交调整参与者，不能手工编辑路由。脚本已语法检查，新增收尾业务部分尚未执行，不计通过。


r172继续核验：第二分片的三副本验证先因原主51物理回放780/1103落后返回55000；随后一次对47的barrier返回“could not authenticate the current peer identity”。两次失败均保留在原r149结果，按同一请求续做，尚不把这些错误归因为确定的身份损坏或认证配置错误。

针对后一条丢失原因的产品诊断，C源码补齐peer连接失败的阶段：address_lookup、local_identity、database_connect、peer_hello、control_prefix_source/handshake、identity_recheck，并在释放libpq结果/连接前保留SQLSTATE、主消息及DETAIL；原hello失败与前缀补齐失败分别保留。管理barrier及后续复核把此原因带回。身份匹配、前缀校验、投票条件、连接/RPC期限全部保持。实际函数组件测试覆盖连接拒绝、SQL持久化错误与无完整答复，原barrier响应/降主/连接释放测试也通过；日志 `validation/peer_failure_diagnostics_r172_test.log`。仅组件测试，尚未完整编译、安装或进行真实错误注入；当前多节点仍为r167二进制，不能将新诊断计入当前运行结果。


### r173：两个业务组接纳及配置重启恢复通过

原 `prepare-fault-replicas-r149` 整项通过。组102012和102013均使用原51→47操作、邀请和基线回执，经历源leader转交、目标正常停启和原请求续做，分别提交JOINT1186/FINAL1187、JOINT1366/FINAL1367。第二组复制到已承载第一组的同一目标，第一组的OID/文件号/登记时间和业务数据保持。两组均通过[3,47,51]三投票副本的实际物理核验及原业务行长度/MD5校验。

随后目标47再次正常停启，控制组恢复配置及检查点778、数据组分别恢复1187/1367，generation、phase、voters、learners及配置term均与停机前一致，任期不倒退；最终两组三副本物理复核和原行读取通过。最后复核曾有55P03及身份握手未知错误，原失败保留，普通追平/重试后通过，未放宽条件。这里的配置快照仍是retained_prefix_checkpoint，不是压缩后全状态InstallSnapshot。

26份真实命令、阶段返回、状态及服务日志导出 `validation/evidence_r173_preparation`，905,165字节，SHA256逐项核验。当前进入 `native-delivery-fault-r143`；源副本及原成员仍保留，尚未完成本轮源清理、节点51缩容、缩容后新业务及整套故障验收。

r172诊断源码使用独立、每次peer连接检查都会重置的内存上下文保存错误文本，避免长期后台进程反复连接失败时累积诊断分配。更新后的组件测试再次通过（`validation/peer_failure_diagnostics_r172_memory_test.log`）；完整构建与真实注入仍未运行。

### r174–r177：真实 native PREPARE 故障失败与修复（未验收完成）

r143 在三投票成员中正常停47，两个真实业务参与者3/51使用VACU提交事务114689，客户端COMMIT已成功，协调组102012的原决议为COMMIT/CTS3400009。判决发送返回false及模拟ENOSPC均保留了native PREPARE；随后3执行immediate进程退出、原目录重启，原prepared、pending和已提交RDL前缀均保留。但恢复发送后，51完成、3的native/pending/协调登记持续为(1,1,1)，900秒后验收失败。原始失败和finally恢复47/清除故障均保留。没有重发原业务INSERT。

r174确认路由后来正常收敛；r175/r176只读逐条诊断发现：新主51在组102012追加过COMMIT MARKER（PLSN1061）和DTX_COMMIT（1062），CTS却为0；原权威DECISION（1060）明确为3400009。错误恢复还把原物理写入身份562949953550440重新标成新主身份1407374883682408。VACU逻辑事务号114689与ParWAL物理header gxid不能混用。旧主3降为follower后，本地追加被capture任期栅栏正确拒绝；不能放开follower写入来处理这个缺陷。

27份首次失败及观察证据已导出 `validation/evidence_r176_native_failure`，2,599,280字节，SHA256逐项校验。初次观察脚本误用不存在的dtx_pending_list、误匹配PARWAL而非OP_PARWAL均作为夹具错误保留；修正版r176-r2给出字节诊断。这些脚本的原始RDL解码只用于诊断，不冒充生产CRC核验。r177五个专用当前成员正常停止，保留原prepared114689和全部数据，49/57维持退休停止；没有操作其他实例。

r177源码修复包括：

- 独立RDL的已提交记录接口返回原描述符，完整校验身份、历史CRC和连续提交前缀。恢复函数将PREPARE载荷、原物理header、分片sxid/STS、ParWAL字节和原协调决议绑定；并发物理写入按各自header身份匹配，不靠最近一条PREPARE猜测。
- 新主仅在拿到原决议及正数COMMIT CTS后，用原物理身份追加终局MARKER，实际多数派确认之后发布本地终局。旧CTS=0记录保持原样，仅允许经核验后的正确终局追加；闭合函数必须检查返回值，不能未确认就宣称收尾。
- 旧主已失去写权限时，只能采纳本地已验证、已提交、已持久回放且与原pending分支完全对应的终局。路由改变本身不能清除登记，native prepared必须等对应分支全部完成后才关闭。
- pending日志用独立LWLock串行化文件追加及共享状态发布；新CLOSE_PAIRS只关闭本次完成的精确分支，保留并发新增分支；身份和容量错误拒绝整个登记。追加及目录同步失败保留未知状态，下一次从完整日志重新校验并同步。损坏/短尾拒绝部分恢复和压缩。写入kind=3后不可直接降级到旧二进制。现有原始格式仍缺CRC、独立历史见证以及短尾受控修复，不能称为完整pending持久化修复。

r177两个扩展的私有构建通过；生产标记匹配/持久回放采纳谓词、pending日志实际临时文件重开/同步失败续做和peer诊断组件测试通过。组件锁/PG错误环境有替身，不替代真实数据库故障验收。正在原五目录安装和恢复原事务；尚未记实际恢复、迁移源清理、本轮缩容或部署通过。配置快照仍只有保留完整前缀的检查点，不支持已压缩日志的完整InstallSnapshot。

r177实际运行后继续发现两处衔接问题，未记整个恢复验收通过：原分支查询经2秒self-RPC经常无答复，而同节点的完整RDL/ParWAL核验能返回原CTS。r178仅更新SQL，先读取本地可验证的正向终局，缺失再走原身份绑定RPC，未放宽超时或承认SQL投影为权威。随后新主51正常dtx_close_indoubt成功，追加正确COMMIT/3400009，旧CTS0日志保留。

r178-r2实际观察确认旧主3的副本armed但惰性回放idle、durable=1053，没有客户端读触发其回放。r179接通pending恢复中的普通replay_catchup，目标严格来自CRC/身份已核验的已提交终局位置；不启用未配置副本、不修改mapping或手工进度。r180证据确认旧主已实际持久回放至1065，原sxid65536的STS3400008、CTS3400009正确，但clog现在使用从PREPARE物理日志恢复的562949953550440，原native/pending仍使用逻辑114689。r177把这两种已证明属于同一分支的身份当作不同事务，仍不能结束native PREPARE。这是新的产品衔接缺陷，不是测试通过。仅取消本次自有r177验收查询，保留全部原事务及日志，准备安装后续修复。

后续源码（尚未构建/安装）补齐原逻辑分支与物理恢复表示的严格关联：已回放follower分支凭完整原PREPARE/决议/终局/检查点证明关闭，不再用逻辑gxid重写已正确回放的物理clog；本地leader发标记先从已提交PREPARE取得原物理身份，拒绝把VACU逻辑号低位当作原生xid。原生2PC重启按自身WAL载荷、原native xid、sxid与STS恢复回收保护。普通发送路径使用真实内部子事务清理失败后的SPI/资源状态。r177二进制加r178/r179 SQL的运行结果不能算作这些新C源码的验证。


### r180–r186：原事务恢复已通过，真实读取验收暴露超时，继续修复

r180两个扩展完整构建通过，新增原生2PC身份恢复、pending判决派发组件及原有标记/日志/副本barrier组件通过。原五数据目录正常启动后，原事务114689的native PREPARE和pending均归零；旧协调者3仍有登记。r182补齐旧协调者持有原登记时的幂等派发：重新核验已提交原决议，确认各节点收尾成功后，按原gxid/coord删除路由及本地登记，不发起新的数据组提案。实际 `upgrade-recovery-r180` 最终通过：五节点native/pending/协调登记全部(0,0,0)，原节点/分片身份、成员配置及检查点恢复，原已提交日志前缀逐项不变。此结果运行于r180 C加r182 SQL，不能归为纯r180二进制。

随后 `native-r143-resume-r181` 的原业务行读取连续出现08006，VACU只读事务118785起依次发生PREPARE超时及时间戳决议调用超时。没有重复原业务INSERT，未手工收尾prepared；原数据读取、三副本物理验证及后续清理/缩容尚未通过。本轮采用精确进程名暂停自有读取验收，`continue-r181` 因子脚本SIGTERM退出，不是一次正常验收通过。原事务恢复通过不代表业务流程验收通过。

实际锁采样 `lock-readiness-r183`、`read-lock-samples-r184` 主要观察到Raft持久日志LWLock等待与较长处理时间，未观察到长期SQL行锁阻塞；不能据此排除所有并发时序问题。`profile-runtime-r185` 三次实际身份查询耗时约0.414/2.004/0.537秒；gdb attach被容器限制拒绝，未取得调用栈，也未更改ptrace或宿主设置。源码核实ParWAL验证每个历史记录头各发一次pread，增加了持锁时间。

r186源码增加单次、单段、64KiB有界读取窗口，保留每条header/body验证、短读检查、原文件/目录同步及检查点顺序。组件用真实文件验证3693次小读取合并成5次pread，跨窗口、回退读取、EINTR/短读/EIO/EOF/越界均覆盖；PG错误处理为替身，不算实际数据库持久化或断电验收。初次生成测试C缺换行导致编译失败属于夹具错误，修复后组件通过。完整构建及实际性能/恢复效果仍待验证。

r186另移除native prepared闭合后在本地重复追加无CTS的DTX_COMMIT/ABORT：原分支的可验证多数派终局或回放确认仍严格在native闭合前完成，旧follower不能在闭合后向本地流追加新的伪原始记录。同步first_shard_coordinator.sql中的dtx_peek定义，防止单独安装该模块覆盖已验证的正向决议读取路径。源码未构建时不计运行验证。

### r186–r195：恢复通过与读取失败分开记录，继续修复原生收尾和决议重试

`build-r186` 两扩展完整构建及八项相关组件通过。`upgrade-recovery-r186` 在保留原五目录的情况下通过：原事务114689及此前只读事务的native prepared/pending/协调登记全部归零，节点/分片身份、成员配置、配置检查点和原已提交RDL前缀保持。随后 `native-r143-resume-r187` 读取原业务行仍返回08006；只读事务122881/122882留下原生PREPARE和恢复记录。未重复原INSERT，未人工COMMIT/ROLLBACK PREPARED。暂停自有读取脚本后，五节点正常停止。此处只记恢复通过，不记业务读取、三副本核验或迁移清理闭环通过。

r189修复native收尾钩子仍按路由表要求旧leader追加记录的问题。改为核验原native GID、物理writer、原DTX_PREPARE、分片PREPARE及终局、canonical CTS，确认RDL/ParWAL和原clog一致后才释放PG原生事务；clog再次精确读取并同步文件/分片目录/根目录，不能把一次失败fsync后仍可读到的页缓存当作持久成功。pending派发按实际Raft角色分派，路由表不提供写权限。新增生产槽校验组件在真实临时文件上覆盖原逻辑/物理身份、状态/时间戳、短读、EINTR/EIO、文件同步、两级目录同步和关闭失败；PG错误与目录钩子有替身，不是集群故障或断电测试。

`build-r189` 完整构建和相关组件通过。首次 `upgrade-recovery-r189` 在node1安装SQL时遇到PL/pgSQL CASE表达式语法错误，尚未启动其他四节点；失败日志保留。源码修正括号后，`upgrade-recovery-r191` 只续做SQL安装和其余节点正常启动，未再次安装运行中的库。五节点已安装r189 C及修正SQL，但完整恢复等待未通过。

只读诊断 `read-failure-r189`、`outcome-conflict-r192` 和锁保护的原文件解码 `outcome-journal-r193-r2` 定位g102013的阻塞：DTX122881在PLSN1139/index1407有ABORT/CTS0/参与集[102012,102013]，随后PLSN1140/index1408又有同事务ABORT/CTS0/空参与集。3和47确认至index1410，51观测时只确认至1407，后缀仍在。两条均为ABORT；未发现此例存在相反COMMIT。重复记录使SQL投影校验和outcome回放失败，整组应用停滞。r192查询因锁/超时/本地尚未提交1140未取得完整结果；r193初次解码误用操作名PARWAL导致空记录，是夹具错误；修正为实际OP_PARWAL后取得原字节及SQL行。文件解码仅是诊断，不取代生产CRC/身份校验，不改任何日志或元数据。

r195源码进一步修复两个根因及一个只读分支衔接：

- 决议仲裁不能仅依赖任期内曾提交过一个NOOP。前一次失去回复的请求可能在该NOOP之后留下未提交DECISION/COMMIT choice；新的仲裁在解释“没有决议”之前，必须通过原始完整字节和普通多数派复制确认已捕获物理前缀，然后重建终局索引。失败保持未知，不能在旧尾部后追加另一个结论。重建后推进PG命令可见性，防止同一C命令把刚重建的记录看成不存在。
- 历史重复终局必须从当前和原始两个已提交RDL条目、完整ParWAL和原投影字段重新验证。仅接受相同终局/时间戳/参与集，或已有完整ABORT之后的空集ABORT；保留首次完整参与集与原位置，不删旧记录、不接受相反决议或不同非空参与集。
- 原流程要求只读分支也形成多数派PREPARE，但它没有分片xid/clog槽。不能把“无clog槽”当作普通写分支，也不能直接取消其收尾。新增当前leader上的固定收尾路径：绑定已登记节点incarnation、原物理PREPARE和canonical决议，先确认此前未知尾部，再写同一物理父事务的终局并取得多数派；旧leader经身份绑定RPC请求现任leader，最后从自己的已提交日志和ParWAL确认。不给只读分支伪造clog，也不允许旧leader写入。

r195读取/只读marker匹配组件及决议barrier调度组件已通过，后者含网络/PG替身，不能代替实际未知回复重试测试。正在正常停库、完整构建和原目录恢复；上述新路径尚未记集群验收通过。本轮源清理和缩容仍未执行，不满足部署条件。

已归档至宿主的 `validation/evidence_r180_r186_recovery` 共49份文件、2,517,560字节，逐份SHA256校验通过。r186之后当前证据仍保存在专用容器 `/work/scale-e2e-v8/evidence/`；后续归档单独记录。原用户文档未改动。

### r195 运行失败与 r200 恢复读路径修复（2026-11-04，继续）

- `upgrade-recovery-r195` 完成五节点二进制和 SQL 安装，但最终以 `original memberships not recovered` 失败；`continue-r196-r2` 随即停止。`resume_native_r196`、`business_quorum_r153` 和 `finish_migrations_r154` 未执行，不能据此宣称业务迁移、源清理或缩容验收通过。
- 原只读事务 122881、122882 的 PREPARE 与 ABORT 决议均保留。`readonly-journal-r198` 的锁内字节快照显示，组 102013 的 1146 是原物理写入者 1970324837102873 的 ABORT 标记；该次观察时节点 3、47 均尚未提交此条。后来 r195 的结束状态已提交到索引 1418，但组仍发生任期变化，尚未达到完整恢复要求。这些分时观察不是同任期双 leader 的证据。
- `diagnose-runtime-r197` 和 `waits-r199` 保留原生 PREPARE、canonical outcome、后台查询及锁等待。12 次采样观察到 durable-log LWLock 竞争，另有一次 AppendEntries 等待组 advisory lock；未观察到持续 SQL 行锁阻塞。日志中仍有恢复 RPC 超时和未达多数派。尚不能将超时全部归因为单一因素。
- 新增生产函数 `pg_raft_group_committed_writer_records(group,from,upto,physical_writer)`，并接入原生 PREPARE 校验和只读分支恢复。它仍从独立日志恢复并校验整个已提交前缀、连续物理位置及完整 payload；仅在 SQL 元组物化前过滤无关写入者，避免把其他事务的大块数据写入恢复查询的 tuplestore。它不授予投票权，不更改日志内容或任何确认/刷盘条件。
- 新组件测试 `test_committed_writer_filter.py` 检查精确写入者选择及未选中条目的损坏、位置空洞仍必须报错。首次测试的函数提取正则误抓 C 声明，导致编译失败（夹具错误）；修正提取规则后通过。该测试使用 PG/文件边界替身，不是集群持久化验收。
- `quiesce-r200 → build-r200 → upgrade-recovery-r200` 将保留原目录和事务重试；本条写入时仍在执行。成功后才继续原业务行、三个实际物理副本和原扩缩容请求的验收。
- 失败证据：隔离容器 `/work/scale-e2e-v8/evidence/{upgrade-recovery-r195,continue-r196-r2,diagnose-runtime-r197,readonly-journal-r198,waits-r199}`。此前 81 个文件的 `validation/evidence_r186_r195_recovery` 已在宿主逐一验证 SHA-256。所有场景仍非真实断电测试，部署条件未满足。

### r200–r205：只读分支终结与误分叉标记

r200 完整构建和五节点安装通过；`readonly-verifier-r204` 已直接调用生产提交日志读接口和原生分支校验函数。观察到节点 47 的两条原生 PREPARE 已结束，组 102013 的两个原始物理分支终结标记验证为 true；节点 51 的 122882 分支验证为 true，122881 在该次观察仍为 false。它们是不同时间的局部状态，不能合并写成整个恢复通过。

新增缺陷定位：`confirm_existing_parwal` 与 `append_readonly_terminal` 使用了默认的 `PartWALNoteTouchedPartition`，将纯标记恢复登记成可能修改 heap/index 页。多数派确认超时后因此写入了“物理截断可能分叉”的保守警告。原文件证据显示 node51/shard18689 的警告时间为 21:29:28、node3/shard26233 为 21:31:41、node47/shard27054 为 21:34:39（UTC）。这些文件没有删除或改写为无警告。

r205 的实际修改：增加 `PartWALNoteMetadataPartition`，仅供上述两条固定恢复路径登记 touched；仍执行同一 `PartWALFlush` 与共识确认。分类沿用 touched 集合的 OR 语义，既有或随后发生的真实 DATA 触达仍将 `may_modify` 置为 true，不会被元数据恢复覆盖。已有警告照常保留，后续仍须完整物理核验和正式恢复。相应生产 touched 状态组件测试通过（PG 边界替身，不是磁盘故障验证）。同时修正原生分支校验中第二个只读 PREPARE 覆盖旧 STS 后再比较的问题，改用独立候选 STS；冲突历史应拒绝。

`clog-identity-r202` 对事务 114689 的两个分片、三个副本做了锁内日志快照及 CLOG 槽诊断。六处原始 PREPARE 的 STS、最终 CTS/status/global_xid 相应一致（CTS=3400009）。该次未发现此前推测的原生源/回放副本 CLOG 身份差异；没有为此修改槽字节或放宽完整指纹校验。

为安装明确定位的误告警修复，`pause-upgrade-r205` 只停止本任务的 `continue_r201.py`、`upgrade_recovery_r200.py` 两个 Python 验证进程；数据库未被崩溃注入，所有原目录、事务和警告保留。r200 是受控暂停，不能记作恢复 PASS，也不应误记为其 900 秒验收自然失败。随后执行五节点正常停机、r205 构建安装和原请求恢复。`business-quorum-r153` 与 `finish-migrations-r154` 仍未开始。

失败/诊断宿主归档 `validation/evidence_r195_r199_recovery` 共 21 文件、3,006,892 字节，SHA-256 逐一核对通过。r202/r204/r205 证据仍位于专用容器 `/work/scale-e2e-v8/evidence/`，待本轮运行结果固定后归档。

### r205–r210：原只读 PREPARE 已关闭，补齐恢复入口与标记分类

r205 完整构建、五节点原目录安装通过。其验收曾观察到控制组和两个数据组所有副本的 last/commit/applied 一致，随后在事务收尾循环中遇到组 102013 暂时无 leader，验证脚本以无说明 AssertionError 退出。该断言将选举过渡错误地当作立即失败，属于夹具处理缺陷；记录保留，未将整次恢复记为 PASS。数据库日志仍确实存在升主物理证明不足、较长 RPC 和锁等待，这些产品问题不因夹具修正而消失。后续脚本对短暂无 leader 保留原请求并继续有界观察。

`native-registration-r207` 确认节点 51 两条 PREPARE 的原登记、原 native xid、Citus 物理来源组号 5 和 canonical ABORT 均存在，没有观察到登记丢失或节点身份错配。`native-retry-r208` 的公开恢复入口返回 0，原 GID 保留。随后 `native-proof-r209` 观察 122882 已由后台恢复关闭；122881 的生产原生校验返回 true（约 122 秒），最终 pg_prepared_xacts 为空。公开恢复本次仍返回 0，说明不能把本次返回计数当成整个集群当前状态；并发恢复完成必须重新观察原 GID。未手工 COMMIT/ROLLBACK PREPARED，未重复任何原业务写入。两条关闭不等于业务行或三副本物理验收通过。

r210 源码补齐 PREPARE Finish、pending 终局、分片终局及遗留阶段三路径的元数据触达分类。实际 DATA 的 may_modify 仍按 OR 保留，任何元数据调用都不能覆盖真实页面修改保护。原生恢复入口优先从现存终局 locator 调用生产 dtx_peek，重新验证已提交 RDL 与 ParWAL；已证明的不可变决议不再依赖当前 leader 的仲裁可用性。缺失/NULL/不合法时间戳仍是未知，损坏证明仍抛错，只有缺失时才走原 leader 仲裁。该路径不把 SQL 行可见性当作共识证明，不关闭业务 VACU。新增生产决议读取组件和现有 pending 发送/触达分类组件通过；组件中的 SPI、PG 边界替身不代替数据库故障测试。

r210 正常停机、私有构建和原目录安装恢复正在进行。后续依次验原业务数据、真实三个投票副本、节点 47 离线时业务提交/回滚，以及原 51→47 迁移与源清理、51 缩容。均不得提前记为通过。r200–r205 的 35 文件、4,013,217 字节已归档并逐项 SHA-256 核对；本节新证据位于专用容器 evidence 对应目录。仍不满足部署条件。

### r214–r218：真实地址投影漂移阻塞终局派发，继续修复

r210 两扩展构建、五节点安装已完成。r214 单独安装终局感知的派发 SQL：已存在终局 locator 的负票登记不再重复请求新的决议仲裁，而是进入原 canonical RDL/ParWAL 核验和派发。运行组合为 r210 C + r214 SQL，不能写成纯 r210 验证。原 native/pending 已归零，节点 47 仍保留 122881/122882 两条原协调登记；本轮业务读取、物理副本核对及最终迁移清理尚未通过。

r215 只读证据发现具体产品缺陷：节点 47 的 node_map 是 `[1,2,3,47,57]`，已提交身份账本则证明 51 为 active、57 为 retired；协调节点 1 的地址投影是正确的 `[1,2,3,47,51]`。原派发枚举 node_map，因此漏发 51 并持续联系已停机的 57，不能满足完整收尾。两条原决议分别为 ABORT/CTS0/PLSN1139 和 1144，仍保留原 PREPARE 登记。证据位于 `evidence/address-diagnosis-r215/result.json`，未修改任何数据行或手工收尾。

后续源码已接入以下修复，构建及实际重启验收仍在执行：

- 新增 `pg_raft_registered_node_identities()`，从同一份已验证的已提交独立日志前缀枚举完整节点身份（含 staging/retired），不使用 SQL 投影或 peers 作为身份清单。
- 派发只联系该账本中的 active 端点，固定接收函数校验 cluster UUID、node ID、system identifier、incarnation 和终局格式，再执行原来的分片及原生事务收尾检查。缺地址、身份不符、网络失败、返回未知都保留原登记；退役依据是持久身份历史，不能靠一条地址行缺失来推断。
- 在控制组的独立维护事务中恢复地址投影，不与推进提交日志应用位置的事务混合。缺失的 active 地址从已提交身份恢复；冲突端点拒绝覆盖。retired 地址先不再宣告 active，且仅在稳定配置、Citus 登记和分片路由均已移除后删除地址投影。此操作不授予投票权、不移动或删除业务副本。
- 新的原目录验收将核对完整身份枚举与单点查询、全部五节点地址、原事务正常清理、错误端点身份拒绝、原已提交前缀不变，随后继续原 114689 业务数据、三个物理副本、迁移清理和缩容。

配置快照仍为 retained-prefix checkpoint；完整 InstallSnapshot、通用旧目录升级、受控重新加入和完整故障矩阵尚未完成。上述代码改动与编译不能代替集群验收，仍不满足部署条件。

r210 恢复验收最终以 `original committed transaction remains pending after canonical recovery` 失败。具体剩余状态是节点 47 的两个 ABORT 协调登记，五节点 native/pending 均为零，不能将该通用错误消息解读为原 114689 COMMIT 丢失。相关 34 文件、3,094,891 字节已归档到 `validation/evidence_r210_r215_recovery`，逐文件 SHA-256 校验通过。

r216 初次私有构建通过；代码复核将地址恢复放入独立的控制投影维护事务，并为异步派发 worker 增加 pg_stat_activity 状态和保留原决议的错误日志。r217 在五节点正常停止后重新构建（Raft 约 45 秒、partdist 约 2 秒），完整安装成功。`address-recovery-r219` 的只读观察已确认：节点 47 地址投影自行恢复为 `[1,2,3,47,51]`，原 122881/122882 协调登记为空，原 ABORT/CTS0/PLSN1139、1144 仍在。未调用人工行修复或手工 PREPARED 收尾。这是本缺陷的局部运行验证，完整恢复和后续业务、物理证明、源清理、缩容仍在执行。

另已补上 SQL 派发覆盖检查：本地仍持有的原分支端点必须全部包含在当前持久 active 身份清单中，控制日志暂时落后不能被解释为“已向所有原分支完成派发”。r220 将在 r217 完整恢复通过后、任何新业务读取之前单独安装并记录函数摘要；本条写入时尚未安装。后续业务运行组合应标为 r217 C + r220 SQL，不混写成纯 r217 验证。

### r217–r225：原目录恢复通过，真实读取再次失败，补齐任期服务状态

r217 正式原目录恢复通过；原事务 114689 的 COMMIT/CTS=3400009、独立已提交日志前缀、身份、成员配置和配置检查点均保留，五节点 native/pending/协调登记均归零。地址簿经后台恢复与独立提交身份清单一致。r220 原分支端点覆盖检查在五节点安装通过。两项证据归档 `validation/evidence_r217_r220_recovery` 共 9 文件、2,171,118 字节，逐文件 SHA-256 核对通过。

r218 生产提交日志的完整读取与按原写入者筛选逐字节相等；随后真实业务 SELECT 产生 126977、126978，均 PREPARE 超时，后续读取又遇到 leader 变化。共七次失败调用保留；r223 仅终止本任务 reader Python 进程，没有信号发送给数据库服务器，没有手工完成 PREPARED，也未重做原 INSERT。后续 business-r153、迁移清理与节点 51 缩容未执行。r224 只读诊断确认三个数据节点 PREPARED/pending/协调登记均为零，原 ABORT 决议仍保留；这证明失败事务收尾，不代表读取成功。

新定位：ShardLeaderGate 仅检查当选 leader，旧 promoted 标记及旧路由可以在本任期物理恢复尚未完成时开放访问。升主证明要求稳定的已提交物理前缀，因此新业务还可能与其检查相互干扰。r225 源码增加按当前 term/组槽位生命周期发布的服务证书，仅在独立升主 SQL 完成且本机仍是同任期健康 leader 后发布；重启和新选举重新验证，普通 Raft 角色接口不变。降级副本没有读租约，不再用时间宽限授权业务访问。异步结果还需等待 ReadyForQuery 且保留 SELECT 结果之后出现的事务完成错误。当前仍在构建/原目录验证，不能记为通过或部署可用。

r221 曾尝试为专用容器增加 CPU 资源，但宿主可用 CPU 前置条件不满足，docker update 未执行。现有测试仍为 2 CPU/2 GiB，不能写成四核测试；性能问题不能据此免除。r218 失败及 r224 诊断仍在容器 `/work/scale-e2e-v8/evidence/`，待归档。

后续构建记录：r225 两扩展构建通过；r226 五节点正常停机通过；r228 已将最终异步结果处理补丁纳入并重新构建通过。`test_async_commit_result.py` 使用生产函数及 libpq 边界替身验证迟到的事务错误、分批收到结果、未收到事务结束和连接失败，最终通过；首次运行因测试函数提取正则错误退出，属测试夹具错误，不是产品测试失败。r227 正在原目录启动与恢复，未宣告通过。r218/r223/r224 失败诊断归档 `validation/evidence_r218_r224_failure` 共 17 文件、711,670 字节，宿主 SHA-256 核对通过。

### r227–r243：任期恢复通过，控制连接失败，修复轮询与完整回复边界

r227 最终原目录恢复通过（实际构建 r228）：原身份、组配置与配置检查点不变，已提交前缀保留，原 114689 的 COMMIT/CTS=3400009 保留，五节点 native/pending/协调登记均归零。102012 在节点 51、term 125，102013 在节点 47、term 135 完成本任期物理恢复并发布服务状态，协调节点路由相符。r231 启动期真实观察到节点 51 当选但尚未就绪时，访问本地业务分片被 55000 拒绝。该观察只有节点 51 的明确负例通过；其余观察由 r233 停止，不算整套门禁测试通过。

r230 随后只执行一次真实业务读取，29.3 秒后失败：原事务 131073 在协调分片 102013 的 `dtx_coordinate` 查询投票时，本机 127.0.0.1:18747 控制连接超时。没有重试原业务写入，也没有执行后续三副本物理验收、51→47 切换、源清理及 51 缩容。r238 只读确认原 131073 已有 ABORT/CTS0/PLSN1157，三个数据节点 PREPARED/pending/协调登记均为零。恢复收尾不是业务成功。

r234/r235 观察到独立日志锁等待及 CPU 压力。r238 六次独立自连接 `SELECT 1` 耗时约 0.49～0.87 秒；原协调者投票循环和参与者等待 PREPARE 循环每轮都建立新连接，间隔 10 毫秒。源码现在改为一个等待周期内复用一条私有控制连接，每条查询仍完整结束独立事务后再执行下一条；不跨调用共享、不在断线后自动重发。控制 I/O 改为可中断且有期限的等待；结果必须读到完整 ReadyForQuery，保留结果行后出现的事务错误，非 idle、连接断开、多个结果或 COPY 均不能被当作提交确认。投票仍来自原生 PREPARE 完成后的原路径，业务 VACU 未绕过。r239 首次构建因夹具复制源路径错误退出，未编译；保留该记录。修正夹具后 r242 两扩展编译通过，实际原目录重启和 r243 回复边界验证尚在进行，不能据编译宣告修复通过。

r236 三节点 102013 的物理指纹相等仅为诊断。该组三个副本均带历史分叉警告，节点 51 回放未启用；相等不能代替独立恢复证明，没有清除警告、修改回放进度或直接启用副本。完整 InstallSnapshot、通用旧目录升级/受控重新加入、剩余故障矩阵及本轮完整闭环仍未完成，仍不满足部署条件。

r225–r238 的 52 个证据文件、7,986,607 字节已归档 `validation/evidence_r225_r238`，宿主逐文件 SHA-256 校验通过，保留首次失败、被中止的观察和真实恢复通过记录。

r243 实际加载 r242 扩展的回复边界测试通过：模拟 PostgreSQL 协议端点分别返回正常结果、结果行之后的提交错误、未结束事务、回复丢失，以及不发 ReadyForQuery 后由调用者取消。仅正常完整响应成功，其余均拒绝，取消后连接关闭；没有透明重连或重发。模拟端点不是数据库持久化故障试验。另在真实节点的 REPEATABLE READ 父事务中，对不存在的事务号只读等待，观察到整个轮询始终是同一个内部 backend；没有插入模拟票或业务数据。原目录恢复 r241 仍在执行，尚未执行后续业务读 r244。

恢复开销的另一个源码修复正在 r246 私有构建：完整前缀物理校验原先每 32 条重新打开、校验并同步整份 RDL，现在一次验证打开后将所需原始前缀复制到事务拥有的临时 BufFile，释放独立日志锁，再按原 32 条/1 MiB 上限解码并逐字节验证 ParWAL 和完整物理清单。临时文件不是持久恢复来源，不替代 RDL，不参与计票，不跨调用缓存；错误和正常退出均关闭。调用者原有任期、配置和提交前缀再检查保留。更新的生产函数组件测试通过，覆盖 97 条只打开一次、大记录分批、历史别名、缺失/冲突记录及物理清单不符；文件和 PG 边界为替身，不能代替真实重启验证。该项尚未安装到测试运行库。

### r241–r252：再次保留真实 PREPARE 失败，单次前缀校验进入原目录验证

r241 正式恢复通过：原身份、配置、检查点、已提交前缀及原 114689 COMMIT/CTS 保留，五节点 native/pending/协调登记为零。102012/102013 的服务 leader 均为节点 47，term 分别 126/136。r246 私有编译在随后业务计时开始前结束，没有把编译负载叠加到这次真实读取上。

r244 在 r242 运行库上只进行一次真实读取，约 45.8 秒后失败，原事务 135169、协调分片 102012，错误为投票等待的控制回复超时。r251 只读观察节点 47 仍有一个 native PREPARE、一个协调登记：102012 分支投票 true，102013 分支 false，登记 phase=ABORT，当次观察尚未读到持久决议。因此此时只能报告正在收尾，不能把 SQL phase=ABORT 当成已持久 ABORT，也不能重复业务写入。日志保留 group102012 的 AppendEntries 回执超时、自动归队校验与业务竞争、共识 tick 延长及客户端取消。r245 后续验收已停止，未做三副本物理验收、迁移、清理、缩容。

r246 两扩展构建通过，r250 生产单次前缀复制组件测试及升级 SQL 包装检查通过，随后 r247 正常停止五个测试节点。r248 已将匹配构建安装并启动五个原目录，继续原身份、日志和事务收尾核验；截至本条记录尚未宣告恢复通过。没有修改业务超时参数、peers、能力返回值或任何现有非测试环境。

r249 从生产已提交记录读取器提取原 114689 的两个业务 DATA 记录：102013 的 PLSN1105 为 heap insert、1106 为 btree insert，两者包含 apply_image=true 的完整页镜像。这只是后续独立物理验证的输入诊断；尚未扩展恢复证明，也没有据此清除三个副本的分叉警告或启用节点 51 回放。

r239–r251 的 47 个证据文件、7,288,282 字节已归档 `validation/evidence_r239_r251`，宿主逐文件 SHA-256 校验通过，包含首次夹具错误、真实失败和阶段通过。仍不满足部署条件。

### r248–r263：恢复通过但真实读取继续超时；扩展完整镜像证明与恢复并发控制

r248 原目录恢复最终通过：原身份、成员配置/检查点、已提交前缀和事务 114689 COMMIT/CTS 保留，五节点 native/pending/协调登记归零。r254 在三个数据节点再次核对原 135169 的 ABORT/CTS0 后，仅执行一次原业务读取。此次事务 139265、协调分片 102012 约 115.8 秒后返回控制回复超时，错误发生于原协调流程等待投票后提交 ABORT 的独立请求；响应未知不能当作没有落盘。r256 只读诊断随后观察到 139265 的 ABORT/CTS0（102012 PLSN1154），协调登记与本地 PREPARE 已由正常流程清理。没有重发原 INSERT，也没有将该读取记为通过。r255 后续迁移验收因此未执行。

r257/r260 实际实现并编译了按组串行的自动恢复：同组 target=0 和各单独 target 共用事务拥有的条件锁，后来的调用返回明确 retry；不同组互不阻塞。锁随事务结束、错误、取消或 backend 退出释放，未改变身份、成员、物理校验和多数派要求。仅测试构建增加获取锁后的可中断暂停点，供真实并发 SQL 验证。r258 正常停止五个专用测试节点；r259 安装并启动该构建，正在完成原目录恢复检查，尚未在本条记录中宣告通过。

`replica_log_image.c` 新增 v2 只读物理证据：除基线 XLOG FPI 外，仅接受经过 redo 语义检查的 heap INSERT / btree leaf INSERT 完整 APPLY 镜像。heap INSERT 的 patch 0005 分片 xid 尾部必须完整；可见性映射清位、初始化、推测插入、非完整镜像以及其他未覆盖操作不能据此认证。引用的 post-baseline 分片 CLOG 状态必须来自原写入者 PREPARE 和后续精确 terminal，并在释放物理流锁后与 canonical VACU 决议独立核对。历史错误标记不被删除，也不提供正面证明；它之后必须有正确原写入者的终态且与 canonical 决议一致。页、EOF、事务状态和日志边界仍需完整吻合。

r260 的生产函数组件测试通过，涵盖正确分片 xid/FPI、VM/推测/不完整镜像拒绝、错误写入者、零 CTS、迟到错误 terminal、重复 PREPARE 以及原始终态修正。测试边界为替身，不能替代真实页证明。r261 将在原目录恢复通过后检查三个现有非空业务副本；r262 将验证同组并发、不同组、取消、事务拒绝和 backend 退出后的重试。两项尚未完成。后续源码另补了“选择最后完整基线再验证引用事务尾部”，避免将已被新基线替代的旧事务状态误套到当前槽；以及基于 RDL/基线/物理完整镜像、保留 checkpoint 和 warning 的受控 replay resume API，均尚未安装验证，不能记为已修复恢复闭环。

r248/r254/r255/r256/r257/r258/r260 共 35 个证据文件、7,272,173 字节归档到 `validation/evidence_r248_r260`，保留真实读取失败及恢复诊断。仍未完成本轮 51→47 最终成员切换、源清理、节点 51 缩容及完整故障矩阵，不满足部署条件。

### r259–r270：真实恢复并发通过，确认 102013 原业务终态的历史身份缺口

r259 原目录恢复最终通过，身份、成员配置及检查点、原提交前缀保持一致，五节点未决项清零，两个数据组发布当期服务状态。r262 用实际 SQL 函数及仅测试构建的锁后暂停点验证：同组 target=0/指定 target 返回准确 retry，不同组可独立执行；正常结束、取消（57014）、终止本测试 backend 和拒绝显式事务（25001）后，原组锁均释放，同一请求可继续。只使用不存在的测试组号，没有创建合成副本或改变真实成员。它证明恢复任务的并发边界，不代表迁移或持久化故障矩阵全部通过。

r261 保留真实物理证据失败：节点 51、3 因并发关系访问被 55P03 拒绝，节点 47 遇到历史 sxid=0 marker 被拒绝；三个 warning 文件哈希均未改变。r265 使用生产已提交记录读取器核实完整字节，发现原 114689 在 102013 的 PREPARE（PLSN1108）绑定物理写入者 1407374883678733、sxid65536、STS3400008；PLSN1109 的 COMMIT/CTS3400009 却使用了 1407374883667969。PLSN1111 虽然使用原物理写入者，但 sxid=0、STS=0，它只是不更新分片 CLOG 的原生收尾/水位标记，不能充当原分片分支的完整终态。**此前只按写入者和 CTS 将 1111 视为充分修正的判断不成立，以这次完整载荷核验为准。**

新增产品入口 `partdist.repair_branch_terminal(group_id, shard_xid, start_ts)`：仅在已恢复的当前数据组 leader 上运行；先确认已有 ParWAL，再从原 PREPARE 和 canonical VACU 决议推导原始写入者/终态，通过既有 `shard_verdict_apply` 正常多数派追加完整标记，再验证已提交描述符、ParWAL 和同步后的原 CLOG。输入不允许指定新决议或 CTS，重试先查已有原终态，保留旧错误记录和 warning；不使用 Citus 原生提交例外。另加独立事务检查，防止夹入业务事务。该入口已编译，尚待实际原事务验证。

镜像校验现明确跳过不修改分片 CLOG 的 sxid=0 标记，且它不能关闭既有 prepared shard xid；仍拒绝保留号 1/2。只在最后完整基线之后重建引用的事务尾部，之前记录仍参与完整物理长度/历史检查。新增精确 CLOG 槽读回、文件同步、目录同步及再次读回，不以页缓存相等代替恢复持久性；不创建缺失槽文件、不改写槽内容。

r264 首次编译因新增 resume API 缺少 `raft_retirement_transactions_idle` 前置声明失败，保留完整日志。补齐声明及上述原终态恢复后，r266 两扩展和更新的生产解析组件测试通过。r267 正常停止五个专用节点，r268 已安装匹配构建、启动原目录并正在恢复检查；身份枚举与错误端点算法本轮未改变，保留 r259 结果，不再逐个重复该部分。接续 r270 将运行原终态修复、幂等重试、真实三副本镜像校验、带负例的受控 replay resume 和完整警告归档流程。截至本条记录未宣布这些运行项通过。

### r268–r277：原终态实际补齐；修复跨写入者日志的校验顺序

r268 原目录恢复通过：五节点身份、原成员配置/检查点、已提交独立日志前缀和 114689 的 COMMIT/CTS3400009 保留，未决项为零，两组当期服务恢复。r270 随后实际调用 `repair_branch_terminal(102013,65536,3400008)`，从原 PREPARE 推导写入者 1407374883678733，在 PLSN1166 追加带 sxid65536/STS3400008/CTS3400009 的完整终态，通过原正常 Raft 路径确认。显式事务调用以 25001 拒绝，错误 STS 以 55000 拒绝；原请求再次调用返回 `original_terminal_already_verified`，生产已提交记录读取器确认未重复追加。没有重做业务 INSERT，没有删除旧 PLSN1109/1111，没有改变 canonical 决议。

r270 后续物理证明未通过。r272 只读逐头诊断证实三个副本均保留连续的 1..1166，既无缺号也无重复，但以原写入者 PG WAL 地址命名的段文件中，PLSN1145..1147 位于包含 PLSN1113..1144 的文件之前。跨节点换主后 PG WAL 地址不构成全组时序，新校验器按文件名假定连续 PLSN 是产品缺陷，不能解释为数据丢失，也不能通过跳过这几条记录解除告警。

源码新增有 work_mem 上限的只读物理位置索引：逐段验证完整记录头和长度，按分片 PLSN 排序后拒绝缺号、重复及越界；消费载荷前再次核对原头。基线选择和整段页/事务证明共用该顺序，全部记录保留，PG WAL 地址仍按原字节核对，不被重写。同步纠正 `PartWALListSegments` 注释中“文件名等于分片日志顺序”的错误说明。r273 生产排序函数的组件回归与原标记/镜像分类组件通过，两扩展编译通过；组件只证明解析和排序，不能替代真实物理恢复。r274 正常停机、r275 原目录恢复和 r277 真实镜像/受控回放恢复验证排队续做，尚未报告通过。

r259–r267 的 23 个证据文件、1,936,594 字节已归档 `validation/evidence_r259_r267`，逐文件 SHA-256 核对通过。当前仍未完成本轮最终迁移清理和节点 51 缩容，不满足部署条件。

r270 对同一确定性错误重复观察 46 次后，由 r278 仅停止本任务的 Python reader（SIGTERM），未给数据库进程发送故障信号；r269 将该项记录为未通过并停止后续验收。原始结果未覆盖，终止时快照与三个节点日志另存 `stop-repeated-proof-r278`。r268/r269/r270/r272/r273/r278 共 23 文件、3,674,583 字节归档到 `validation/evidence_r268_r278`，宿主 SHA-256 核对通过。r274 五节点正常停机已完成，r275 已安装匹配 r273 构建并在原目录恢复。

后续编排 r281 首次启动因前置任务尚未创建 result.json 而退出，未执行任何业务或迁移命令，属于测试夹具错误；修正为显式等待文件及 passed 状态的 r282 已继续等待，旧证据保留。不能将编排退出记为产品故障或业务验收通过。

### r275–r289：跨节点排序实际生效；区分基线前旧 DTX 清理与当前决议证明

r275 原目录恢复通过，原提交前缀（包括 PLSN1166 完整原终态）、身份、成员配置/检查点均保留，五节点未决项为零。两个数据组在节点 47 发布当期服务状态（102012 term130、102013 term143）。r277 已越过旧文件名顺序误判，随后物理校验在 `invalid DTX record in logged-image evidence` 失败；r276/r282 因此停止，未执行业务读、迁移源清理或缩容。

r283 逐字节只读诊断定位到三副本相同的 PLSN740：32 字节 DTX_ABORT，dtxid81925，coord_gsid/CTS/verdict/参与者数和物理写入者均为零，位于最后完整 FULL838/END1102 之前。主物理回放器对 DTX 类只推进游标，不将它用于页 redo 或分片 CLOG 更新。新镜像校验此前把“每条 DTX 必须带正协调组”错误地套在这个历史清理记录上。

r284 增加有界兼容分类：严格检查记录长度、已知 kind、事务号、非负协调组；协调组为零时，只接受完整基线之前、无物理写入者/CTS/verdict/参与者的 DTX_ABORT。它不提供任何提交/中止决议证明，不修改 CLOG，也不能关闭基线后的原 PREPARE；当前引用的分支依旧必须由完整原写入者标记和独立 canonical VACU 决议证明。其他零协调组形态、负协调组、错误长度、基线后的该类旧记录均拒绝。新增诊断包含具体 PLSN/kind/长度/所选基线，避免仅有笼统错误。生产分类组件及两扩展编译通过，真实物理验证仍待 r286/r287，未宣告恢复通过。

r274/r275/r276/r277/r281/r282/r283/r284 共 29 个证据文件、2,565,231 字节归档 `validation/evidence_r274_r284`，逐项 SHA-256 核对通过；包含实际 DTX 拒绝和首次编排夹具失败，未覆盖旧记录。r285 已正常停止五个测试节点，r286 正在使用匹配 r284 构建恢复原目录。本次只重复受影响的控制组和两个真实数据组的成员状态检查；无相关代码变化的其他旧测试组保留 r275 结果，其独立已提交文件前缀仍在本次整体保全检查中。

### r286–r300：完整扫描遗漏已知的基线前 ABORT 元数据记录

r286 原目录恢复通过，原身份、成员配置、已提交前缀和原业务 COMMIT/CTS 保留，未决项为零。r287 完整扫描又在控制类型 10 失败；r288/r289 停止后续工作，没有执行新的业务事务或清理。r292 对全部控制类型做只读盘上清单，确认类型 10 仅为 PLSN782 的已提交 ABORT 元数据修复（版本1，三项），位于当前 FULL838/END1102 之前。预检已允许它被后续完整基线覆盖，完整扫描却落入 unknown-control 分支，这是新校验器实现遗漏。

源码现在对这类基线前记录核验版本、数量上限、精确长度、递增且正常的 sxid、reserved=0 和正 start_ts；基线内或基线后的记录仍不允许据此生成结果。实际引用的 CLOG 槽必须逐字匹配完整基线及已证明的后续终态。没有改写、删除或跳过原 ParWAL/RDL 字节，也没有清除 warning。

为减少每次诊断的整集群重启，r293/r294 曾尝试把原生产校验函数仅改 SQL 符号名、加入模块声明后在临时 SQL 函数中运行。组件编译通过，但实际加载因原扩展内部 ELF 符号不可见而失败，两次均未执行到生产校验函数。已保留原构建和加载错误，将其明确记为诊断夹具失败，不是物理数据验证结果；该方法已放弃，没有修改产品导出可见性，也没有覆盖运行库。后续继续 r295 完整构建、r296 正常停机、r297 原目录恢复和 r298 正式接口验证，之后才可能运行 r301 业务恢复及原迁移闭环。

r295 完整构建及排序、标记、历史 DTX/ABORT 元数据组件检查通过，r296 五节点正常停机通过。r285/r286/r287/r288/r289/r292/r293/r294/r295/r296 共 42 份证据（含失败诊断模块原始 C）、2,714,533 字节已归档 `validation/evidence_r285_r296`，宿主逐项 SHA-256 核对通过。当前 r297 原目录恢复仍在进行，r298 物理证明与受控恢复以及最终迁移闭环未宣布通过。


### r297–r312：三副本完整镜像通过，修复回放检查点与映射的观察竞争

r297 原目录恢复通过。r298 在 47、3、51 上均完成实际非空分片 102013 的 `retained_full_images_v2` 校验：完整历史 1..1169、FULL838/END1102、29 个物理块、16 个引用事务结果。原写入者完整 COMMIT 仍只在 PLSN1166 出现，相同修复请求返回 `original_terminal_already_verified`，不重复追加。该结果没有单独授权清理或归档分叉标记。

51 的受控回放恢复也通过正反验证：模拟物理证据不一致返回 XX001，armed=false、原检查点1112不变；正常请求核对完整 RDL/ParWAL、身份、配置和物理镜像后返回 `replay_resumed_verified_images`，仍保留检查点与原 warning，重复请求返回 `replay_already_enabled`。随后真实回放已追平1169，但 r298 同时进行的本地恢复检查误报“基线与持久日志/ParWAL 前缀不一致”，因此 r299/r300 停止，未执行业务写入、迁移切换、源清理或节点删除。

r304 在原状态上再次调用同一正式恢复接口，通过 `local_recovery_verified`；没有改元数据、重置或再次 enable。结合原回放日志可见，首次检查与 FILESET_UPDATE/检查点发布重叠。旧校验器先读检查点、按它重建预期映射，再分别读取可变 locmap/检查点，可能组合不同回放批次的状态。

本轮新增 `replay_recovery_catalog(oid)`：在回放工作线程实际使用的分片锁内读取基线、持久检查点和 locmap，得到一份一致观察；原始副本与迁入副本都用这一份观察核验对应的已提交映射历史。释放物理锁之后才进入 Raft journal 核验，不在物理锁中等待共识；文件损坏仍由原严格读取器拒绝，不将 XX001 一概改成重试。原有 RLI、基线收据、配置、物理前缀、最终任期检查继续生效。

r305 两扩展编译通过，r306 五节点正常停机通过；r307/r308 正在验证该修复与原请求恢复。新并发观察路径尚未宣告完整验收通过。r297/r298/r299/r300/r304 共17份证据、2,466,704字节已归档 `validation/evidence_r297_r304`，宿主逐项SHA-256核对通过，保留首次失败。随后排队的是 r311 原业务读取/物理证明/正常重启，r153 一副本离线 VACU，以及 r154 原迁移源清理/节点51缩容。正常闭环、故障矩阵和部署条件均未宣告完成。


r314 另一个私有构建已通过：`repair_branch_terminal` 的查证、普通 Raft 追加和最终确认现在共同受原有组级恢复锁保护，避免两次并发请求同时观察“标记缺失”而重复追加。该锁使用事务所有权，取消、错误、结束事务或后端退出均释放；它不改变事务协议或共识票数。该构建尚未安装，并发运行时结果不能算通过。

为遵循先完成全节点正常闭环的执行顺序，r315 只停止仍在等待前置结果、尚未执行任何产品步骤的 r310 Python 编排进程，没有给 PostgreSQL 发信号。替代的 r317 在 r309 完整恢复成功后，依次执行 r311 原业务恢复、r316 全成员在线的真实 VACU 提交/回滚和 r154 迁移/源清理/缩容。原 r153 的一副本离线场景保留，推迟到正常闭环之后的新故障验收，不把 r316 表述成缺失一票时的多数派验证。


### r307–r322：完整恢复与部分标记归档通过，续做结果未知的核对

r307 原目录恢复通过：原身份、投票配置和独立日志已提交前缀保留，原业务 COMMIT/CTS 和后续 ABORT 已核对，未决项为零，两个数据组恢复当前任期服务。r308 三个副本都通过完整物理镜像 1..1171 核对；51 此次正常当选102013领导者，其正式本地恢复证明也通过，因此没有把它再次强行启用成 follower。

r308 的47标记先因远端关系锁争用安全拒绝，再在同一正式接口重试后完成全投票副本证明和持久归档（边界1467）。随后3对51的远端观察回复成为未知，返回08006；r309/r317停止后续业务和清理。r319只读锁清单确认，当时3的管理核对与51自动恢复各持本地物理关系锁、向对方请求观察，造成跨节点等待。后续自动恢复已经归档51标记；没有人工移除标记。

r320查询原警告/归档和事务结果，保留已有成功，只续做尚未确认的归档及最终全投票副本验证；从当前领导者开始，避免同时把原工作重做一遍。08006只触发相同幂等管理请求的状态核验/续做，不会重发业务INSERT。r321随后才进入r311、r316全节点正常业务与r154迁移闭环。跨节点恢复争用的延迟仍需改进，不能把一次超时说成数据丢失，也不能把后续成功伪装成第一次就成功。r305–r319共32份证据、2,536,209字节保存在 `validation/evidence_r305_r319`，逐项SHA-256核对通过。正常闭环和全部故障验收仍未完成。


### r320–r336：标记归档完成，真实业务读取仍失败，修正复制确认计时

r320 按原请求续做后，3/47/51 的旧分叉标记均通过正式证明路径归档，g13 最终三投票副本证明通过，提交边界1467、物理位置1171。r321 随后因证据脚本把历史 v1 归档当作有 mode 字段的新版格式而停止，没有执行新的业务操作；r324 修正该归档兼容，保留六份原证明和警告，共13文件复制到 `validation/evidence_reconciled_r324` 并逐项校验SHA-256。历史证明仅归档，不用于代替当前三副本证明。

r311 的两个真实数据组在业务读取前均通过三投票副本核验。但原业务读取事务143361约38.2秒后控制回复超时；当时私有编译与读取重叠，不能排除测试负载影响。r328确认三数据节点均有该事务ABORT/CTS0，native prepared与pending为零（其中查询登记表误用了txid列，原42703夹具错误保留，不能据此证明登记为空）。在编译完全结束后，r329只重试读取、没有重发原写入；事务143362约76.6秒后仍在协调ABORT请求等待处超时。两个首次失败均保留，后续迁移、源清理、节点51缩容仍未执行。r311–r330共28文件、2,693,325字节归档并核验于 `validation/evidence_r311_r330`。

日志显示 follower 的2条批量持久接收曾耗时3–18秒，leader的5600ms窗口可能在请求尚未真正发出时已被前置身份/连接准备消耗。r331源码将所有目标的有界连接与身份准备放在发送/应答计时之前；确认窗口本身不延长，连接失败、任期变化、迟到或不完整回复仍不计票。诊断新增前置连接/身份检查耗时。真实运行修复效果等待匹配构建与原目录恢复后验证，不能将源码修改或组件测试写成业务通过。

另接通旧成员自动恢复：后台先检查其实际回放开关，对停用但保留基线的成员调用已有 `pg_raft_group_resume_verified_replay`。该接口校验本地身份、配置、已提交RDL/ParWAL和完整物理镜像，保留原检查点与警告；恢复开关后返回retry，下一轮再观察追平及归档。回复丢失仍为未知，下一轮先读状态。无法证明的副本不会被旧的直接物理重供入口截空；保留明确诊断和通过成员协议替换的路径。r326包含这项与分支终态串行化的构建通过，但尚未运行验收。r331/r332/r333将按顺序构建、正常停机、恢复原目录，再运行r318真实取消/后端退出与同请求并发检查。

### r333–r339：匹配版本重启和恢复串行化验收

r331 两个扩展已完成编译，r332 正常停止指定夹具的五个节点，r333 安装匹配 C/SQL 后在原目录重启。身份、成员配置和已提交日志前缀均保持；143361、143362 两次失败读取在三个实际副本上均为 ABORT，未决事务为零，当前任期服务恢复。没有重复原始写事务。

r318 在实际节点上验证了同组修复争用返回 55P03、不同组可独立执行、取消和终止测试持锁会话后锁释放、按原分支身份重试得到 original_terminal_already_verified 且未追加记录；显式 BEGIN 内调用被拒绝。该测试没有制造两次缺失终结记录并发追加，不能据此宣称覆盖该故障。

r336 的提取生产函数组件测试验证连接/身份准备不再占用发送后的 ACK 窗口，以及超时、更高任期和准备期间退位不会计为有效 ACK。它不替代实际集群持久化验证。r339 保存 r318、r331–r336 证据；完整业务、源清理、缩容验收仍在后续 r337/r316/r154 链上，尚不能声明通过。

### r337：原事务业务恢复验收通过

在 r331 运行版本中，通过协调节点实际 VACU 读取原事务114689的两个业务行，长度和MD5与原写入一致；原节点3正常停启后再次读取仍一致。重启保持原身份、成员配置和配置检查点，三名实际投票副本的最终物理恢复证明全部通过，旧错误标记和已提交前缀仍保留。该正常停启不能写成新一次崩溃或断电验证。首次读取耗时78.31秒，仍有性能边界。

r341 的只读采样显示多处 pg_raft_durable_log 锁等待和较高 CPU 压力，没有 OOM 事件；未改变容器资源或终止产品后台进程。当前后续 r316 验收不同数据组leader上的新提交/回滚，r154继续原迁移、清理和缩容。未安装的下一轮源代码将合并心跳连接准备与ACK计时分开，并在一次日志打开中完成ingress检查和完整前缀证明；组件测试安排在当前业务验收链结束后运行，不能提前视为通过。


### r316、r338–r350：新写入已提交，读取失败；保留原结果继续恢复

r316 在所有五个节点在线时完成真实 g12 领导权51→3转移，转移前后均有三投票副本物理证明；g13 leader为51。随后通过协调节点执行跨两个数据组的实际 INSERT 和 COMMIT，COMMIT 返回成功，事务147459、CTS4200008。后续读取先遇到分支仍处于 PREPARED，再发生协调控制回复超时，最终以事务147469的结果未知停止。回滚测试、目标重启、原迁移切换/源清理/缩容均未执行，r338 编排失败。没有把成功的 COMMIT 重发，也没有因读取超时把原写入判为 ABORT。

r345 保存原始失败日志、native prepared 和协调登记；r346 在正常停止五个原目录前，已在3/47/51三个投票副本核实147459的 COMMIT/CTS4200008。r342 编译通过，r347在全部五节点停止后安装匹配运行库并原目录启动。恢复核验逐笔读取后续失败读取的真实终态，允许 COMMIT 或 ABORT，不统一按回滚处理；恢复通过后 r349 只读取原已提交数据、补做尚未运行的回滚测试，不再 INSERT。

生产修复包括：心跳批次先完成有界连接/身份校验，再开始原有 ACK 计时；follower 在一次持久日志打开中检查 ingress 和完整描述符前缀，若有未完成 ingress 则先走正常恢复、重新打开并重新证明。未缓存跨请求证明，未跳过文件/目录同步，未放宽票数、成员身份或前缀校验。r340 的生产函数组件测试通过了迟到回复、更高任期、旧槽位、错误任期、缺条目、损坏、未完成 ingress 和不具备完整状态证明的 snapshot 等拒绝场景；这些组件结果不等同于真实集群故障验收。

r316/r338/r340/r342/r345共19份证据、3,878,455字节已保存到 `validation/evidence_r316_r350`，宿主逐项SHA-256核对通过。r347恢复及其后r349→r343→r154的完整闭环仍在执行，部署条件未满足。


r347 最终恢复验证通过：原写事务147459仍为COMMIT/CTS4200008；超时读取147468在3/47/51均为COMMIT/CTS4200021；147462、147463、147466、147469在三副本均为ABORT/CTS0。全部 native prepared、pending 和协调登记已清零；原身份、配置、已提交前缀和当前任期服务核验通过。此前进度消息曾误称后续失败读取均为ABORT，已按原始result.json更正，未改任何业务决议。r349已在当前版本实际转移g12领导权到3，并在新任期137通过三副本证明；业务读取/回滚和迁移清理仍未判定通过。


### r349–r363：原回滚完成，后续读取仍失败；接入精确分支决议读路径

r349 的第一笔实际读取151553已取得原147459写入的正确长度和校验值，决议为COMMIT/CTS4300002；随后UPDATE加显式ROLLBACK返回成功，事务151554为ABORT。紧接着的读取151555在协调组等待PREPARE投票时超时，约54.75秒返回08006。r355在三个数据投票副本均确认151555最终ABORT/CTS0，原147459的COMMIT保持；没有重做原INSERT、COMMIT或UPDATE。r351因该失败停止，目标重启、源清理和节点51缩容仍未执行。

r357接入新的严格读取证据路径：按本地分片OID、SXID和开始时间戳找到已提交RDL中的原PREPARE及其ParWAL字节，再问原协调组的持久决议。只有匹配的正向COMMIT/CTS或ABORT证据才决定可见性；缺失、错误、超时一律保留未知并返回可重试错误，不再因成员可连接就把事务当成未提交。本机自连改用loopback和实际数据库名，支持测试节点3的非默认socket目录。按精确分支身份做事务内缓存，提交、回滚或PREPARE后清除。新读路径不追加终结记录，也不手工改CLOG；正常投递仍负责持久收尾。

提取实际生产C函数的组件测试和完整partdist构建已通过。组件测试覆盖精确决议、错误/缺失分支、无效CTS、连接/结果错误、事务结束缓存清理和严格读取拒绝；不能代替实际数据库验收。r358正常停止五个专用节点，r359安装匹配版本并在原目录恢复；随后r362调用同一C读路径验证实际自连和原分支，r360仅补做原回滚后的读取，再进入r343目标正常重启和r154原管理请求闭环。

**测试配置分开记录：** 默认30000ms PREPARE预算下的r349首次失败保留。r358将五个专用测试实例的`shardpg.prepare_timeout_ms`明确设为120000，协调超时、Raft确认窗口、持久化要求和多数派均未放宽；容器资源未改变。后续通过也只能说明这个配置下的结果，不能写成默认配置通过，不能把超时根因或全部故障安全写成已解决。全部变更仅在指定可丢弃容器中，未部署用户环境。


### r359–r372：区分夹具错误与实际读路径超时

r359完成原目录安装、身份/配置/提交前缀及四笔原事务决议核验；最终因脚本把`current_setting`返回的`2min`与`120000`字符串比较而失败。r365改读`pg_settings.setting/unit`，在不重装、不重启、不重做业务的情况下完成剩余配置和当前任期服务检查。r362另因夹具误把分支组102013当作114689的原协调组而停止；实际原协调组为102012，尚未进入C读路径。两次夹具失败均原样保留。

r367实际C路径在节点3返回原COMMIT/CTS3400009（4.27秒），错误STS和缺失STS返回未知；node47同一查询因内部5秒语句预算超时返回未知（外层耗时10.69秒），整体未通过。r369只读诊断确认原PREPARE身份和决议仍完整，直接查完整函数在47耗时56.30秒、51耗时7.03秒；并非新产生的ABORT或业务数据丢失。日志指向精确证据查询和决议核验的延迟。

新增SQL实现先在已提交RDL视图中按物理写入者保存PREPARE定位信息，匹配精确SXID/STS标记后才读取选中PREPARE，避免为无关历史事务反复扫描ParWAL。选中记录的物理字节核验、同步、原写入者与协调决议验证全部保留，SQL定位行本身不授予可见性。模块与完整安装SQL同步更新。r370仅在指定夹具安装此函数，r371再验证实际C短预算路径；尚未把优化写成验证通过。


### r360、r374–r376：原回滚后的真实读取通过，继续目标重启

r360在当前120000ms PREPARE配置下完成两个数据组三投票副本证明和正式路由同步，随后一次实际VACU读取返回原147459的两行数据：3160001长度256/MD5 afc438ce3a90f2a740192c5c2560bf5f，3160003长度256/MD5 464e49eb5c4bddb1fcd9ded3a8ace3c8。原r349的UPDATE/ROLLBACK没有重做；五节点native prepared、pending、协调登记均归零，已提交RDL前缀保留。r343正在对已承载两分片的47正常停启，随后才进入原51→47成员切换、源清理和缩容。不能把本次读取通过写成全部闭环通过。

r371直接C辅助查询的短预算超时仍保留为单独未通过项：严格读路径没有把未知当作ABORT；真实业务验收保持原有可见性和恢复检查，不凭辅助函数失败就手工关闭检查。

新增CLI准备逻辑：从管理入口的`pg_settings.setting`读取数值型选举、心跳及VACU超时，验证范围后写入新目录，避免在已调过参数的集群中意外创建另一套默认配置。新完成标记保存这组值，重复准备核对实际值且不重写目录；旧标记仍保留原校验，不能据此声称曾继承超时。r375 CLI单元回归通过，真实探针和后续新节点准备另行验证。这不会改写任何已有实例，不放宽多数派或持久化条件。


r343最终通过：目标47正常停启后原身份、完整分片清单、配置/检查点和日志前缀保持，本地及三投票副本恢复证明完成，再次实际VACU读返回原校验值，五节点未决项清零。r374随后未进入r154迁移操作，原因是尚未执行的r222负向身份输入夹具仍检查已失败原r316的整体passed字段，抛出KeyError；其前置条件已改为原事务续做r360和目标重启r343实际通过证据。此前不能把r222计划当作测试通过。r381仅续做未执行步骤，不重复业务写入/回滚/读取或目标重启。排队的阶段二不会在r154闭环通过前准备新节点。

### r381–r387：真实最终配置切换继续，尚未闭环

r222缺少原参与端点身份的拒绝测试实际执行并通过，显式回滚后测试协调、分支及结果记录均为空。r154开始原51→47操作。第一个组102012首次FINAL返回结果未知（1396已持久，观察提交1395）；相同UUID重试后，r385在3/47/51观察到稳定配置1396、任期139、投票成员[3,47]、应用1397，源51为非投票follower。随后曾因旧主路由及短暂未应用前缀被安全拒绝，原失败日志均保留。第4次调用返回route_committed，并明确source_storage_retained=true；其后正在验证完全相同请求重试，不能据此宣称源清理或缩容通过。

r386补充下一阶段的真实数据接纳脚本，须等待r154闭环与r382新节点63控制组接纳均实际通过后才操作；依次准备两个非空分片、正常重启观察、同请求续做、JOINT/FINAL晋升，保留源47以构成三投票成员故障拓扑。当前仅通过语法检查并等待前置条件，不是数据组验收结果。

### r389–r392：清理前复核的实际阻塞证据

第一个组的完全相同switch请求已再次返回route_committed，原邀请/晋升/移除UUID不变；脚本确认源关系18689仍存在后调用cleanup-replica。首次清理调用返回source_draining（成员引用尚未排空），随后两次尝试在retained_replica_verification阶段出现目标3的已提交前缀ACK锁超时55P03。其后原请求进入replay_draining，等待回放退出，源数据仍保留。r392只读采样观察到阻塞来自同组102012的普通heartbeat_multi持有transition advisory锁，后续物理readiness也曾等待同一锁。这些是实际正常流程失败记录，不能写成无重试通过。正在沿用原请求继续，未关闭检查或增改票数。

r391只读解析实际node3的控制组及两个数据组独立日志，验证header、事件序号、绑定身份的CRC和提交前缀；三组通过。配置检查点分别778/1396/1367，数据组提交1397/1524。这是证据读取检查，不是新的断电或故障验证。r389已准备新的三节点真实PREPARE/决议投递故障场景，使用新的业务键，尚未执行；不重复原r143事务。

### r394–r399：第一组清理已完成，修正延迟unlink验收并从断点继续

r154的102012清理返回complete；重复调用返回completed_retry=true、原回执不变。源51的pg_class/shard_identity已无该关系，RLI为retired且授权FINAL1396/term139/request061f57f8-39e0-433f-9b8e-ce0956caec05，组槽位present=false、holders=0；目标全部分片身份及两个业务数据集合保持一致。随后脚本在176行断言主分叉文件名立即消失失败，未执行第二组。

r394只读检查发现18689/18694/18692/18693均为0字节、0分配块，无其他fork/segment，无catalog引用及原生PREPARE。PostgreSQL的mdunlink将永久关系主分叉截为0，再在下一次checkpoint删除文件名，防止DROP恢复前重用relfilenumber；不应手工unlink。r395保留原失败，从第二组继续；当前阶段只允许这种裸主分叉零块占位，原计划的源正常停启后仍必须验证所有文件名消失。不重做第一组切换/清理、不重做业务写、不发人工CHECKPOINT、不删除文件。r382/r386因前置失败退出且未执行产品步骤；后续队列改为r396/r398等待实际r395通过，原r154不补写PASS。

### r400：第二数据组最终成员配置已提交

r395继续原move:4:0:51:47，r400在3/47/51均观察到102013稳定配置1527/term152，commit=applied=1527，投票成员[3,47]，源51为非投票follower。配置检查点同为1527。此时CLI仍在后续路由和恢复证明阶段，不能提前判定第二组清理、节点缩容或正常闭环通过。

第二组原switch请求随后返回route_committed。期间记录了旧路由仍指向51以及升主物理证明尚未完成的拒绝；r401观察目标无分叉标记、回放1225、未决项0，正常升主流程随后完成并通过控制日志登记47/term152。没有直接调用控制上报去越过升主准备。相同请求复核与后续清理仍在进行。第一组零块主分叉占位文件已随正常checkpoint自行消失，无人工CHECKPOINT或文件删除。

在等待第二组复核时，修复源码中一处独立内存安全问题：ShardMarkDivergedUnlocked原来把snprintf的“所需长度”直接传给write，长错误原因会越过512字节栈缓冲区读取。现按数据库编码保留完整字符并补换行，保证写长度有界。此修改尚未构建、安装或测试，当前正常验收仍使用r357库；它只解决越界读，不代表分叉标记的原子持久化或捕获前意图协议已经修复。


### r395 / r402–r403：两个源副本清理完成，正式缩容尚在执行

r395第二组cleanup依次经历source_draining和replay_draining，原键续做返回complete，完全相同请求再次返回complete。源51正常停启后，两组原物理文件名全部消失，storage状态idle=true、blockers=[]，独立共识历史保留；无人工CHECKPOINT或unlink。当前进入remove-node预检，尚未完成节点退休及缩容后的真实VACU提交/回滚，不能判定完整闭环通过。r400/r401原始观察共3文件63040字节已归档validation/evidence_r400_r402并逐项核对SHA-256。r403仅在r395正常闭环、r396新63控制组加入及r398实际两组数据接纳均PASS后，才启动新的r389 PREPARE/投递故障和进程崩溃测试；等待不等于已执行故障。


### 用户收紧范围：完成本次节点51缩容后停止（r404–r405）

用户要求仅收尾正常扩缩容和副本迁移，不再扩展故障边界。r404取消了等待中的r396新节点63准备/控制组接纳、r398数据组接纳和r403/r389故障队列；三者均未执行产品步骤，node63没有创建。r395在已返回的remove-13与下次重试之间停止，未打断数据库管理命令，未执行缩容后的新业务写入或进一步停启。其KeyboardInterrupt是用户取消后续流程，不是产品缺陷；原remove-13的实际失败仍保留：identity_retirement阶段节点1尚未应用原控制与身份退休，回复明确远端可能已提交。r405只使用原端点和原UUID续做本次remove-node，完成后只读核对退休、成员及元数据，然后停止。

#### 遗留问题及未验证范围（本轮不再继续修复）

| 项目 | 当前事实与限制 |
| --- | --- |
| 完整状态快照/压缩 | 已有配置检查点并随完整独立日志恢复；完整状态InstallSnapshot及安全前缀压缩未接通。不能把配置检查点说成完整数据库快照。 |
| 其他持久化缺口 | 分叉警告文件仍有O_TRUNC、写入/同步失败仅告警、读取异常被视为缺失、非持久unlink等问题；捕获丢失到警告之间仍有崩溃窗口。pending旧文件缺少完整CRC/历史见证机制。独立Raft日志的已实现持久化不能代替这些缺口。 |
| 历史数据升级、重新加入 | 通用可验证升级和受控重新加入未完成。历史文件部分丢失不能补造空状态恢复投票；整套自洽PGDATA回滚、复制PGDATA冒充原节点按用户要求暂缓。 |
| 故障矩阵 | 此前有分段进程崩溃、持久化错误及成员变更测试，但当前新三投票副本场景r389没有执行；不能声称完整覆盖所有PREPARE/回滚、成员过渡、迁移清理阶段、未知回复和组合故障。没有真实断电验证。 |
| 正常操作延迟 | 正常迁移曾遇到同组锁超时、升主证明和路由等待，需同键重试。默认30秒PREPARE配置有真实失败；r360成功使用明确的120秒配置。直接孤儿事务决议辅助查询仍有5秒预算内超时，返回未知。 |
| 未完成的新验证 | 新节点准备继承超时的CLI单元测试和实际探针已通过，但新63的实际prepare-node流程按本次要求取消；不能算该新增路径的集群验收。缩容后的新增VACU写入/回滚也按停止要求没有执行，不重复原写事务。 |
| 未安装的源代码 | ShardMarkDivergedUnlocked的snprintf越界读修复已保留源码及测试脚本，但尚未构建、执行该测试或安装；当前容器仍是r357 C库和r370相关SQL。不能把它列为运行时已解决。 |
| 当前适用限制 | 单管理数据库；合法ASCII节点名/IPv4或DNS地址，不支持IPv6接口；新目录准备需全新PGDATA；历史前缀导入16 MiB/65536条限制；基线持排他锁，默认约1 GiB块数上限，目标需要正常重启；大TOAST、非超级用户及worker驱动业务的完整验收尚缺。版本号检查不能证明二进制补丁逐字节一致。 |

正常路径的分段通过与上述边界分开记录。保留工作区现有修改和用户文件，不部署、不重启其他环境。后续若恢复任务，应从本节及r405最终结果继续，不重做原业务事务、不重新初始化已存在目录，不默认启动已取消队列。


#### 最终收尾结果：本次正常缩容通过，按要求停止

r405沿用原操作键`remove:1dd4d518-2667-43e5-848c-a9fed74262ae:51:39aae49a-dd9e-481b-8102-b5184bac7823`和原移除UUID`b2a9906a-9f31-4cef-b996-c4b18eea3987`，一次续做约85.90秒，CLI退出码0。完成记录为`state=complete`、`history_retained=true`、`retired_endpoint_sealed=true`。原UUID前后未变化。

在存活节点1、2、3、47分别核对：控制组稳定最终配置913，投票成员[1,2,3,47]、learner为空；节点51身份retired；node_map、Citus登记、路由引用均为0；native prepared、VACU pending、协调登记均为0；首分片流程保持on。源51本地退休封存匹配FINAL913/term392及原请求UUID。未执行后续停启、离线重试或新增业务事务。

| 正常操作 | 已取得的真实结果 |
| --- | --- |
| 非worker4节点扩容 | r168节点47入簇及同参数完成重试通过，控制组和Citus/节点元数据核对通过；首次过程中的失败及续做证据保留。 |
| 目标已承载其他分片的准备 | r149两个非空业务分片51→47的learner准备、基线/ParWAL/RDL与正常重启恢复通过；第二组导入保留第一组数据。 |
| 目标重启与业务核对 | r360原提交/回滚后的真实读、r343目标正常重启后身份、配置检查点、日志及数据校验通过，使用明确的120秒PREPARE配置。 |
| 成员和路由切换 | r154/r395两组FINAL和路由均完成，最终投票成员[3,47]；同键switch重试通过。 |
| 源清理 | 两组cleanup及相同请求重试complete，源关系/映射删除、退休回执持久，目标原数据不变；源正常重启后原物理文件全部消失。 |
| 节点缩容 | r405原remove-node续做成功，四存活节点成员、身份、Citus、地址、路由和未决项核对通过。 |

**结论：已验证上述隔离配置、数据规模和操作顺序下的正常扩容—迁移—清理—缩容管理流程，允许按原请求重试。** 这不是任意规模、默认超时或完整故障安全验收；缩容后的新增业务提交/回滚按用户停止要求未执行。部署条件仍未满足，本轮不继续修复遗留边界。

最终归档：`validation/evidence_normal_remove_r406/`，31个文件、1,892,308字节，逐项SHA-256核对通过。包含r395迁移/清理全过程、首次缩容失败、r405实际完成和只读核验、用户取消队列的记录；r154更早的第一组失败/通过证据在`validation/evidence_r154_r399/`。三个已取消队列的commands/calls均为0，未创建node63。所有操作仅发生在指定临时容器，现有运行环境未部署或改动。


### 2026-11-09：缩容后的正常业务读取与回滚续测

在先前原节点51缩容成功后，r407正常转移102012组leader，立即同步路由时旧路由仍指向47，返回远程55000被包装的P0001；r411在升主完成前直接读取副本壳表被保护机制拒绝。两次均发生在业务写入前，原错误与只读路由观察保存在 `validation/evidence_postremove_r413/`。r412等普通升主和路由收敛后开始新的真实VACU事务，业务键1710001、1710003，其原COMMIT已返回成功，但紧接的读取因为node47无法及时获取事务155652决议返回40001。原失败及其协调组PREPARE过程保存在 `validation/evidence_postremove_r416/`，不得视为首次通过。

随后node3、47独立核验事务155652在协调组102012的原持久决议为COMMIT/CTS4400024；正常后台收尾清除prepared、pending及协调登记。r417在47对出错分支27054/81920/4400023进行精确查询，得到同一原决议，但查询耗时13.01秒，超过C读取路径的5秒语句预算；单次结果只证明该次超时有合理解释，不证明唯一瓶颈。证据在 `validation/evidence_postremove_r420/`。

r419没有重复原INSERT/COMMIT：先核对原决议，再读取原业务键，执行一次新事务UPDATE/ROLLBACK，读取回滚结果并核对两个分片既有数据、5节点未决项、51退休封存及保留历史。该续测最终PASS，证据为 `validation/evidence_postremove_r425/`。实际首读失败、可用性延迟与两次前置次序错误仍保留。

为改善正常读延迟，源码新增Raft已提交PREPARE候选输出过滤；对所选PREPARE及marker的ParWAL核验和原协调决议核验保留。审查曾发现草稿略过非候选记录JSON解析，现已恢复与旧路径相同的范围内JSON验证。r426目前仅在隔离副本构建、组件验证，尚未安装或证明真实查询能在5秒内完成。完整状态快照、现有故障安全与通用部署条件没有因此改变。交接见 `validation/HANDOFF_ACTIVE.md`。


#### 测试环境隔离更正

后续只读核查发现，容器内仍运行的 node48（PID43124）也使用 `/work/pg-install`。更早 r359 的记录显示曾使用该路径的 pg_config 执行两扩展的 make install；node48 maps 中两个扩展仍指向该目录的旧、已替换 inode。此前仅以“五个目标节点已停止”判断可覆盖共享库是不充分的，存在触及 node48 后续重启所用库路径的风险。现有证据不能单独证明每个旧 inode 由哪次安装产生，也不能判断对 node48 已发生的实际影响；未对 node48 进行停止、重启或恢复。

后续已准备独立安装副本 `/work/pg-install-r428-isolated`，并在 r429 仅向该副本放置经 r426 构建的产物；原 `/work/pg-install` 不再作为写入目标。尚未在节点上启动新副本，实际运行库路径及业务验证仍待完成。此项更正不改变之前的业务结果，但更正了先前“其他环境完全未受影响”的表述。
