# 2026-11-03 继续修复记录

这是过程记录，**完整交付尚未完成，不满足部署条件**。正常的“准备 → 扩容 → 迁移 → 清理 → 缩容”仍未验收；故障安全也未整体验收。不能把下列控制组测试写成业务分片或迁移测试。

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
