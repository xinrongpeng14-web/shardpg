# shardpgctl 扩缩容操作指南

> 2026-11-03 更新：`prepare-node` 现在要求协调者提供可信的共同节点证书，并在新实例启动前保存本地 incarnation；重试会核对该身份。新增控制日志 STAGING 登记只预留身份，不授予投票权。全流程验收仍未完成；实测与未解决问题见 [继续修复记录](VACU_REPAIR_20261103.md)。


本文针对启用首分片事务流程的 ShardPG 集群。示例中的主机名、端口和目录均为占位值，需要替换为实际部署信息。

最新真实测试与未完成项见 [2026-11-03 续修记录](VACU_REPAIR_20261103.md)，其中r27～r30补充运行时身份锁、槽位持有、见证文件同步失败及进程崩溃恢复。本版已将节点历史检查接入启动恢复，但**没有完成旧 PGDATA 的安全导入/升级**；仅执行下述 SQL 升级脚本不能让旧数据目录兼容新历史格式。不要在现有环境安装本版，也不要给旧目录补造空历史。

**当前状态：全新非投票节点可做本地准备；加入投票成员、副本迁移、迁移后的源副本清理重试及实际缩容仍被安全门禁阻断。** 源码审计发现控制组变更缺少可靠的持久化与恢复协议，数据组变更存在多数派计票、并发及崩溃恢复风险；这些故障场景尚未全部通过故障矩阵复现。`partdist.pg_raft_group_membership_change_supported()` 在修复并验证上述协议前返回 false。`prepare-node` 只初始化新的 PGDATA、不可变身份、扩展和本地地址簿，不在 Citus 或 Raft 投票成员中登记目标；它仍会启动目标以便预检。`add-node` 和 `move_replica` 在实际改变成员或建立副本前拒绝；即使成员变更能力将来启用，`move_replica` 仍有独立门禁，阻止删除源副本，直到目标副本持久性和清理恢复机制经过验证。对于已中断的迁移应保留已有副本并检查现场，不能手动删除源数据。下面的流程和参数供修复、测试和未来启用后参考，不表示当前可以成功扩容或迁移，更不能据此承诺生产在线操作。

目前 `CREATE TABLE ... SHARD KEY` 也会在提交空表及 Citus placement 前检查可信数据组创建协议版本；现有版本为 0，会明确拒绝。此前隔离测试发现旧建组代码先用包含尚未初始化副本的投票集在 placement 上建组，再等待选举，形成 180 秒等待和半程 Citus 元数据；此保护只避免新增半程状态，不代表已经实现安全建组。

本版不能与旧版混跑。后续具备升级工具时，仍须逐节点核对既有 CONFIG 日志、已应用位置、持久成员和快照。已有未应用 CONFIG 会阻断后续应用；环外日志现在逐条回读应用，真实缺口及应用失败仍停在原位置，不再快进或超时跳过。

## 1. 准备

1. 在所有节点部署相同构建的 PostgreSQL、Citus、pg_partdist、pg_raft，以及项目要求的内核和 Citus 补丁。扩展版本字符串一致不能证明二进制或补丁一致，应另行核对构建产物；`scripts/check_pg_install_patched.sh` 检查所需 Citus 动态符号，`partdist.dtx_router_hooks_ready()` 检查启动时首分片钩子是否绑定。
2. 使用已有节点集群，确保协调者、全部现有节点和 TSO 正常，节点之间网络与认证可用。所有节点需要加载 `citus,pg_partdist,pg_raft`，启用 `pg_raft.raft_enabled`、首分片协议，设置可用的 `pg_partdist.tso_conninfo`，并为预备事务及后台工作进程留足容量。目标机上的 PostgreSQL 进程也需要能认证连接 TSO 和其他节点。
3. 本实现的地址簿与投票配置已经分离。启动地址与已提交ADDRESS记录合并到共享的固定槽位；槽位在同一共享内存生命周期内只追加、不重排或回收，不能用逐节点修改peers授予投票权。最多 32 个地址（包括协调者）；节点号范围 1～65534，且必须唯一。准备与加节点按节点号和主机端口组合识别，允许不同主机重用端口。五参数 `move_replica(shard, from_host, from_port, to_host, to_port)` 与对应预检已按完整地址定位。旧三参数接口仅在源、目标端口分别唯一时可用；有歧义时明确拒绝。主机地址使用各节点都能解析的 IPv4 地址或主机名，当前不支持 IPv6 peers 格式。
4. 在管理机及需要执行初始化的目标机上安装 Python 3.10 或以上版本及兼容的 `psql`。可在项目扩展目录使用与部署一致的 `pg_config` 构建并安装：

   ```sh
   cd /path/to/shardpg/pg-partdist-src
   make PG_CONFIG=/opt/shardpg/bin/pg_config
   make PG_CONFIG=/opt/shardpg/bin/pg_config install
   ```

   `shardpgctl` 与 `shardpgctl.py` 随 PGXS 安装到 PostgreSQL 的 `bin` 目录。安装本身不会升级已有数据库中的函数。已有数据库在部署兼容二进制和首分片事务 SQL 后，需要在每个相关节点的管理数据库分别安装 `pg-raft-src/sql/membership_capability.sql` 和 `pg-partdist-src/sql/scale_operations.sql`；新建扩展使用更新后的扩展安装 SQL。执行升级前备份并在隔离集群演练，SQL 失败时不要继续扩容。

   升级脚本只修改管理接口和本地管理元数据（包括节点显示名及协调节点操作日志），不迁移业务数据。`membership_capability.sql` 不更改首分片开关；在本次隔离集群中，其各条语句在开关为 `on` 时执行成功。`scale_operations.sql` 需要**在每个节点分别执行**：它在本节点的显式事务内使用 `SET LOCAL citus.enable_ddl_propagation=off`，避免 Citus 将函数定义作为无受管分片的分布式事务传播；首分片协调与自动全局事务设置均不改变。提交或回滚后，DDL 传播设置恢复为该连接原值，其他连接不受本地设置影响。单节点升级在一个事务内完成，但各节点之间并非原子升级；中途失败时须保留维护窗口、逐节点核对并完成升级后才能恢复业务。这两个脚本应由超级用户在已停用业务和成员变更的维护窗口执行，并使用 `ON_ERROR_STOP`。

   ```sh
   /opt/shardpg/bin/psql -X -v ON_ERROR_STOP=1 -h NODE_HOST -p NODE_PORT \
     -U postgres -d postgres -f /path/to/shardpg/pg-raft-src/sql/membership_capability.sql
   ```

   ```sh
   /opt/shardpg/bin/psql -X -v ON_ERROR_STOP=1 -h NODE_HOST -p NODE_PORT \
     -U postgres -d postgres -f sql/scale_operations.sql
   ```

使用 `.pgpass` 或 `PGPASSFILE` 管理数据库连接密码，并按 libpq 要求限制文件权限。配置必须覆盖管理工具的连接，也必须覆盖实际发起节点间连接的 PostgreSQL 服务进程；管理机环境变量不会自动传给其他机器上的服务。`prepare-node` 使用 SCRAM，协调者 postgres 角色必须具有可用的 SCRAM 密码验证信息，且新节点初始密码及服务进程凭据必须与角色同步后的认证匹配。工具只检查验证信息类型，不读取或输出验证信息。各节点的 SSL、证书及 `citus.node_conninfo` 也需兼容；工具会检查双向连接，不会自行降低 TLS 要求。

## 2. 初始化新节点

以下在目标节点机器上，以将运行 PostgreSQL 的操作系统用户执行。此步骤创建全新数据库目录、启动实例、安装扩展并初始化本地地址簿；**它不使目标成为投票成员，也不注册 Citus 节点。** 不会覆盖任何已经存在的目录，即使目录为空也会拒绝。初始化中途失败可能留下目录或进程，不会自动删除；先检查报错和目录下 `shardpgctl.log`，确认状态再处理。

初始化先从协调节点读取并校验规范格式的集群 UUID 及不可变的初始投票成员清单；`pg_raft_initdb --cluster-uuid --bootstrap-voters` 独占创建目录并同步父目录，然后运行 initdb、读取 system identifier、建立绑定集群 UUID、初始投票成员和 node ID 的节点历史，最后由 `shardpgctl` 写入配置、启动并安装扩展。`pg_raft_initdb`、`pg_raft_init_history` 和 `pg_controldata` 必须与安装产物一起存在；历史创建失败时不会发起启动，并保留现场和具体错误。首次初始化包装器只供建立全新实例，不授予成员资格；`add-node` 的成员能力门禁仍必须通过。已有分片的数据目录不可用该工具“补初始化”。

```sh
export PGPASSFILE=/secure/cluster.pgpass
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 \
  --user postgres --psql /opt/shardpg/bin/psql \
  prepare-node --host worker5.example --port 5436 --node-id 5 --node-name edge5 \
  --data-dir /srv/shardpg/worker5 --pg-bin /opt/shardpg/bin \
  --password-file /secure/new-node-password \
  --allow-cidr 10.0.0.0/24 --tso-host master.example --tso-port 5432
```

`--host` 是其他节点访问新节点的地址，`--allow-cidr` 可重复指定，仅应允许实际需要访问的网段；还要按实际部署配置双向网络、服务进程的凭据和其他节点的 `pg_hba.conf`。密码文件只包含新实例 postgres 用户密码，不要将密码直接写入命令行或日志。`--tso-host/--tso-port` 指向实际 TSO，未必一定是示例中的协调者。`--max-prepared-transactions`、`--max-worker-processes`、`--max-groups` 可按容量调整。工具在初始化前检查目标目录父文件系统至少有 256 MiB 和 1024 个可用 inode；该下限仅用于避免显而易见的初始化失败，不表示容量足以容纳待迁移的业务分片。`prepare-node` 不会验证全部二进制兼容性，也不能代替服务启动后的网络与认证检查。

目标机器已有其他数据库实例或其他分片并不要求清空整个机器；首次 `prepare-node` 的数据目录必须尚不存在。准备完成后，工具在该目录写入不含密码的 `.shardpgctl_prepare.json` 完成标记。用完全相同参数重复执行时，它读取标记，连接本机实例，核对 PGDATA 路径、节点号、地址、名称、集群 UUID、初始投票成员、扩展版本、配置及本地节点登记；全部吻合才输出 `already_prepared`，不重新 initdb、不改写目录。目录存在但缺少或损坏标记、实例不可访问、认证失败，或者任何身份和配置不一致时，命令保留目录并报错。重复检查需要能使用 `--password-file` 中的当前 postgres 密码连接本机实例。若要加入其他方式准备的 PostgreSQL 实例，须先自行核实其配置与历史；本命令不会将它认领为已完成的准备。已经承载业务数据的实例未经完整兼容性及安全验证，不应直接作为扩容目标。

隔离 v8 测试的首次 node48 准备在扩展安装时因新装 SQL 注释截断而失败，原 PGDATA 和日志保留在 `/work/scale-e2e-v8/evidence/prepare-node48-first-r1.log`。修复后使用全新 node49 验证首次准备、相同请求返回 `already_prepared`、不同显示名被拒绝且完成标记未变化；记录在同目录的 `prepare-node49-{first,repeat,mismatch}-r1.log`。node49 的完整升级 SQL 也通过 `ON_ERROR_STOP=1`，记录在 `move-endpoint-upgrade-node49-r1.log`。这些结果只验证本地准备与 SQL 安装，不代表节点已加入投票组或副本迁移可执行。

`--node-name` 是可选的显示名，示例 `edge5` 与 Raft 节点号 5、连接地址 `worker5.example` 是三个独立字段。显示名须以 ASCII 字母开头，长度 1～63，可含数字、点、下划线及连字符。准备阶段仅校验名字；真正的名字登记由后续 `add-node --node-name` 通过控制组日志传播。未指定时，旧节点保留 `master`/`worker<节点号-1>` 的兼容显示名。

## 3. 预检和加入

以下命令可以从能访问协调者及所有节点的管理机运行；`--coordinator-host/port` 指向 Citus 协调者，执行数据库管理操作的连接也在协调者上。工具不要求登录到协调者机器运行。

预检还会从数据库服务内部执行一次本机TCP连接。管理终端的 `PGPASSFILE` 只供管理客户端使用；后台恢复、控制日志应用等自连接要使用**实际启动PostgreSQL服务进程时**继承的认证环境。因此新节点机器上，应在执行 `prepare-node` 或由服务管理器启动PostgreSQL之前，为数据库操作系统用户配置可读的密码文件（权限0600），包含 `127.0.0.1:本机端口:postgres:postgres:密码` 及实际需要的其他节点项。不要把密码放到命令行中。

在管理机上连接待检查的节点，可以单独查看结果：

```sh
/opt/shardpg/bin/psql -X -h worker5.example -p 5436 -U postgres -d postgres \
  -c 'SELECT partdist.pg_raft_service_connectivity();'
```

`ok=true`、`reason=ok` 且返回节点号和端口符合预期，表示该次服务自连接身份核对成功；它不表示节点已经加入投票组。`password_missing` 表示服务没有取得密码，即使管理机当前能登录也不能通过；`authentication_rejected` 检查pg_hba、角色密码与服务密码文件；`connection_refused` 检查监听地址和端口；`tls_failure` 检查服务使用的证书与SSL配置；`timeout` 检查连接数、资源和服务日志。修复服务启动环境后，按运维流程正常重启相应节点，再执行同一预检；不要重做initdb。旧安装缺少函数时，需要匹配的pg_raft二进制和 `sql/service_connectivity.sql`，但这不替代上文要求的旧数据安全升级验证。

`master`、`worker1` 等字符串现在按真实DNS主机名处理，底层不会再强行改成127.0.0.1。单机多端口实验应明确使用回环地址或由实验环境提供名字解析。当前管理接口的主机名仍限ASCII主机名/IPv4，IPv6地址格式尚未接通。

```sh
export PGPASSFILE=/secure/cluster.pgpass
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  add-node --host worker5.example --port 5436 --node-name edge5 --check

/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  add-node --host worker5.example --port 5436 --node-name edge5
```

预检检查连接、规范且一致的集群 UUID 与初始投票成员清单、节点身份、版本、扩展与 SQL 对象、首分片钩子、原生 prepared/VACU pending 事务实际计数、Raft 组登记数与 `pg_raft.max_groups`、节点号及主机端口组合冲突、现有节点可达性和 peers，并检查当时是否观察到唯一的控制组 Leader 和多数派应答。同一端口可用于不同主机；迁移预检可以用五参数接口精确识别源、目标，旧三参数接口在所选端口有歧义时拒绝。v8 的真实 PostgreSQL 单用户测试覆盖了不同主机端口复用、目标 Citus 地址精确匹配和迁移安全门禁，证据为 `/work/scale-e2e-v8/evidence/move-endpoint-singleuser-r1/result.log`；它不证明实际副本迁移成功。直接调用 `shardpg.add_node` 的 SQL 路径也会在变更前比对协调者和目标的不可变集群 UUID 与初始投票清单。待加入目标必须有至少一个空余 Raft 组槽位；尚未完整加入的目标还必须通过组 0 成员变更能力门禁，当前返回 false，预检因此不会报通过。Leader、多数派和槽位余量只是执行时的瞬时观察，不能保证后续不会发生故障或磁盘足以承载业务分片。预检也不能证明二进制补丁完全一致。增加节点不会自动把既有分片或副本迁过去。

管理入口还会用 Citus 自身的角色接口核对协调者身份。目标已出现在 `node_map`、Citus 和 `peers` 中，只说明地址与 SQL 登记可见，不证明控制组成员切换和节点身份已提交；此时重复 `add-node` 或 `add-node --check` 会返回未验证状态，不再调用旧入簇 SQL。迁移预检为空、重复、无效，或声称全部通过但缺少必要的分片和事务检查项时，也会拒绝继续。隔离 v8 中不存在的分片返回 `bucket` 未通过及退出码 1，证据为 `/work/scale-e2e-v8/evidence/move-missing-shard-check-cli-r3.json`。

**这些预检不是严格的只读操作。** `add-node --check`、`check-node`，以及 `prepare-node` 中执行到现有节点检查的路径，会查询各节点的 `pg_raft_group_status()`。该函数即使只筛选控制组，也会先遍历并可能恢复该节点所有已知的 Raft 组；恢复可能创建或同步 `seen` 标记和硬状态文件、调整恢复位置，发现损坏时还可能将组置为错误状态并撤销其 Leader 身份。因此，即使能力门禁随后拒绝本次扩容，不能据此推断各节点文件或内存状态完全未变化。预检不会主动修改 `pg_raft.peers` 或发起成员变更；请先保留有关文件和服务日志，在维护窗口评估这些恢复可能带来的影响。

加入涉及多台机器上的独立操作，失败或超时不等于所有更改均回滚。应保留完整错误、检查各节点 `pg_raft.peers`、`partdist.node_map`、Citus 节点和服务日志；排除报错后，在实际状态符合提示的可续做状态时使用相同参数重试，不能盲目更换节点号或直接删除元数据。

`--node-name` 要在实际 `add-node` 调用中与预检使用同一值；名字登记在节点入簇及 Citus 登记核验之后执行。若名字登记回复丢失，先检查各节点 `partdist.node_map.display_name`，再用相同参数续做。名字不改变 Raft 投票身份或 Citus 连接地址。

Citus 节点登记这一固定的纯元数据步骤使用独立管理连接：仅该连接的单个事务关闭首分片协调并使用 Citus 自身的提交方式；业务连接和数据事务保持 VACU 流程。管理连接独立提交，断线或外层调用失败时其结果可能未知，需要检查 Citus 登记后才能续做。直接调用 SQL 的管理员必须是超级用户，并在事务块外单独执行 `SELECT * FROM shardpg.add_node('host', port)`；不能包进其他函数、CTE、聚合或与其他 SQL 组合。当前组 0 安全能力仍为 false，上述登记路径不能用于绕过成员变更门禁。

例如，在协调者连接中检查：

```sql
SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id;
SELECT nodename, nodeport, isactive, noderole FROM pg_catalog.pg_dist_node ORDER BY nodeport;
SHOW pg_raft.peers;
```

还需逐节点检查 `SHOW pg_raft.peers`、Raft 控制组状态和服务日志，确认全部收敛后再安排迁移及业务验证。

## 4. 迁移已有副本

**当前数据组成员变更能力为 false，新的副本迁移在建立目标副本前被拒绝；对于旧迁移的清理重试，独立的清理安全门禁也会在产生 hold 或删除源副本前拒绝。** 待成员协议、目标持久性与清理恢复机制修复并验证后，在协调者连接中以主机名和端口的组合精确指定源、目标，例如：

```sql
SELECT * FROM shardpg.move_replica('customer_111208',
                                   'worker3.example', 5434,
                                   'worker5.example', 5436);
```

也可从管理机连接协调者执行预检：

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  move-replica --shard customer_111208 \
  --from-host worker3.example --from-port 5434 \
  --to-host worker5.example --to-port 5436 --check
```

不同主机可以复用相同端口，例如源 `worker3.example:5432` 与目标 `worker5.example:5432`。五参数 SQL 和 CLI 的 `--from-host/--to-host` 会按完整地址分别查 `node_map` 与目标 Citus 登记。旧三参数 SQL/仅给端口的 CLI 仅在两个端口各自唯一地对应一个活跃节点时可用；有歧义时返回明确诊断，不猜测节点。CLI 两个主机参数必须同时给出。

预检逐个列出共置分片在控制面及 Raft 中的当前登记、目标已有的其他分片数、同一分片的碰撞、目标组容量、源端独占锁基线的大小预算和未决事务。目标已有其他分片是允许的，但必须在迁移前后核对其身份与业务数据。`partdist.scale_operation` 及事件表只保存协调节点的操作阶段和请求 ID；日志中的“已确认阶段”不能单独作为目标可恢复、成员切换成功或源副本可删除的证据。目标需要在复制与回放之后正常停启，再核对基线、ParWAL、Raft 描述符、提交和应用位置，最后才允许清理源副本。当前执行路径仍被门禁拦截，预检通过也不表示可以进行实际迁移。

新的 `partdist.shard_baseline_status(<目标本地分片 OID>)` 暴露本节点物理基线标记和持久回放 checkpoint 的对应关系；基线截断前写入 `open`，收到收尾记录后写入 `end_seen`，相关页面、CLOG 和回放位点持久化后才成为 `complete`。迁移必须要求正常停启后仍显示 `baseline_durable=true`，并与本次基线起点和结束位点一致。v6 隔离测试验证真实 ParWAL 顺序为 FULL→FPI→END、END 前仍 pending、写失败在 arm/截断前返回；v7 在临时故障构建中模拟捕获丢失，验证无 END、分叉保留及重试，并在普通构建中核对文件集哈希、标记和无关表跨正常重启保持。每个回放阶段的进程退出仍待故障注入验证。该标记只证明本地物理基线与 checkpoint 的先后关系，不证明目标已有完整 ParWAL/Raft 日志、组世代、成员资格或业务路由，因此不能解除迁移门禁。

当前物理基线须以单条独立语句发起，不能处在显式事务、PREPARE 或已有本地写入之后。源分片主表会获取 `AccessExclusiveLock`，最多等待 30 秒；持锁到发射事务结束，期间该分片的普通读取、行锁、写入和 VACUUM 都会等待。默认最多扫描 131072 个 8 KiB 块（约 1 GiB，`pg_partdist.fileset_exclusive_baseline_max_blocks`）；只有规划维护窗口和停顿后才应显式调高。30 秒只限制等锁时间，发射与复制期间的持锁时长没有硬上限。该限制防止并发物理 WAL 越过基线 END；尚未实现允许持续访问的在线快照与 WAL 栅栏协议。

替换为真实分片名和端口；源和目标必须不同，目标必须是符合条件的已加入节点，且不能已有该分片副本。其他分片的数据是否存在并不等于该分片可以安全覆盖：仍应核对目标实例的部署、容量、权限和该分片的本地状态。迁移会涉及物理基线、Raft 副本成员、控制面及 Citus 元数据，并非复制原节点整份 PGDATA；对源副本的清理须以目标和控制面状态确认成功为前提。中断后检查实际返回和各节点状态，再按提示重试。不同节点之间物理文件标识、日志和元数据必须由系统迁移过程正确处理，不能手工复制 PGDATA 或相关 WAL 替代此步骤。

## 5. 缩容检查和当前限制

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  remove-node --host worker5.example --port 5436 --check
```

该命令逐项报告目标节点、分片引用、Citus placement、Raft 成员引用、各节点可达性和未完成事务等检查结果，还检查目标本地 Raft 数据组、分片身份、回放槽、follower 映射、数据组硬状态及未完成管理操作，不主动删除节点。当前 `remove_node_check` 源码通过远程查询注册表和事务计数，没有像加入预检那样直接调用 `pg_raft_group_status()`；但不能因此保证连接及各节点服务不存在其他副作用或恢复行为。即使已迁走所有副本，检查仍会报告控制组在线删除成员协议未实现。当前 `remove-node` 会明确拒绝实际删除；原固定拓扑演示脚本的删除入口也已禁用。需要先实现并验证控制组成员删除、持久化和故障恢复协议，才能提供真正的在线缩容；不要用直接删除 Citus 节点或手动修改 peers 代替。

## 6. 常见报错

| 报错或现象 | 检查方向 |
| --- | --- |
| 连接拒绝、超时、主机名无法解析 | 实例是否启动、监听地址、端口、防火墙、节点间 DNS；超时后还要检查是否已发生部分远程操作。 |
| `pg_hba.conf` 或密码认证失败 | 允许正确来源地址、确认用户密码与 `PGPASSFILE`；还要检查服务进程发起的节点间连接。 |
| 扩展或首分片 SQL 对象缺失 | 部署相同构建的库及配套事务 SQL，在所需数据库安装扩展；核对 Citus 补丁。 |
| 版本不一致 | 统一 PostgreSQL 和扩展版本，并另外确认二进制及项目补丁一致。 |
| 节点号、主机端口组合或 peers 冲突 | 检查 `partdist.node_map`、Citus 节点和所有节点的 peers；按固定顺序尾部追加。同一主机不可重复使用端口。 |
| 初始化目录已存在 | 同一请求仅在完成标记、配置文件哈希及本机运行身份全部吻合时返回 `already_prepared`；其他情况保留目录并检查现场，不要删除不明数据。 |
| 控制组登记删除结果未知 | `partdist.partition_map_unregister()` 的每个删除批次先持久登记提案意图；答复丢失且索引未知时会暂停，不自动重发。检查 `partdist.control_proposal_intent`、控制日志和每个节点的 `last_applied`/`partition_map`，暂不能把本地行缺席当作完成证明。 |
| 节点身份与组历史初始化失败 | 尚未发起启动时保留目录及错误；核对 system identifier、节点号、存储错误及安装完整性，不重跑 initdb 覆盖该目录。 |
| `node history is missing, damaged, or belongs to another node` | 已有 PGDATA 不自动采用；保留历史、anchor、hardstate 和日志，核对原身份。旧版导入与受控重新加入尚未实现。 |
| `fsync must be enabled` | 共识参与必须开启 fsync；关闭它不能作为测试通过或线上提速办法。 |
| 控制组缩容不支持 | 当前实际删除被阻断；先完成控制组成员删除及恢复机制后才能进行。 |

退出码 0 表示该命令步骤成功，非 0 表示错误或缩容检查未通过。具体 PostgreSQL 报错也会保留，实际排障需要结合每个节点的服务日志。

## 2026-11-03 恢复诊断补充（r30）

以下查询由管理机连接目标worker执行，使用与该节点匹配的扩展对象。它们不是迁移、清理授权；副本尚未投票时显示ACTIVE，也不表示已经成为共识成员。用真实group ID替换示例值：

```sh
/opt/shardpg/bin/psql -X -h worker5.example -p 5436 -U postgres -d postgres \
  -c 'SELECT partdist.pg_raft_local_incarnation_status(102010);' \
  -c 'SELECT partdist.pg_raft_group_lifetime_status(102010);'
```

身份查询会验证完整本地历史、见证和文件身份，并执行必要的文件/目录同步；它不是完全无副作用的文件读取。55P03表示身份锁争用，可保留原操作UUID稍后重试。58030表示读取、写入或同步等I/O失败：检查服务日志、目录权限、文件系统状态及可靠同步能力，保留文件和操作记录，修复原因后校验历史；已被围栏的进程需正常重启后重新核验。XX001表示身份/校验或历史对应关系损坏，不能通过创建空文件、清空seen或换group ID恢复。仅有完整匹配备份时，才可按离线单组件恢复工具的约束操作。

`pg_raft_group_lifetime_status`的holders表示活跃后端对数据组槽的持有，SQL顶层事务结束后释放；子事务回滚仍保留外层保护。holders=0只说明当前没有该类在途上下文，不能证明事务已收尾、配置已移除、目标可恢复或源数据可删除。`retirement_supported=false`时仍不允许清理。

已验证：独立初始化的空physical placement、同一准备操作重试、见证同步失败后续做、正常重启、顶层/子事务及PREPARED资源释放、FATAL和SIGKILL后的上下文清理。尚未验收：带业务数据的迁移、目标已有业务分片的保留、完整成员切换、退休清理及缩容故障续做。完整PGDATA旧快照回滚和复制PGDATA冒充原节点仍属本轮明确暂缓范围。不能将这些局部恢复测试等同于扩缩容全链路或生产部署通过。

控制组任期屏障补充（r32，仍不是成员加入命令）：后台在换主后自动补齐本任期提交，管理员通常不需要手动调用。诊断时连接**当前控制组leader的postgres数据库**，用psql先查询当前任期，再以独立自动提交语句调用：

```sql
SELECT state, current_term, commit_index, last_applied
FROM partdist.pg_raft_group_status() WHERE group_id=0;
SELECT current_term AS barrier_term
FROM partdist.pg_raft_group_status() WHERE group_id=0 \gset
SELECT partdist.pg_raft_control_term_barrier(:'barrier_term'::bigint);
```

正数是已提交记录位置；0表示本次没有确认预期任期（换主、目标不是leader、恢复/持久化失败等），不能当作回滚或未写入。重新查状态后重试；同一任期已存在的提交/未确认尾部会复用。正数不能替代新鲜多数派连通性检查、目标追平、成员切换或迁移恢复证明。API不授予投票权，不允许在显式BEGIN中执行，也不改变VACU业务协议。完整扩缩容能力尚未开放，本接口不能绕过相应门禁。
