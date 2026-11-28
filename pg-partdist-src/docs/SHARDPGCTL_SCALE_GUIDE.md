# shardpgctl 扩缩容操作指南

**这套流程适用于使用同版配套构建的新集群。** 每个实例需要本机独立的 PG WAL 归档和足够的 WAL 保留空间。下列命令中的主机、端口、节点号及目录须替换为现场值。部署前请核对文末的数据组快照、前缀传输上限及成员接纳条件。

新机的操作顺序是 `install-node → prepare-node → add-node --check → add-node → prepare-replica → 目标正常重启 → prepare-replica 原请求续做 → switch-replica → cleanup-replica → remove-node`。增加节点后按业务需要迁移副本。

| 操作 | 命令执行位置 | 数据库连接与成功依据 |
|---|---|---|
| 安装配套软件 | 新机器，以 root 或 sudo 执行 | 从集群对应的发布包在本机安装，输出 `installed` 或 `already_installed` |
| 准备新目录、目标正常停启 | 目标实例所在机器，以数据库操作系统用户执行 | 初始化命令连接协调者获取身份；完成本地准备不代表取得投票权 |
| 预检、加入、迁移各阶段、缩容 | 能访问集群的管理机 | `--coordinator-host/--coordinator-port` 指向 Citus 协调节点；工具解析实际 Raft leader |
| 原请求重试与状态检查 | 同一管理入口 | 保留原端点、身份、operation_key 和请求 UUID；超时不能解释成未执行 |
| 业务提交、回滚、数据核对 | 业务客户端 | 保持 VACU；业务返回值、未决事务、持久日志与物理恢复证明分别核对 |

<details>
<summary>此前版本的验收记录和失败证据</summary>

已有真实隔离证据包括控制组learner/JOINT/FINAL、非空分片迁移到已承载其他分片的目标、源清理、节点缩容和部分未知结果续做。当前原写事务147459提交与原回滚151554的结果均已核实；r360在120000ms PREPARE配置下通过了原回滚后的真实业务读校验、两组三副本恢复证明、正式路由同步和五节点未决项归零。r343已通过目标47正常重启后的身份、分片清单、配置检查点、恢复证明和真实业务数据核对。原51→47的两个数据组均已完成最终成员[3,47]、路由、源关系删除、退休回执及相同请求重试，目标原数据保持一致。源51正常停启后两组原物理文件名全部消失，排空检查idle=true、blockers=[]；此前脚本要求文件名在checkpoint前立即消失的断言失败仍保留。r405已完成原remove-node续做：控制组[1,2,3,47]，节点51退休，四存活节点Citus/地址/路由无51引用，未决项为0。本次正常管理流程在上述隔离配置下跑通，过程包含同请求重试；按用户要求在此停止，缩容后的新增VACU提交/回滚没有执行。直接精确决议辅助查询在内部5秒预算内仍发生过超时，安全返回未知，单独保留为未通过项。**正常管理流程通过不等于全部故障安全或部署验收通过。** 逐轮命令和首次失败见[修复记录](VACU_REPAIR_20261103.md)。

2026-11-09 补充：节点51缩容后，新事务155652的 COMMIT 返回成功，但首次读取因决议查询超时返回40001。确认原决议为 COMMIT/CTS4400024并等待后台收尾后，r419不重复原写入，重新读取、执行新事务回滚及核验数据均通过。首次失败证据保留；本次结果不能理解为立即读取一定成功。改善该延迟的源码优化已通过组件测试，但尚未在真实数据库验证。具体记录见[修复记录](VACU_REPAIR_20261103.md)。

更正隔离说明：此前r359曾写入容器内 `/work/pg-install`，后发现它被正在运行的测试节点48共用；其旧库映射仍在，但实际后果尚无法判断。后续测试必须使用独立安装副本，不覆盖原目录。当前工作交接见[接手记录](../../validation/HANDOFF_ACTIVE.md)。

**超时配置边界：** 默认`shardpg.prepare_timeout_ms=30000`下已发生上述真实失败，证据保留。后续专用五节点夹具单独使用`120000`进行验收，`coordinate_timeout_ms`及共识确认要求保持原值；较长预算下的结果不代表默认配置通过。目前仍不满足部署条件。

成员配置检查点与完整状态快照用途不同。已追平的控制组成员可以暂存并激活自己核验的控制快照，从已截断的控制前缀恢复。数据组在前缀已删除后的完整物理快照重建仍缺少验收。旧 PGDATA 的原地升级已排除在本轮支持范围外。禁止给历史目录补造空身份或混跑旧二进制。历史 CONFIG、未应用日志或恢复失败必须按原记录处理，不能快进游标。整套 PGDATA 回滚和复制 PGDATA 冒充原节点属于本轮明确暂缓的边界。

</details>

## 在空机器安装 ShardPG

构建机从已验收的完整安装目录制作发布包。使用与目标机相同的发行版、发行版本和 CPU 架构。以下命令已在 Ubuntu 22.04 amd64 验证。构建机需要 Bash、dpkg-dev 和 binutils。

```sh
mkdir -p release
bash pg-partdist-src/scripts/package_node_runtime.sh /path/to/qualified/pg-install release/shardpg-runtime.deb
cp pg-partdist-src/tools/shardpgctl/shardpgctl release/
```

将 `release/shardpgctl` 和 `release/shardpg-runtime.deb` 送到目标机，从对应发布记录取得打包命令输出的 SHA-256。目标机只需基本系统、APT 和 dpkg，可以从配置的软件源取得缺少的依赖。随包的启动脚本可在尚无 Python 的机器执行。

```sh
sudo ./shardpgctl install-node --package ./shardpg-runtime.deb --sha256 "$RELEASE_SHA256"
```

APT 会安装 Python 和该构建所用的系统动态库。配套 PostgreSQL、Citus、pg_partdist、pg_raft、初始化工具和管理命令安装到 `/opt/shardpg`，管理入口为 `/usr/bin/shardpgctl`。包会按需创建 `postgres` 系统账户和可存放新节点的父目录 `/var/lib/shardpg`。此时可以运行 `/opt/shardpg/bin/pg_config --version`。同一发布包重复执行会核对已安装内容。遇到其他已安装版本或已占用的安装路径，命令报错并保留现场。

随后以 `postgres` 系统用户执行下文的 `prepare-node`，可将 `--data-dir` 设为 `/var/lib/shardpg/node5`。配套安装的 CLI 可自动找到同版 `psql` 和 `--pg-bin`。启动前为该用户配置权限为 0600 的 `PGPASSFILE`，包含其他集群节点和服务自检使用的 `127.0.0.1:<新节点端口>`。网络和各实例的 WAL 归档按集群配置提供。管理机随后执行 `add-node --check` 和 `add-node`。

## 1. 准备

1. 在所有节点部署相同构建的 PostgreSQL、Citus、pg_partdist、pg_raft，以及项目要求的内核和 Citus 补丁。扩展版本字符串一致不能证明二进制或补丁一致，应另行核对构建产物；`scripts/check_pg_install_patched.sh` 检查所需 Citus 动态符号，`partdist.dtx_router_hooks_ready()` 检查启动时首分片钩子是否绑定。
2. 使用已有节点集群，确保协调者、全部现有节点和 TSO 正常，节点之间网络与认证可用。所有节点需要加载 `citus,pg_partdist,pg_raft`，启用 `pg_raft.raft_enabled`、首分片协议，设置可用的 `pg_partdist.tso_conninfo`，并为预备事务及后台工作进程留足容量。目标机上的 PostgreSQL 进程也需要能认证连接 TSO 和其他节点。
3. 本实现的地址簿与投票配置已经分离。启动地址与已提交ADDRESS记录合并到共享的固定槽位；槽位在同一共享内存生命周期内只追加、不重排或回收，不能用逐节点修改peers授予投票权。最多 32 个地址（包括协调者）。当前 VACU 管理入口支持唯一的节点号 1～32767。准备与加节点按节点号和主机端口组合识别，允许不同主机重用端口。五参数 `move_replica(shard, from_host, from_port, to_host, to_port)` 与对应预检已按完整地址定位。旧三参数接口仅在源、目标端口分别唯一时可用；有歧义时明确拒绝。主机地址使用各节点都能解析的 IPv4 地址或主机名，当前不支持 IPv6 peers 格式。
4. 发布包已包含节点管理工具及配套 `psql`。单独部署管理机客户端时，需要 Python 3.10 或以上版本及兼容的 `psql`。从源码部署可在扩展目录使用与集群一致的 `pg_config`。

   ```sh
   cd /path/to/shardpg/pg-partdist-src
   make PG_CONFIG=/opt/shardpg/bin/pg_config
   make PG_CONFIG=/opt/shardpg/bin/pg_config install
   ```

   `shardpgctl` 与 `shardpgctl.py` 随 PGXS 安装到 PostgreSQL 的 `bin` 目录。新建实例由 `prepare-node` 使用同一构建的完整安装 SQL 创建扩展；实际新数据库的 `CREATE EXTENSION citus; CREATE EXTENSION pg_partdist; CREATE EXTENSION pg_raft;` 已在 r128 通过。安装库文件不等于升级已有数据库，也不转换旧身份或日志格式。

   **已有数据库尚无已验收的通用升级命令。** 只执行 `membership_capability.sql` 和 `scale_operations.sql` 已不足以安装当前全部管理接口；不要照旧教程把这两个脚本当作完整升级。隔离测试安装的是匹配二进制和全部相关模块，逐节点校验原身份、提交前缀和恢复结果。本版不授权用于现有生产数据目录，旧目录的可验证升级和受控重新加入仍需完成。

使用 `.pgpass` 或 `PGPASSFILE` 管理数据库连接密码，并按 libpq 要求限制文件权限。配置必须覆盖管理工具的连接，也必须覆盖实际发起节点间连接的 PostgreSQL 服务进程；管理机环境变量不会自动传给其他机器上的服务。`prepare-node` 使用 SCRAM，协调者 postgres 角色必须具有可用的 SCRAM 密码验证信息，且新节点初始密码及服务进程凭据必须与角色同步后的认证匹配。工具只检查验证信息类型，不读取或输出验证信息。各节点的 SSL、证书及 `citus.node_conninfo` 也需兼容；工具会检查双向连接，不会自行降低 TLS 要求。

### 全新集群的首次业务数据库绑定

完成初始节点证书、地址登记和 Citus 元数据登记后，首次执行 `CREATE TABLE ... SHARD KEY` 前，还需要建立受管数据库绑定。为业务库保存一个共同数据库 UUID，并为每个初始节点分别保存一个绑定请求 UUID。后台恢复进程会用这些记录核对数据库和本地节点身份。

在管理机连接当前控制组 leader 的 `postgres` 数据库，以独立的自动提交语句为每个节点提交绑定。以下 psql 变量需设置为已保存的数据库 UUID、目标节点号和该节点的原请求 UUID。

```sql
SELECT partdist.pg_raft_control_bind_database(
    :node_id, :'database_uuid'::uuid, :'bind_request'::uuid);
```

返回的 `state` 应为 `control_committed`。然后连接对应目标节点的 `postgres` 数据库，以同一个请求安装并核对本地绑定。

```sql
SELECT partdist.install_managed_database_binding(:'bind_request'::uuid);
SELECT partdist.pg_raft_recovery_database_binding();
SELECT partdist.node_recovery_ready(), partdist.demux_is_ready();
```

两项就绪检查都为真后，在协调数据库执行建表。若建表返回 `awaiting replica onboarding` 和操作 UUID，保留已建的空分片及原操作 UUID，继续执行 `shardpg.resume_table_onboarding`，待副本就绪后执行 `shardpg.activate_table`。从 `partdist.shardpg_onboarding_status` 确认状态为 `active` 后再写业务数据。网络断开或 leader 改选时，核对原绑定或接纳请求后使用相同 UUID 续做。

## 2. 初始化新节点

首次准备在本机持久化初始化标记后，由 PostgreSQL 服务进程通过 TCP 回连本机，核对实际凭据、节点号及端口。若报 `password_missing` 等错误，保留运行中的实例及 PGDATA，修正服务凭据后以原参数重试 `prepare-node`。重试会重新核验本机身份、配置及服务自连接，成功时返回 `already_prepared`。

以下在目标节点机器上，以将运行 PostgreSQL 的操作系统用户执行。此步骤创建全新数据库目录、启动实例、安装扩展并初始化本地地址簿；**它不使目标成为投票成员，也不注册 Citus 节点。** 不会覆盖任何已经存在的目录，即使目录为空也会拒绝。初始化中途失败可能留下目录或进程，不会自动删除；先检查报错和目录下 `shardpgctl.log`，确认状态再处理。

初始化先从协调节点读取并校验规范格式的集群 UUID 及不可变的初始投票成员清单；`pg_raft_initdb --cluster-uuid --bootstrap-voters` 独占创建目录并同步父目录，然后运行 initdb、读取 system identifier、建立绑定集群 UUID、初始投票成员和 node ID 的节点历史，最后由 `shardpgctl` 写入配置、启动并安装扩展。`pg_raft_initdb`、`pg_raft_init_history` 和 `pg_controldata` 必须与安装产物一起存在；历史创建失败时不会发起启动，并保留现场和具体错误。首次初始化包装器只供建立全新实例，不授予成员资格；`add-node` 的成员能力门禁仍必须通过。已有分片的数据目录不可用该工具“补初始化”。

```sh
export PGPASSFILE=/secure/cluster.pgpass
shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 \
  --user postgres \
  prepare-node --host worker5.example --port 5436 --node-id 5 --node-name edge5 \
  --data-dir /var/lib/shardpg/node5 \
  --password-file /secure/new-node-password \
  --allow-cidr 10.0.0.0/24 --tso-host master.example --tso-port 5432
```

新目录会从协调管理入口继承`pg_raft.election_timeout_ms`、`pg_raft.heartbeat_ms`、`shardpg.prepare_timeout_ms`和`shardpg.coordinate_timeout_ms`的实际数值，写入配置和准备完成标记。重复准备仅核对原记录及运行值，不会追随管理入口后来修改的参数而重写PGDATA；运行值与记录不符时会指出`protocol_timeouts`差异。旧版本完成标记没有这项字段，工具保留旧标记原有的只读校验，不声称旧实例已继承配置。新准备不会更改已有节点的超时、票数或持久化要求。

`--host` 是其他节点访问新节点的地址，`--allow-cidr` 可重复指定，仅应允许实际需要访问的网段；还要按实际部署配置双向网络、服务进程的凭据和其他节点的 `pg_hba.conf`。密码文件只包含新实例 postgres 用户密码，不要将密码直接写入命令行或日志。`--tso-host/--tso-port` 指向实际 TSO，未必一定是示例中的协调者。`--max-prepared-transactions`、`--max-worker-processes`、`--max-groups` 可按容量调整。工具在初始化前检查目标目录父文件系统至少有 256 MiB 和 1024 个可用 inode；该下限仅用于避免显而易见的初始化失败，不表示容量足以容纳待迁移的业务分片。`prepare-node` 不会验证全部二进制兼容性，也不能代替服务启动后的网络与认证检查。

目标机器已有其他数据库实例或其他分片并不要求清空整个机器；首次 `prepare-node` 的数据目录必须尚不存在。准备完成后，工具在该目录写入不含密码的 `.shardpgctl_prepare.json` 完成标记。用完全相同参数重复执行时，它读取标记，连接本机实例，核对 PGDATA 路径、节点号、地址、名称、集群 UUID、初始投票成员、扩展版本、配置及本地节点登记；全部吻合才输出 `already_prepared`，不重新 initdb、不改写目录。目录存在但缺少或损坏标记、实例不可访问、认证失败，或者任何身份和配置不一致时，命令保留目录并报错。重复检查需要能使用 `--password-file` 中的当前 postgres 密码连接本机实例。若要加入其他方式准备的 PostgreSQL 实例，须先自行核实其配置与历史；本命令不会将它认领为已完成的准备。已经承载业务数据的实例未经完整兼容性及安全验证，不应直接作为扩容目标。

隔离 v8 测试的首次 node48 准备在扩展安装时因新装 SQL 注释截断而失败，原 PGDATA 和日志保留在 `/work/scale-e2e-v8/evidence/prepare-node48-first-r1.log`。修复后使用全新 node49 验证首次准备、相同请求返回 `already_prepared`、不同显示名被拒绝且完成标记未变化；记录在同目录的 `prepare-node49-{first,repeat,mismatch}-r1.log`。node49 的完整升级 SQL 也通过 `ON_ERROR_STOP=1`，记录在 `move-endpoint-upgrade-node49-r1.log`。这些结果只验证本地准备与 SQL 安装，不代表节点已加入投票组或副本迁移可执行。

`--node-name` 是可选的显示名，示例 `edge5` 与 Raft 节点号 5、连接地址 `worker5.example` 是三个独立字段。显示名须以 ASCII 字母开头，长度 1～63，可含数字、点、下划线及连字符。准备阶段仅校验名字；真正的名字登记由后续 `add-node --node-name` 通过控制组日志传播。未指定时，旧节点保留 `master`/`worker<节点号-1>` 的兼容显示名。

## 3. 预检和加入

管理工具按本次读取的持久控制组配置检查各节点，每轮最多同时打开三个管理连接。核对各成员、SQL 接口及双向 Citus 连接后，工具再次读取多数派应答所对应的 Leader 身份、任期和配置。期间发生切主或成员变更时，使用原参数重新预检。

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

预检检查连接、规范且一致的集群 UUID 与初始投票成员清单、节点身份、版本、扩展与 SQL 对象、首分片钩子、原生 prepared/VACU pending 事务实际计数、Raft 实际运行及本地预留组数与 `pg_raft.max_groups`、节点号及主机端口组合冲突、现有节点可达性和 peers，并检查当时是否观察到唯一的控制组 Leader 和多数派应答。同一端口可用于不同主机；迁移预检可以用五参数接口精确识别源、目标，旧三参数接口在所选端口有歧义时拒绝。v8 的真实 PostgreSQL 单用户测试覆盖了不同主机端口复用、目标 Citus 地址精确匹配和迁移安全门禁，证据为 `/work/scale-e2e-v8/evidence/move-endpoint-singleuser-r1/result.log`；它不证明实际副本迁移成功。直接调用 `shardpg.add_node` 的 SQL 路径也会在变更前比对协调者和目标的不可变集群 UUID 与初始投票清单。CLI首次加入要求目标至少有一个空余 Raft 组槽位；已完成的同参数加入重试不额外占槽。`SELECT partdist.node_group_capacity();` 返回实际组列表、已占及预留数量、上限与余量，独立接纳的组也计入；退休且释放槽位的历史不重复占槽。迁移按目标尚未预留的新组计算增量，相同准备请求不会重复计数；尚未完整加入的目标还必须通过组 0 成员变更能力与真实身份、追平、配置验证。Leader、多数派和槽位余量只是执行时的瞬时观察，不能保证后续不会发生故障或磁盘足以承载业务分片。预检也不能证明二进制补丁完全一致。增加节点不会自动把既有分片或副本迁过去。

预检还核对已加载 `pg_raft`、`pg_partdist` 的复制协议接口及当前后端钩子，检查 PostgreSQL 0018 预创建钩子、Citus 0005 任务钩子和可信 worker provider 的符号、版本与实际绑定。输出会指出缺失字段和节点；接口版本一致不证明二进制文件逐字节一致，也不证明某次创建请求已获得授权。原生不可变表结构路径使用已绑定的 Citus 消费者并按次核验建表授权。通用 worker provider 在此配置中报告版本 0。扩容预检分别显示原生协议和通用 provider 的版本。升级已有安装时应在每个节点安装匹配二进制和对应的 `pg_raft/sql/replication_protocol.sql`、`pg_partdist/sql/parwal_foreign_verification.sql`、`pg_partdist/sql/onboarding_prepare.sql`，并遵循受控升级流程；这些 SQL 文件不构成历史数据安全升级证明。

管理入口还会用 Citus 自身的角色接口核对协调者身份。目标已出现在 `node_map`、Citus 和 `peers` 中，只说明地址与 SQL 登记可见，不证明控制组成员切换和节点身份已提交；此时重复 `add-node` 或 `add-node --check` 会返回未验证状态，不再调用旧入簇 SQL。迁移预检为空、重复、无效，或声称全部通过但缺少必要的分片和事务检查项时，也会拒绝继续。隔离 v8 中不存在的分片返回 `bucket` 未通过及退出码 1，证据为 `/work/scale-e2e-v8/evidence/move-missing-shard-check-cli-r3.json`。

当前实现对控制历史、learner 和最终成员配置的追赶分别设置等待窗口；单次远程查询本身可能超过窗口，因此它们不是严格的墙钟上限。客户端 `--timeout` 默认 300 秒；对 `add-node` 而言，首次服务端调用、自动续做及中间重验共享该等待预算，初始预检和成功后的命名操作分别计时。初始预检若确认 Leader 存在但当次未观察到多数派应答，工具可在最多 60 秒及 `--timeout` 的较短预算内重新核验身份和配置，预算耗尽则停止。服务端明确报告可续做的指定阶段、返回的原操作键与目标持久身份一致时，工具会重新核验身份及集群状态，再在预算内使用原请求续做。如果复核时观察到 Leader 仍在但未观察到多数派应答，工具会在预算内有限次重新核验全部身份和状态；其他错误仍立即停止。结果未知、连接中断或诊断格式不明确时不会自动重发。为避免误判，严格解析无法识别的多行或本地化错误会保守停止，按提示核查后手动续做。历史较长时先按实际环境设置足够的 `--timeout`；客户端超时不能证明远程操作未完成。FINAL 配置提交后，新的 `add_node` 实现会等待目标应用相同配置，然后仍由 `sync_node_metadata` 独立核验；直接调用后者时仍可能因目标尚未追平而返回错误。隔离测试曾观察到实际追赶暂停及原键复核，但当时多数派观测失败、续做未发出；此后新增的有限重验仅通过组件测试，端到端自动续做尚未验证。

隔离集群的进一步验收中，新节点追平控制历史耗时较长；追平后身份激活仍因当前任期内的固定前缀确认未完成而暂停。另发现退休节点的旧状态记录在回放时可能生成与持久身份冲突的默认地址。两者是否存在直接因果尚未证实。当前扩容预检会逐节点对比本地地址投影和已提交身份，发现明确冲突时报告节点及地址；采样不是原子快照，也不修复投影。不同节点号的本地映射占用了已提交活跃身份的端点时，现有后台恢复无法收敛，预检会报告；如果对应身份仍是 staging，则说明激活后可能受到影响。遇到此类冲突应保留原节点身份、管理操作键和日志，不得仅因目标日志位置追平就视为加入完成，也不得手动覆盖冲突地址；相关缺陷和恢复流程尚未完全验证。

当前 Raft 源码还对固定前缀确认使用严格的回复解析，并区分部分连接、回复及任期失败阶段；只有当前任期且标志为 `1` 的有效回复才会继续后续身份和配置检查。新解析和诊断已通过组件测试与私有对象编译，尚未在真实多节点运行，不改变其他 Raft RPC 的解析行为，也不能代替持久日志和故障恢复验证。

**这些预检不是严格的只读操作。** `add-node --check`、`check-node`，以及 `prepare-node` 中执行到现有节点检查的路径，会查询各节点的 `pg_raft_group_status()`。该函数即使只筛选控制组，也会先遍历并可能恢复该节点所有已知的 Raft 组；恢复可能创建或同步 `seen` 标记和硬状态文件、调整恢复位置，发现损坏时还可能将组置为错误状态并撤销其 Leader 身份。因此，即使能力门禁随后拒绝本次扩容，不能据此推断各节点文件或内存状态完全未变化。预检不会主动修改 `pg_raft.peers` 或发起成员变更；请先保留有关文件和服务日志，在维护窗口评估这些恢复可能带来的影响。

加入涉及多台机器上的独立操作，失败或超时不等于所有更改均回滚。应保留完整错误、检查各节点 `pg_raft.peers`、`partdist.node_map`、Citus 节点和服务日志；排除报错后，在实际状态符合提示的可续做状态时使用相同参数重试，不能盲目更换节点号或直接删除元数据。

`--node-name` 要在实际 `add-node` 调用中与预检使用同一值；名字登记在节点入簇及 Citus 登记核验之后执行。若名字登记回复丢失，先检查各节点 `partdist.node_map.display_name`，再用相同参数续做。名字不改变 Raft 投票身份或 Citus 连接地址。 名称重试会核验独立Raft日志中的原命令，不能仅凭某节点已显示该名称判断完成。需要单独改名时，从管理机连接协调者，以管理员执行 `SELECT * FROM shardpg.set_node_name('worker5.example',5436,'edge5-new');`；每次真正改名保存独立请求，改回旧名也不会误认作早先的操作。待完成请求会保留其名称占用并阻止节点缩容，应使用原端点、原名称完成后再改名或移除。可查询 `partdist.control_proposal_intent` 的 `operation_key`、`payload`、`journal_index`、`applied` 排障，不要手工补索引、删意图或把NULL索引解释为未提交。该预约取消、已提交后取消和原请求续做路径已在r167/r168隔离集群验证；不代表任意故障组合均已验证。

Citus 节点登记这一固定的纯元数据步骤使用独立管理连接：仅该连接的单个事务关闭首分片协调并使用 Citus 自身的提交方式；业务连接和数据事务保持 VACU 流程。管理连接独立提交，断线或外层调用失败时其结果可能未知，需要检查 Citus 登记后才能续做。直接调用 SQL 的管理员必须是超级用户，并在事务块外单独执行 `SELECT * FROM shardpg.add_node('host', port)`；不能包进其他函数、CTE、聚合或与其他 SQL 组合。固定 Citus 登记在控制成员切换确认后执行，不能用该元数据例外绕过成员协议。

例如，在协调者连接中检查：

```sql
SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id;
SELECT nodename, nodeport, isactive, noderole FROM pg_catalog.pg_dist_node ORDER BY nodeport;
SHOW pg_raft.peers;
```

还需逐节点检查 `SHOW pg_raft.peers`、Raft 控制组状态和服务日志，确认全部收敛后再安排迁移及业务验证。

## 4. 分阶段迁移业务副本

以下命令在管理机执行，数据库连接指向协调节点。`prepare-replica` 支持已承载其他分片的目标实例，只准备本次共置分片；目标已存在同一分片时必须有匹配的原始邀请与身份回执，不能覆盖。

```sh
export PGPASSFILE=/secure/cluster.pgpass
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql --timeout 600 \
  prepare-replica --shard 102013 \
  --from-host worker3.example --from-port 5432 \
  --to-host edge51.example --to-port 5432
```

命令按完整主机和端口定位，允许不同主机使用同一端口。它检查身份、角色、元数据、配置与容量，保存不可变操作键和邀请，再执行非投票加入、定向 FULL/END 基线、ParWAL/RDL 导入、物理回放和当前就绪验证。首次返回 `await_target_restart` 时退出码为 2，表示尚未完成；保留返回的 `operation_key`。若基线仍在进行，会返回 `baseline_pending`，按原参数重试。

接着在**目标实例所在机器**、以数据库操作系统用户、在该实例的维护窗口内正常停启。停启会影响该实例承载的其他分片，不能当作无停顿的在线操作：

```sh
/opt/shardpg/bin/pg_ctl -D /srv/shardpg/edge51 -m fast -w stop
/opt/shardpg/bin/pg_ctl -D /srv/shardpg/edge51 -l /srv/shardpg/edge51/server.log -w start
```

回到管理机重复完全相同的 `prepare-replica` 命令。只有同一节点/组 incarnation、基线、关系文件、ParWAL、RDL、配置与持久回放位置在新 postmaster 下仍匹配，才返回 `learner_ready` 和退出码 0；此时仍没有投票权或源清理许可。然后使用返回的原操作键（下例的值需替换为实际返回值）：

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  switch-replica --operation-key 'move:4:0:49:51'

/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  cleanup-replica --operation-key 'move:4:0:49:51'
```

`switch-replica` 依原 UUID 执行目标提升和源移出的 JOINT/FINAL、必要的 leader 转交、路由核验和业务栅栏释放；返回 `route_committed` 时源存储仍保留。`cleanup-replica` 重新核验保留副本、原移除 FINAL、路由与重启证据，先持久退役源 RLI、排空在途引用和回放，再在同一 PG 事务中删除精确源关系、映射及记录清理回执。返回 `source_draining`/退出码 2 时按原键续做；只有 `complete`/退出码 0 表示本次迁移清理完成。RDL、hardstate、身份历史及归档 ParWAL 保留，不能手工删除来制造“排空”。本次两组业务副本已实际完成这些阶段及同键重试；不表示已验证所有故障。协调节点已保存完整清理回执副本：全部阶段完成后，重复任意原阶段可返回历史 `complete`，不要求连接已退出的源节点；`source_probe_required=false`、`current_target_health_checked=false` 明确表示这不是目标当前健康检查。首个业务分片已经实际验证源离线时的这三种命令重试。尚未清理的源仍必须保留并参与其原请求续做。

换主后若 `cleanup-replica` 返回 `local leader recovery is incomplete`，按错误中的 `group`、`node`、`term` 和 `stage` 查看该数据主节点的日志。Raft 选举、路由发布和本地文件映射交接可能先后完成。目标同时担任该分片主节点时，管理员可直接连接它，在独立的自动提交语句中执行以下核验，将示例分片号替换为实际值。这项检查会逐个联系保留投票成员，适合在诊断恢复时执行。

```sql
SELECT partdist.replica_physical_status(102013, true);
```

查看返回的 `physical_ready` 和 `recovery_proof` 中的 `state`、`current_term`、`verified_commit_index`、`physical_plsn`。投票成员全部通过时，`state` 为 `voting_replicas_verified`。回到管理机，用原操作键和协调节点连接续做清理，直至收到 `complete` 回执。

清理返回完成表示源关系及其SQL映射已删除，原组已退休，清理回执已提交。PostgreSQL可能把永久关系的裸主分叉文件名保留到下一次checkpoint：此时文件必须为零长度、零分配块，并且已无关系目录引用；这用于防止文件号过早复用，不是仍可使用的副本。不要手工删除这些占位文件。正常checkpoint或正常停机checkpoint之后应消失；非零数据文件、额外fork/segment、仍在册的关系或回执不一致都不能按这种情况解释。本次隔离验收已在源正常重启后核对全部文件名消失。

迁移在联合配置期间换主或断线后，从管理机连接原协调节点，先查操作回执，再用准备阶段返回的同一个键续做。例如，沿用上面的示例键和连接参数：

```sh
MOVE_KEY='move:4:0:49:51'
/opt/shardpg/bin/shardpgctl --coordinator-host master.example --coordinator-port 5432 --user postgres --psql /opt/shardpg/bin/psql operation-status --operation-key "$MOVE_KEY"
/opt/shardpg/bin/shardpgctl --coordinator-host master.example --coordinator-port 5432 --user postgres --psql /opt/shardpg/bin/psql switch-replica --operation-key "$MOVE_KEY"
```

`operation-status` 返回协调节点最后保存的管理阶段。续做时，协调节点向当前数据组 leader 核对原变更 UUID、组世代、联合配置索引及本次增加或移除的节点，并检查新旧两组投票成员的协议兼容性。若实际配置属于另一项变更，预检会报错。若最终配置已经提交而目标的提交与应用位置仍在追平，保留两端存储，待目标追平后重复同一个 `switch-replica`。取得 `route_committed` 后再执行上面的清理命令。

以分片 102013 为例，在当前数据组 leader 上执行 `SELECT partdist.pg_raft_membership_status(102013);` 时，`committed_phase` 和 `config_index` 对应已提交配置，`phase` 和 `effective_config_index` 对应当前用于投票的配置。前者为 `stable`、后者为 `joint` 表示 JOINT 已写入但尚未提交。前者为 `joint`、后者为 `stable` 表示 FINAL 已写入但尚未提交。此时可用 `effective_change_id` 查验原请求。在换主后，应重新读取新 leader 的记录，始终用原操作键续做。

若成员请求报告 `durable_uncommitted`，表示原配置已在观察节点的独立日志中持久保存，但尚未确认提交；`final_durable_uncommitted` 表示FINAL同样尚未确认，`joint_committed` 表示还需要完成原FINAL。保留相同operation key及内部UUID重试原阶段。新诊断会给出原配置/FINAL索引与观察到的提交索引，并分别保留请求错误和 `observation_error`（状态查询错误）；检查具体SQLSTATE、leader任期、旧/新投票集、持久复制和连接/锁等待。`not_observed_locally` 或状态查询失败都不能推断原请求没有执行，不要创建新请求或清理源。阶段观察不是投票证明，真正切换仍由Raft原协议验证。


每次失败会注明具体阶段。超时、断线或回复解析失败均保留“结果未知”语义，不能因此创建新邀请、重复初始化或直接清理源。从管理机连接协调者，可用以下只读命令查看原操作的已确认阶段、最近尝试、内部成员请求 UUID、最近20条事件和重启观察：

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  operation-status --operation-key 'move:4:0:49:51'
```

同一命令也接受扩容或缩容返回的原操作键。它要求协调者超级用户权限，但不要求其他成员全部在线或未决事务已经收尾，也不会发起重试、成员变更或清理。返回码0只表示查询成功；`operation.outcome=unknown` 仍是原步骤结果未知。`not_observed`/返回码2表示该协调者没有观察到该键，不能推断远程步骤从未执行，应核对原键及集群入口。`current_consensus_checked=false` 和 `source_cleanup_authorized=false` 表示这些记录不能代替当前Raft配置与副本恢复证明。也可使用SQL查看完整记录：

```sql
SELECT * FROM partdist.scale_operation WHERE operation_key='move:4:0:49:51';
SELECT * FROM partdist.scale_operation_change WHERE operation_key='move:4:0:49:51';
SELECT * FROM partdist.replica_restart_evidence WHERE operation_key='move:4:0:49:51';
```

操作表是管理观察记录，不是投票或清理依据。目标节点上可用单条自动提交语句 `SELECT partdist.replica_physical_status(102013);` 核对当前恢复证明；leader 对照捕获 fileset，follower 对照持久 locmap，本地文件号可以不同，但必须与相同的已提交日志和基线对应。

当前物理基线获取源主表 `AccessExclusiveLock`，等待预算默认 30 秒，持锁至发射事务结束，期间该分片的普通读写和 VACUUM 会等待。默认最多扫描 131072 个 8 KiB 块（约 1 GiB，`pg_partdist.fileset_exclusive_baseline_max_blocks`）；发射与复制的持锁时间不受这 30 秒等锁预算限制。尚未实现持续读写的在线快照协议。原始接纳回执尚未持久完成时，若基线源失去 leader 身份，会保留请求并暂停，需要恢复原来源的合法主权后续做，不能改绑或覆盖部分导入。已有完整原接纳回执时，保留原基线来源和邀请，由当前leader重新证明就绪；这条换主续做路径已在本轮两个真实业务分片上通过。导入接口仍依赖保留的完整日志前缀，受16 MiB/65536条前缀上限约束；物理基线的1 GiB配置上限不等于任意该体量的历史均可迁移。客户端业务始终使用当前 VACU 流程。

### 清理前核对数据组的日志格式

新建数据组在首个投票副本的物理基线通过接纳后，将接纳回执和清理协议格式写入同一份持久日志。后续 learner 通过原邀请导入该格式。启动恢复、提升为投票成员及实际清理各有独立检查。

若已有同版本测试数据组报告 `cleanup protocol is not verified on every voter`，在当前数据组 leader 的管理数据库先查询 `SELECT partdist.pg_raft_membership_status(102008);`，记下 generation、稳定配置的 index、term 和全部投票节点。然后分别连接每个投票节点，使用独立自动提交语句执行下列检查。示例使用 psql 变量，组号按实际情况替换。

```sql
\set gid 102008
SELECT j->>'generation' AS gen, j->>'config_index' AS idx,
       j->>'config_term' AS term, pg_postmaster_start_time() AS boot
FROM partdist.pg_raft_membership_status(:gid) AS j \gset
SELECT partdist.pg_raft_group_cleanup_fence_capability(
    :gid, :gen, :idx, :term, :'boot'::timestamptz, false);
```

核对返回的组、节点身份、配置和启动时间。若所有成员的 `capabilities` 最低位均为 1，可直接回到 leader 作全员核验。若有成员缺少该位，须安排维护窗口，暂停业务写入、DDL 和成员操作，确保所有相关 postmaster 都已使用支持该格式的二进制重新启动，各副本已追平且配置一致。保留上述查得的启动时间，只在缺位的本机连接上用相同参数执行该函数，将最后一个参数改为 `true`。配置、启动身份、历史扫描或持久化检查失败时，先处理报告的原因。最后在当前数据组 leader 单独执行 `SELECT partdist.pg_raft_group_cleanup_fence_voters(102008);`，核对投票成员数。由管理机连接协调节点，以原操作键重试 `cleanup-replica`。源副本删除仍须经过路由、物理恢复和清理栅栏检查。

## 5. 缩容检查和当前限制

若 `remove-node --check` 报告 `unfinished_scale_operations`，先用 `operation-status --operation-key <原键>` 查看具体请求。即使分片都已排空，该节点早先的加入请求也可能停在 `citus_registered`。此时从管理机连接协调节点，用原地址、端口及原先指定的节点名重新执行 `add-node`，确认同一键达到 `complete` 后再作缩容预检。

代码中的新诊断接口 `SELECT partdist.node_retirement_storage_status();` 需连接待缩容 worker，以超级用户执行。它返回 `idle` 及具体 `blockers`，列出活跃组、分片身份、物理表、回放槽、未决事务、清理回执冲突和没有回执解释的历史文件。已退役且有匹配回执的 ParWAL/Raft 历史应保留；它们本身不等于未排空。该清单已在r135真实排空与缩容中核对；`idle=true` 不授予投票成员删除或 Citus 删除权限。

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql \
  remove-node --host worker5.example --port 5436 --check
```

该命令逐项报告目标节点、分片引用、Citus placement、Raft 成员引用、各节点可达性和未完成事务等检查结果，还检查目标本地 Raft 数据组、分片身份、回放槽、follower 映射、数据组硬状态及未完成管理操作，不主动删除节点。当前 `remove_node_check` 源码联合检查实际运行组、分片身份与旧注册表，并报告目标存储清单；这些状态查询可能触发恢复。历史文件只有匹配的独立退役身份、清理回执及不存在的物理关系才可解释，不能仅用文件数量判断排空。r135已通过真实排空、控制JOINT/FINAL、目标应用确认、持久封存、RNI撤销以及所有存活节点的Citus/地址/路由核对。源离线时原CLI请求可以从持久完成记录返回成功。r139节点57的首次CLI移除遇到未知答复，原请求续做已通过；r165再次验证其退休身份、封存及原目录重启。本次51→47迁移、源清理及节点51缩容已在r154/r395/r405完成，控制组、Citus、地址、路由和未决事务核对通过。当前故障矩阵和部署验收尚未完成；按用户要求停止后续故障扩展。不要用删除Citus登记、修改peers或清理历史目录代替完整缩容。

通过全部预检后，管理机使用相同协调者连接发起实际缩容：

```sh
/opt/shardpg/bin/shardpgctl \
  --coordinator-host master.example --coordinator-port 5432 --user postgres \
  --psql /opt/shardpg/bin/psql --connect-timeout 20 --timeout 600 \
  remove-node --host worker5.example --port 5436
```

数据库入口必须连接配置中的Citus协调节点，不能删除该协调节点自身。只有数据组、placement、路由、物理关系和事务均排空的worker可以进入缩容；命令不会替操作员任意挑选迁移目标。目标及所有存活登记节点在首次缩容期间需可达。流程依次确认原移除UUID的FINAL及目标应用位置，封存目标，提交节点身份退休，确认所有存活节点已恢复撤销，再删除Citus和地址投影。FINAL已提交但目标尚未应用时，会有界等待；超时保留原请求并报告阶段，不能据此删源。

成功应返回 `state=complete`、原 `operation_key`/`request_id`、`history_retained=true` 与 `retired_endpoint_sealed=true`。通过协调者检查 `partdist.scale_operation` 中相同 `operation_key` 的原操作，同时在各存活节点核对 `pg_raft_membership_status(0)` 和 `pg_raft_registered_node_identity(node_id)`；目标应不再属于投票集/learner，身份应为 `retired`，Citus、节点映射及路由均无目标引用。目标上用 `partdist.pg_raft_node_retirement_status()` 核对原封存UUID，保留其身份、日志和清理回执。

连接失败或超时后，先恢复报错的连接、控制日志应用或事务收尾，再用同一主机和端口重试；不要换UUID或手动更新阶段。已完成缩容的相同端点重试会核实原持久退休证据，返回 `completed_retry=true` 和 `target_probe_required=false`，目标已正常停机也可查询。没有原完成记录的未知端点不会被当成成功；端点后来属于另一身份时不能复用旧完成结果。

扩缩容的未决事务检查同时覆盖 `pg_prepared_xacts`、`partdist.dtx_pending_count()` 和 `partdist.dtx_coord_tx`。前两者为零不代表协调者已收尾。连接报告问题的节点，以管理员执行以下只读查询定位原事务：

```sql
SELECT dtxid,coord_gsid,phase,created_at FROM partdist.dtx_coord_tx ORDER BY dtxid;
SELECT dtxid,gid,gsids,vote FROM partdist.dtx_coord_branch ORDER BY dtxid,gid;
```

明确否决票会由后台通过原协调组的 Raft ABORT 收尾；缺票、连接失败和未收到提交回复不能当作可删除事务的证据。检查协调组leader、实际异步提交进程、认证及对应节点日志，恢复原因后重复原管理请求。不要手工删除协调登记或把已确认/结果未知的业务写入重新执行。VACU 提交确认后参与者仍可能正在异步收尾；若读取返回40001，应等待恢复后重试整个读取事务，而非重复原写入。

## 6. 常见报错

| 报错或现象 | 检查方向 |
| --- | --- |
| 连接拒绝、超时、主机名无法解析 | 实例是否启动、监听地址、端口、防火墙、节点间 DNS；超时后还要检查是否已发生部分远程操作。 |
| `pg_hba.conf` 或密码认证失败 | 允许正确来源地址、确认用户密码与 `PGPASSFILE`；还要检查服务进程发起的节点间连接。 |
| 扩展或首分片 SQL 对象缺失 | 部署相同构建的库及配套事务 SQL，在所需数据库安装扩展；核对 Citus 补丁。 |
| 版本不一致 | 统一 PostgreSQL 和扩展版本，并另外确认二进制及项目补丁一致。 |
| 节点号、主机端口组合或 peers 冲突 | 检查提交的节点身份/地址账本、`partdist.node_map`与Citus节点；用原add-node请求登记或续做，不直接修改投票成员或要求固定拓扑顺序。同一主机不可重复使用端口。 |
| 初始化目录已存在 | 同一请求仅在完成标记、配置文件哈希及本机运行身份全部吻合时返回 `already_prepared`；其他情况保留目录并检查现场，不要删除不明数据。 |
| 控制组登记删除结果未知 | `partdist.partition_map_unregister()` 的每个删除批次先持久登记提案意图；答复丢失且索引未知时会暂停，不自动重发。检查 `partdist.control_proposal_intent`、控制日志和每个节点的 `last_applied`/`partition_map`，暂不能把本地行缺席当作完成证明。 |
| 节点身份与组历史初始化失败 | 尚未发起启动时保留目录及错误；核对 system identifier、节点号、存储错误及安装完整性，不重跑 initdb 覆盖该目录。 |
| `node history is missing, damaged, or belongs to another node` | 已有 PGDATA 不自动采用；保留历史、anchor、hardstate 和日志，核对原身份。旧版导入与受控重新加入尚未实现。 |
| `fsync must be enabled` | 共识参与必须开启 fsync；关闭它不能作为测试通过或线上提速办法。 |
| `control_group_removal_supported` 未通过 | 核对匹配的C共识能力、真实持久配置和控制Leader；该检查不替代其他排空及身份项，不可改返回值绕过。既有CLI原请求续做证据不覆盖所有缩容故障。 |

退出码 0 表示该命令步骤完成；分阶段副本命令的退出码 2 表示有效但尚未完成的阶段，需要按提示正常停启目标或续做；退出码 1 表示错误或结果未知。参数解析错误也使用退出码 2，应结合输出区分。具体 PostgreSQL 报错也会保留，实际排障需要结合每个节点的服务日志。

**兼容性检查的已知限制（2026-11-09）：** `add-node --check` 比较 PostgreSQL 和扩展版本、必需 SQL 对象及事务钩子，并逐项对比版本化清单中 12 个关键函数的定义摘要和安全属性；它不覆盖其他 SQL 对象，也不能证明节点已加载的动态库与数据库补丁来自相同构建。隔离测试曾出现版本号相同、旧版预检通过，但目标的 `prepared_branch_decision` 与既有节点定义不同的情况；新清单包括该函数及另一项当时发现的差异。安装新节点前仍需通过构建产物、部署清单和相应升级记录核对数据库程序、扩展库、Citus 补丁及配套 SQL；不能仅凭版本号或预检通过认定完全兼容。新版事务 SQL 可能依赖新版 Raft 库提供的函数，不能单独把新版 SQL 装到旧库节点。测试中对旧构建的额外 SQL 对齐步骤和差异证据见 `validation/evidence_legacy_newnode_r462/`、`validation/evidence_legacy_alignment_r467/`；这不是自动升级能力或通用升级教程。

**新节点验收记录（2026-11-09）：** 在专用隔离集群中，非固定名称的节点 `edge64-legacy` 最终通过控制组成员加入、Citus 登记和同参数重复执行；五个相关节点的配置、名称、Citus 记录及未决事务检查一致。首次请求因目标追赶历史控制日志暂停，第二次在成员切换后因目标尚未应用稳定配置暂停，按原操作键续做后成功；目标还需要事先对齐两项旧版 SQL。证据见 `validation/evidence_admission_retry_r471/`、`validation/evidence_admission_final_r480/`、`validation/evidence_node64_join_r483/` 和 `validation/evidence_node64_repeat_r484/`。这证明上述分阶段恢复后的加入，不证明新节点自动安装/补丁匹配，也不证明业务副本已迁移到该节点。此前实际业务副本迁移和节点缩容是同一隔离集群中的另一次分阶段验证；故障矩阵与部署验收仍未完成。

为处理上述第二次暂停，当前源码在最终成员配置提交后等待目标应用配置，再调用既有的元数据独立复核。隔离测试已安装该函数并通过目标已追平时的原请求重复执行；目标先落后、后追平的等待分支尚未通过真实集群验证。节点加入后的两分片 VACU 读取及回滚核对通过，事务最终清零，但两次读取分别耗时约154秒和263秒；决议索引刷新曾在30秒超时，另一次约4秒成功。具体瓶颈未确定，证据见 `validation/evidence_admission_newsql_r491/`、`validation/evidence_postjoin_vacu_r494/` 和 `validation/evidence_dtx_timing_r496/`；不能把功能返回正确当作性能达标。

## 2026-11-03 恢复诊断补充（r30）

以下查询由管理机连接目标worker执行，使用与该节点匹配的扩展对象。它们不是迁移、清理授权；副本尚未投票时显示ACTIVE，也不表示已经成为共识成员。用真实group ID替换示例值：

```sh
/opt/shardpg/bin/psql -X -h worker5.example -p 5436 -U postgres -d postgres \
  -c 'SELECT partdist.pg_raft_local_incarnation_status(102010);' \
  -c 'SELECT partdist.pg_raft_group_lifetime_status(102010);'
```

身份查询会验证完整本地历史、见证和文件身份，并执行必要的文件/目录同步；它不是完全无副作用的文件读取。55P03表示身份锁争用，可保留原操作UUID稍后重试。58030表示读取、写入或同步等I/O失败：检查服务日志、目录权限、文件系统状态及可靠同步能力，保留文件和操作记录，修复原因后校验历史；已被围栏的进程需正常重启后重新核验。XX001表示身份/校验或历史对应关系损坏，不能通过创建空文件、清空seen或换group ID恢复。仅有完整匹配备份时，才可按离线单组件恢复工具的约束操作。

`pg_raft_group_lifetime_status`的holders表示活跃后端对数据组槽的持有，SQL顶层事务结束后释放；子事务回滚仍保留外层保护。holders=0只说明当前没有该类在途上下文，不能证明事务已收尾、配置已移除、目标可恢复或源数据可删除。该生命周期诊断中的旧 `retirement_supported` 字段不是当前清理接口的能力判定；也不能把其返回值改为 true 来授权清理。实际清理由固定接口核实原 FINAL、独立 RLI、存活副本恢复证明、路由和回执。

已验证：独立初始化的空physical placement、同一准备操作重试、见证同步失败后续做、正常重启、顶层/子事务及PREPARED资源释放、FATAL和SIGKILL后的上下文清理。r128 又通过了首个带业务分片的 JOINT/FINAL 替换、物理清理、三处清理回滚点和源离线重试。后续r129～r131已通过目标承载其他业务分片时的第二次迁移、源清理及正常重启；r135/r139 已通过节点级缩容、原 CLI 未知结果续做和正常重启后的身份/配置恢复；完整快照安装及完整故障续做矩阵仍未完成。完整PGDATA旧快照回滚和复制PGDATA冒充原节点仍属本轮明确暂缓范围。不能将这些局部恢复测试等同于扩缩容全链路或生产部署通过。

控制组任期屏障补充（r32，仍不是成员加入命令）：后台在换主后自动补齐本任期提交，管理员通常不需要手动调用。诊断时连接**当前控制组leader的postgres数据库**，用psql先查询当前任期，再以独立自动提交语句调用：

```sql
SELECT state, current_term, commit_index, last_applied
FROM partdist.pg_raft_group_status() WHERE group_id=0;
SELECT current_term AS barrier_term
FROM partdist.pg_raft_group_status() WHERE group_id=0 \gset
SELECT partdist.pg_raft_control_term_barrier(:'barrier_term'::bigint);
```

正数是已提交记录位置；0表示本次没有确认预期任期（换主、目标不是leader、恢复/持久化失败等），不能当作回滚或未写入。重新查状态后重试；同一任期已存在的提交/未确认尾部会复用。正数不能替代新鲜多数派连通性检查、目标追平、成员切换或迁移恢复证明。API不授予投票权，不允许在显式BEGIN中执行，也不改变VACU业务协议。本接口不能代替或绕过扩缩容流程中的身份、追平、成员和存储检查。

## r177 故障验收状态补充

当前验收发现过“客户端COMMIT成功、协调决议CTS正确，但换主恢复发出的终局标记CTS=0”的确定缺陷。原事务114689经修复后已在r180/r186原目录恢复中完成native PREPARE、pending和协调登记收尾，旧错误日志仍保留。随后原业务行读取产生的新只读事务122881/122882再次超时，并发现前一次未确认决议尾部之后重复追加空参与集ABORT，使数据组回放受阻。r195已完成相关修复的构建，正在原目录验证决议重试和只读分支收尾；本轮业务读取、源清理及节点51缩容尚未通过。不能将已有节点加入、双分片接纳和配置重启恢复通过写成这轮全链路通过。目前不满足部署条件。

遇到prepared/pending仍存在时，保留原GID、逻辑dtxid、协调组、原请求key和日志。不要重发业务INSERT、手工COMMIT PREPARED、删除pending文件、修改路由或清理源副本。诊断应分别核验原决议CTS、ParWAL物理身份、已提交Raft描述符和持久回放检查点；单独能读到业务行或SQL决议投影不能作为清理授权。源清理仍由原迁移固定接口在可恢复性、成员与路由均确认后执行。


2026-11-04 本轮续修状态（r195–r205）：r195 恢复检查未在限定时间达到全部数据组稳定并追平，失败证据保留。r200 已接入按原始物理写入者筛选的提交记录读接口，仍校验整个独立日志前缀；生产校验观察到原只读分支逐步完成，但全组验收尚未通过。r205 进一步修正纯终结标记恢复被误记为物理写入、复制超时误产生分叉告警的问题；真实 DATA 的告警条件与正常多数派持久确认保持。r205 已完整构建，正在原五节点目录恢复，不能据此认定新版本完整迁移与缩容通过。已有告警只允许走正式物理核验/恢复，不要删除 `diverged` 文件或手工完成原生 PREPARE。详细证据与未完成项目见 `VACU_REPAIR_20261103.md`。

2026-11-04 续修（r210）：原只读事务 122881/122882 已由正常恢复关闭；五节点停机前 native PREPARE/pending 均为零，旧协调节点仍有两条登记。补齐所有相关标记路径的元数据触达分类，并使原生恢复先验证本机独立日志中的既有终局，缺失时才请求 leader 仲裁。完整构建及三个相关组件检查已通过，正在原目录安装、恢复及原业务验证。此前 r205 的全流程验收因瞬时无 leader 的脚本断言中止，不能写成整个恢复或缩容 PASS。新增 19 份证据已在 `validation/evidence_r205_r209_recovery` 逐项核对 SHA-256；本批完整业务闭环和部署条件仍待验证。


### 旧成员回放停用后的受控续做

以下恢复入口适用于已有可信节点身份、已提交成员配置、完整基线和保留日志的原投票副本。它不重新初始化PGDATA、不截空目标分片、不增加投票权，也不替代迁移完成证明。缺失或损坏的身份、硬状态或基线必须先按明确的恢复诊断处理；不能手工复制同名文件或直接调用裸 `replay_enable` 规避校验。此路径已接入后台自动归队；其完整自动调用链尚在本轮隔离验证中，不能据此宣称可部署。

从管理机连接**该数据组当前leader**（不是固定master），可按原组号和目标节点号续做：

```sql
SELECT partdist.reprovision_demoted(102013, 47);
```

目标端会通过 `pg_raft_group_resume_verified_replay` 独立检查自己的节点/组身份、稳定投票配置、FULL/END基线、已提交Raft描述符与对应ParWAL，以及完整物理镜像后恢复回放。返回 `retry: ... verified replay enabled` 只说明回放开关已确认，需要等待后台追平，再重试同一命令。返回包含 `outcome unknown` 时先观察原副本状态，再续做原请求；不能重新发起业务写入或重做基线。`not_needed` 表示本轮健康检查无需恢复，不单独授权源清理。

在目标节点连接中核对，随后在当前leader上核对全部投票副本：

```sql
-- 目标节点：仍需使用原组号，不猜测各节点不同的本地OID。
SELECT partdist.pg_raft_group_local_recovery_status(102013);
SELECT * FROM partdist.replay_status()
 WHERE shard=partdist.local_partition_for_shard(102013);
-- 当前数据组leader：
SELECT partdist.pg_raft_group_verify_replicas(102013);
```

已有的历史分叉标记仍须通过正式恢复证明归档；开关恢复成功不会自行删除标记。迁移操作仍要通过 `switch-replica`、`cleanup-replica` 的原操作键完成配置、路由、可恢复性和清理收据检查。

## 在已追平的控制组成员上激活快照

控制组 leader 提供快照。接收端必须已经应用到同一边界，且从本机创始证书、独立日志与管理数据库投影重算出的内容完全一致。由管理机分别连接这两个实例的已绑定数据库，以管理员身份执行。每次调用使用独立的自动提交语句。以下示例使用 libpq 服务名和 psycopg2，服务名及认证由操作者配置。

```python
import os
from contextlib import closing
from pathlib import Path
import psycopg2

image_path = Path("control-snapshot.cis")

def scalar(service, statement, args=()):
    with closing(psycopg2.connect(service=service)) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(statement, args)
            return cursor.fetchone()[0]

if not image_path.exists():
    image = bytes(scalar("control_leader",
                         "SELECT partdist.pg_raft_control_state_snapshot()"))
    with open(image_path, "xb", opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
        stream.write(image)
        stream.flush()
        os.fsync(stream.fileno())

image = (psycopg2.Binary(image_path.read_bytes()),)
staged = scalar("control_receiver",
                "SELECT partdist.pg_raft_stage_control_snapshot(%s)", image)
installed = scalar("control_receiver",
                   "SELECT partdist.pg_raft_activate_control_snapshot(%s)", image)
assert installed == staged
print(installed, scalar("control_receiver",
                        "SELECT partdist.pg_raft_membership_status(0)"))
```

保留这次请求的镜像文件。连接中断后，使用原文件和同一接收端重试。对于已暂存的原镜像，暂存可按字节确认回执。对于当前已激活的镜像，激活返回同一索引。若报接收端投影尚未稳定，先查看控制组 leader、提交和应用位置。首次暂存要求双方仍在同一已应用边界；原镜像错过该边界时，需要另存一份新请求的镜像。不要改写原请求文件。接收端已经激活更高索引时，以当前控制组状态和对应镜像核实结果。

激活后，在接收端查询 `partdist.pg_raft_membership_status(0)`。用 `journal_base_index` 和 `journal_base_term` 核对已实际截断的日志边界。单独保存成员配置时，`configuration_snapshot_index` 可大于零，而日志边界仍为零。重启后还应核对成员、提交和应用位置，以及业务分片的路由和数据。这里操作的是组 0。数据分片的堆、索引、事务状态和物理回放进度仍按前文的副本迁移、恢复及清理流程验证。

## 业务节点立即停机后的检查

在隔离测试机上，以每个实例的 PostgreSQL 系统用户执行 `pg_ctl -D "$PGDATA" -m immediate -w stop`。全节点模拟停电时，同时向各个独立实例发出这条命令，等所有命令退出后再启动。沿用原来的 PGDATA、端口、配置和启动选项。PostgreSQL 会在启动日志中记录崩溃恢复的起止 WAL 位置。该试验保留操作系统和磁盘供电。

在管理机上直连每个节点的管理数据库，检查就绪状态、控制组和未决事务。分片成员状态和事务决议应在该分片的各投票节点上查。下面的分片号和事务号使用现场原请求的值。

```sql
SELECT partdist.node_recovery_ready(), partdist.demux_is_ready();
SELECT partdist.pg_raft_membership_status(0);
SELECT partdist.pg_raft_membership_status(102011);
SELECT verdict, commit_ts FROM partdist.dtx_peek(102011, 20481);
SELECT gid, prepared FROM pg_prepared_xacts ORDER BY prepared;
```

已使用的数据节点在整节点恢复核验完成时，将本机 PG WAL 标记、检查点、节点与数据库身份，以及各数据组的世代、Raft 索引、任期和物理 PLSN 同步到 `PGDATA/pg_shard_native_wal_seal`。异常停机后，恢复程序从这个标记读取本机 WAL，按真实文件标识识别分片记录，并与已提交 Raft 日志中由本节点产生的物理记录逐条核对。外来记录按所属任期、成员配置、ParWAL 和本地物理回放进度核对。有决议的事务仍按原事务号收尾。正常提交不触发这次整节点扫描。

新 learner 在原封印之后加入时，恢复还要核对原邀请、首次本地 incarnation、非投票配置，以及定向基线覆盖的完整堆、索引、事务槽和本地重做边界。已有分片按原封印逐组核对。准备或切换返回 `target_recovery_pending` 时，保留同一操作键，检查目标日志，待整节点恢复后重试。再次重启没有完成恢复的节点不会清除这个要求。

两个就绪值都为真后，检查各数据组的成员、已提交及已应用位置，再通过当期主副本读屏障核对业务数据。分片决议存在而节点尚未就绪时，保留原操作键并等待恢复。向管理入口查询原 `operation-status`，按其已确认阶段续做迁移或缩容。对已经返回或结果未知的业务提交，先查原首分片和原事务号。

新准备的节点默认按协调数据库的 `max_wal_size` 设置目标的 `wal_keep_size`，可用 `prepare-node --wal-keep-mb N` 按写入量、两次恢复核验之间的时长和可用磁盘调整。升主需要超过远端页面 LSN 时写入本机 WAL 标记并正常切换 WAL 段，保持记录链连续。切换成员前，目标按各分片持久回放位置与当前本机刷盘位置之间的完整 WAL 段数，检查 WAL 容量和可用磁盘。超出配置预算时，错误会给出本地和目标 LSN、所需段数、段大小及两个 WAL 参数。在目标机补足容量并重载配置后，从协调数据库重试原操作键。这个保留量只覆盖有限的历史。

为每个 PostgreSQL 实例配置独立的 PG WAL 归档。归档程序成功返回前应持久保存完整的 WAL 段和目录入口。可在节点自己的 `postgresql.conf` 中设置 `pg_partdist.native_wal_archive_directory = '/srv/shardpg/node5/wal-archive'`，指向 PostgreSQL 服务用户可读的绝对目录。该配置可重载。归档目录以原 WAL 段名保存完整、未压缩的普通文件。若归档位于对象存储、由其他工具管理或经过压缩，先将同实例、同时间线的原段完整取回至该目录，再让恢复程序使用。各实例的段号可能相同，应按实例隔离并保留现有恢复封印所需的连续 WAL 区间。

崩溃恢复时，本机 `pg_wal` 缺少所需段才读取归档。归档段的系统标识、时间线、段位置和长度必须吻合。恢复仍核对原封印、连续记录及本地写入对应的已提交 Raft 记录。可通过 `DEBUG1` 日志确认具体读取了哪些归档段，也可用节点就绪、分片的提交和应用位置以及实际业务读取核对恢复结果。

若日志报告缺少本机 WAL 标记、校验和错误、无法读取完整 WAL 区间，或分片原始切点不匹配，请保存报错的本机 LSN、组号、原请求号和 PGDATA。恢复被移走的文件只可使用经核对的本节点同一原件。`pg_shard_native_wal_pending` 由恢复程序在完成核对后清除。保留它可以防止故障节点经过一次正常停启便跳过原有的恢复要求。若本机和归档均缺段、存在真实不连续区间或副本身份已变更，需要另外的可信恢复来源。继续保留源副本和恢复证据。

### 数据组快照与发布核验

新集群在每个实例使用匹配的 PostgreSQL、Citus、pg_raft 和 pg_partdist 构建。先核对每个实例的 WAL 保留和独立归档，再接入业务。可以在管理机用 psql 分别连接每个实例的管理数据库，执行以下查询。

```sql
SELECT current_setting('archive_mode') AS archive_mode,
       current_setting('wal_keep_size') AS wal_keep_size,
       current_setting('pg_partdist.native_wal_archive_directory') AS local_archive;
SELECT partdist.dtx_router_hooks_ready(), partdist.worker_create_capabilities();
SELECT partdist.node_recovery_ready(), partdist.demux_is_ready();
```

VACU 业务要求 `dtx_router_hooks_ready()` 为真。路由节点交接原执行连接，首分片协调者发起 PREPARE、收集投票和持久化统一决议。使用原生不可变表结构协议时，worker 创建能力应报告 `native_immutable_schema_profile_version=1` 以及已绑定的 PG、Citus 消费者和身份验证接口。具体关系、文件和写入权限在每次请求上核验。`pg_raft_group_membership_change_supported(0)` 检查控制组分阶段成员变更。数据组通过带请求 UUID 的 learner 接纳、追平、投票成员切换和清理流程变更成员。

数据组可以在原始放置副本的定向物理基线完整提交后建立快照。在协调数据库查出原操作保存的请求 UUID。在数据组当前 leader 的管理数据库，以超级用户、自动提交分别执行以下语句。`group_id` 和 `request_id` 为 psql 变量，应取自同一条恢复记录。

```sql
-- 协调数据库
SELECT operation_id, shard_id, target_node, request_id, stage
FROM partdist.shardpg_onboarding_original_recovery
WHERE shard_id = :'group_id'::bigint;

-- 该数据组的 leader
SELECT partdist.pg_raft_activate_data_snapshot(
    partdist.pg_raft_data_state_snapshot(:'group_id'::bigint, :'request_id'::uuid)
) AS included_index;

-- 在各投票副本分别检查切点、任期、配置和应用位置
SELECT partdist.pg_raft_membership_status(:'group_id'::bigint);
```

返回的切点是完整 FULL 至 END 所对应的末条 Raft 索引。快照保存组身份、成员配置、原恢复请求和重建所需的 ParWAL 及事务历史。传输上限为 16 MiB，切点最多覆盖 65,536 条记录。已安装快照后的日志后缀可继续增长。落后副本在正常追平时接收历史，逐条通过本地持久化和物理检查，再核验相同快照。确认回执丢失后，可用相同内容重试。原始放置副本的物理恢复仍由协调数据库用原 `operation_id` 调用 `shardpg_onboarding_recover_original` 续做。源清理继续遵循 `shardpgctl cleanup-replica` 的路由和可恢复性检查。

验收时记录源与目标的 `journal_base_index`、`journal_base_term`、`journal_commit_index` 和 `last_applied`。目标重新启动后，还要核对物理回放、完整业务行及原事务决议。读取主副本的数据须先确认路由和任期。每个实例异常停止后的本机恢复仍需要本机同一时间线的连续 PG WAL；归档目录和可读段应逐节点验证。


### 发布范围与保留的保护

管理命令从能连接协调数据库的管理机发起。新实例的 PGDATA 准备、归档配置和正常停启在目标机执行。扩容取得控制组投票权后，数据组仍需逐个接纳 learner、核对物理恢复、提交联合及最终配置，然后才能切换路由和清理源关系。若新加入的控制组非投票节点尚未激活，接收端逐条持久化源快照封印验证过的控制日志。其原生日志保留在本机，身份激活与投票资格随后分别核对。

使用 RDL 独立节点对认证能力位（`RDL_CAP_CONTROL_AUTH`）的集群，其新节点前缀握手仍要求单独的认证接纳协议，本次扩缩容验收范围为未启用该能力位的可信管理网络。PostgreSQL 连接认证、实例身份、原请求和成员资格继续逐项核验。强制启用这一能力位的场景需要另行验收。

数据组单步改成员、向 SQL 数组直接指定新组成员、直接清除硬状态和批量重置组均保持禁用。管理员使用本指南的分阶段命令。普通节点读写通过 VACU 首分片协调。未绑定数据库、缺少所需本机 WAL、快照被更改或恢复证明不足时，须先解决报错再依原请求续做。受控新集群验收不覆盖旧库原地升级、整个 PGDATA 回滚、克隆冒用身份及物理断电。
