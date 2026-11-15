# ShardPG 后续工作交接

更新时间：2026-11-13 UTC。本文件是持续更新的交接记录，不能把计划当作测试通过。

## 接手速查

1. 使用 `/home/zhanhao/shardpg-vacu-work` 的 `shardpg-vacu`；先看 `git status --short --branch` 和下方最新状态，不要 reset、clean、换分支或覆盖未跟踪文件。HEAD `e868209`，本次代码和证据目前未提交；此前提交 `3dbcde7`、`e868209` 已交付。
2. 唯一测试容器 `shardpg-complete-repair-20261102`；只操作自己创建的 `/work/scale-e2e-v8` 测试数据，不修改其他容器、宿主网络、其他数据库或共享 `/work/pg-install`。不部署。业务事务保持 VACU 首分片流程。
3. r548 完整源码隔离编译可能仍在运行，会话、结果路径及后续状态见下方权威最新状态；先查实际进程和结果，勿重复建同目录。r543、r547 自建数据库均已停止，证据在 `validation/evidence_status_r545/` 和 `validation/evidence_history_r549/`。
4. 新节点65的**原**加入请求已经发出，结果未知；节点64/65各有退休51的错误 active 映射。不可重复初始化65、创建新操作身份、手改元数据或无凭据清理；从下方原键和原UUID核实真实状态后再续做。源码的新历史判断阻止部分未来重放，不清理现存错行，也未真实安装验证。
5. 目标是完成正常新节点准备、加入、携带已有数据的目标上业务副本迁移、源清理与缩容的**完整真实验收**；现有仅分段通过，持续推进真实问题，保留失败证据和未支持故障边界，不能为通过而关闭门禁或造状态。未达到前不得声称可部署。

## 权威最新状态（优先于下方按时间保留的旧状态）

- 修正 r546 夹具文件类型检查后，`validation/test_status_history_spi_r547.py` 会话34263已结束，结果 `/work/scale-e2e-v8/evidence/status-history-spi-r547/result.json`：9个实际RDL记录与历史身份组合测试通过，`server_started=true`、`server_stopped=true`。它将生产历史判断、SPI和真实持久RDL结合，但 guard 是测试替身，不能当真实 apply 或多节点验收。首次夹具失败与续测证据11个文件已归档至 `validation/evidence_history_r549/` 并逐项SHA校验。
- 为检查当前完整源码可构建性，新建 `validation/build_current_extensions_r548.py` 并启动 Docker exec 会话24199，仅在 `/work/scale-e2e-v8/build-current-extensions-r548` 中复制源码及编译，结果 `/work/scale-e2e-v8/evidence/build-current-extensions-r548/result.json`；不安装、不操作节点，目前尚无结论，不要重复执行。
- r546 组件测试 `validation/test_status_history_spi_r546.py` 会话36235以失败结束；真实RDL夹具已生成，但脚本错误地要求其是目录导致断言失败，错误位于启动PostgreSQL之前，证据 `/work/scale-e2e-v8/evidence/status-history-spi-r546/result.json`。这是夹具错误，不能称产品失败或测试通过；保留现场，在全新编号中修正并续测。该组件测试将真实 PostgreSQL SPI 解析、生产历史身份判定函数和真实 RDL 串接，测试替身只代替 journal guard 打开私有测试日志，并非 Raft 多节点或实际 apply/重启验收。旧64/65现存错误行自动收敛仍未完成。
- `validation/test_control_status_payload_r543.py` 会话30990已结束：12个合法/非法输入及3个错误类型验证通过，`server_started=true`、`server_stopped=true`；仅在 `/work/scale-e2e-v8/control-status-payload-r543` 新建自己的PGDATA，结果 `/work/scale-e2e-v8/evidence/control-status-payload-r543/result.json`。只测真实SQL载荷解析，不是实际Raft apply。`validation/compile_projection_isolation_r544.py` 会话46301已结束：当前源码私有对象编译通过，源码 SHA `bf7e578d7e7ec27046f14928ac4d0e97a1df85103f69a0f96a13cda17022e087`，结果 `/work/scale-e2e-v8/evidence/compile-projection-isolation-r544/result.json`，未链接或安装。两项证据8个文件已归档至 `validation/evidence_status_r545/` 并逐项 SHA 核验；不要重复运行或碰其他PGDATA。
- 2026-11-13 接续：已把历史身份 helper 接入 `raft_consensus.c` 的控制组 `OP_NODE_STATUS` apply：仅当独立 RDL 的已提交精确记录及完整历史前缀证明该时刻节点已退休时跳过旧状态，缺失/损坏的历史不跳过。**接入版仅通过私有对象编译，尚未链接、安装或验证真实集群**。当前不解决已有64/65的错误映射、不解决旧探测跨节点身份复用、不支持前缀已压缩情形；旧 `pg_raft_apply_payload_sql` 直接路径也未接入此判断，历史前缀逐项扫描的性能尚未验证。不得宣称完成扩容或可部署。
- r538/r539 PostgreSQL 子事务组件测试及 r541 独立 RDL 历史身份组件测试通过；两处新建测试 postmaster 均已停止。r540 私有源码对象编译通过，只编译、不链接或安装，且早于上述接入。四项证据已归档并逐项 SHA 校验 `validation/evidence_projection_r542/`。这些不是 Raft 多节点验收；节点64/65的原冲突未修复，上述均未安装或修改运行节点。
- 本续做正在修复日志投影与地址冲突共享事务导致日志 SQL 投影一起回滚：`raft_consensus.c` 增加内部子事务，只识别特定55000地址冲突以记录并重试，其他异常重抛；不修复/删除地址、不改变 RDL 或 apply 光标。独立复审未发现资源恢复阻断问题；但冲突会使整个地址恢复子事务回滚，其他节点地址的本轮恢复也要待冲突解决后重试。独立 PostgreSQL 组件测试 `validation/test_projection_tx_isolation_r538.py` 已通过并停止其自己创建的测试 postmaster，证据 `/work/scale-e2e-v8/evidence/projection-tx-isolation-r538/result.json`，仅测试事务隔离，不是真实 Raft。更严格的错误上下文测试 r539 已启动，代理会话 **9272**、证据 `/work/scale-e2e-v8/evidence/projection-tx-isolation-r539/result.json`；只能启动/停止自己的专用PGDATA。私有完整源码编译尚无结论，不能称真实集群已修复。
- 针对退休状态日志在后续重放产生假地址的缺陷，已在 `raft_node_identity_rdl.c/.h` 新增 `rni_ledger_before_status`，以独立RDL 精确核对状态项 index/term/原载荷，再验证之前完整前缀及退休配置证明，返回该时刻身份账本；历史身份组件测试已通过，现已接入产品 apply 但接入版本未验证，以上方权威状态为准。不能用当前最新身份回看历史、不能静默跳过未知或损坏记录，现有错误行的安全回收也仍未实现。
- 本次续做已新增 `shardpgctl` 对真实固定控制前缀 ACK 失败的具体诊断，并补充 add-node/check-node 版本化12项关键 SQL 定义和安全属性校验，覆盖协调者、真实控制成员和目标；它不证明其他 SQL、运行中库或 ABI 兼容。容器 CLI 106 项组件测试通过，六节点真实只读目录一致及此前 r461 两项历史差异的输入回归证据在 `validation/evidence_sql_contract_catalog_r526/result.json`。固定 ACK 分层诊断保留原错误前缀，仅追加不含远程错误/凭据的分类；私有对象编译 r527 已结束、成功，仅编译未链接/安装，证据 `validation/evidence_ack_diagnostics_r527/result.json`，r526 是旧候选中止记录；组件测试通过但尚无真实节点验证，不能推断 r520 的实际失败原因。最新源码及 SHA 以实际工作树为准，不可据此认为加入成功。
- 本续做的六节点 r526 状态采集已结束：`validation/evidence_observe65_r526/result.json`。六节点采样 term393、leader1、stable voters `[1,2,3,47,64]`、无 learner、config 928/393、commit/applied/last 931；65 staging 非投票，其余5为投票者，VACU on 且 prepared/pending/coord_tx 均0。**新发现：已加入投票节点64也有错误行 `51,node51,5432,active`，与65相同；1/2/3/47无51行。** 65自身有 active 自映射但 Citus无65，其余节点都无65映射或Citus。原键及三个 UUID 未变、操作journal activate outcome unknown、changes=[]；该信息不证明远程动作未执行。各节点为顺序采样而非原子快照，状态/DTX函数可能触发恢复写入。不得据此宣称完整入组，不能手工删除错行。
- `validation/check_node65_check_r527.py` 容器 exec 会话 **46161** 已结束，固定 CLI SHA `392c694243f1f0aef30b21a68dec20cb835f0c22fe661970a8cd1251a62f247d`，`add-node --check` 返回0：12项关键SQL与基础条件检查通过，但 **遗漏了先前已证实的64、65本地退休51错误映射**。这暴露预检的本地 node_map/已提交身份一致性缺口；0不证明65加入或冲突修复。证据 `validation/evidence_check65_cli_r527/` 已归档并核验；只执行check，状态查询可能触发恢复。正在补充该缺口的诊断，不等于实际修复投影。
- 已实现本地地址一致性预检：在扩容/check及原键续做中检查每个实际控制成员、协调者和目标各自的已提交身份账本及本地映射；明确的地址冲突或退休身份被标 active 才报告具体节点与地址，保留 staging、已退休 down/缺失映射等合法中间态，不自动修改数据。早期 r529 的退休 down 端点复用豁免与服务端恢复不一致，**已在 r531/r533 源码移除**，不能照用此前方案。最终版组件测试116项通过，见上方 r533；它不能替代实际投影修复。
- `validation/check_node65_check_r530.py` 容器 exec 会话 **78043** 已结束，固定 CLI SHA `6fe1f9b615e81147933c26f64f6738ecb3124e74d3bce3cac43da7b5284d06e4`；实际只执行一次 `add-node --check`，产品返回1并准确报告64/65的51冲突，诊断验证通过，**不代表加入或投影修复**。证据已脱敏归档校验 `validation/evidence_check65_cli_r530/`；采样可能触发恢复。
- r530 版本后经独立审查发现旧端点复用豁免与服务端 `reconcile_node_address_inventory` 不一致，且不可信 node_map hostname 若是连接串可能被错误信息回显；源码已修订，实际合法的旧行占用活跃端点不再豁免、非法 hostname 不回显。退休投影提示明确区分：只有已提交地址与投影一致时后台才可能自动 down，地址冲突会阻止该更新，无地址时后台跳过。源码 SHA `3c71f95aa7e8622e6ee4fd1666cfc82910db58c333f94159acae5dd9556aee43` 的组件测试 r533 **116项通过**，证据 `validation/evidence_address_inventory_tests_r533/`；真实 CLI check r534 检出冲突，详见下一条。若 staging 同ID有旧端点行，目前后台跳过该阶段，但激活后可能冲突，完整重用流程尚未验证；不可一律误判或说已修复。
- 最终版真实管理预检 `validation/check_node65_check_r534.py` 容器 exec 会话 **93856** 已结束；一次 `add-node --check` 产品返回1，验收脚本成功识别64/65两处实际错行，并准确指出地址不一致阻止后台自动 down。状态函数可能触发恢复写盘，证据 `validation/evidence_check65_cli_r534/` 已归档校验。这证明诊断生效，**不证明节点加入或投影修复**；r533 中退休无地址旧行占用活跃端点是可达路径的构造输入回归，尚非真实集群重放。
- 进一步评估事务性归档/清理：当前管理 advisory lock 是节点本地锁，OP_NODE_STATUS apply 未统一持锁，Raft transition 锁也按节点/组隔离；仅在64/65本地事务加锁无法证明其他节点不并发变更身份、数据组或路由。64/65只读局部 SQL 快照 `validation/evidence_retired51_refs_r527/result.json` 显示两种地址无本地Citus/placement、分片路由及SQL raft_group引用；这不是全局持久成员检查，65 Citus 尚未完成同步，不能证明其他节点状态或未来无引用，不得手动删行。
- 投影受控回收需要以控制 RDL 多数派确认的 cleanup/freeze UUID 约束原节点身份及再加入/迁移，并让各数据组 leader 基于新鲜控制记录验证与回执、核实 durable CONFIG 和路由/Citus 无引用；各节点同事务归档旧行+权威身份/配置依据再 CAS 删除，持久回执、快照和同键重试后才解冻。现有本地 advisory/各组独立 transition 锁不能提供全局串行化；这是待实现的协议设计而非已有能力，不推断具体旧行来源。
- 独立 C 审查发现 `parse_resp2` 对 flag 不限定0/1且容忍尾随文本，旧 `control_nonvoter_caught_up` 的 `if (!flag)` 会把同任期 flag=2或-1 当成 ACK；尚无真实发生证据，但属于实际安全缺口。源码已仅对固定前缀路径增加严格完整解析及只接受1，真实 parser、0/0 fallback 和 ACK deadline 三项组件测试通过；r535 私有对象编译成功，不链接/安装，r536 测试及编译证据 `validation/evidence_fixed_prefix_ack_r537/`，最终 C SHA `0f6b6cd4a636318c2aa2663f1a0e6177fac160c9c54957273b314e83c1ac9c88`。独立复审未发现阻断问题：明确仅此路径 strict、无效值不计ACK、原0/0回退与高任期 step-down 保留；但 libpq/远端为夹具模拟，不能声称解决其他 RPC 解析、真实多节点问题或日志持久化。
- 六节点真实身份/映射采样 r528（容器会话 **15224**）已结束，归档 `validation/evidence_address_inventory_r528/result.json`；1/2/3/47无冲突，64/65均只发现退休51的错误 active 地址，65 staging 自映射为合法中间态。只发 SQL READ ONLY 查询，但身份函数可能触发 RDL 恢复/文件同步；没有发加入请求。
- 进一步只读分析：监测器目前只按节点号/地址探测，`OP_NODE_STATUS` 不含 incarnation；节点号复用后，旧探测在新身份激活后提交也不能仅靠日志顺序安全归属。对新状态绑定身份不仅需同一 transition/journal 视图的校验，还要处理探测到提交之间的身份变化、failover/rejoin 副作用以及旧节点能力：旧接收端可能先持久 ACK 再因未知操作停止 apply，旧 apply 也可能忽略附加身份字段。完整修复需要经过验证的能力门禁、重放/快照升级和跨版本协议；仅在 monitor 中加一次查询或更换 op 均不足够。
- r509 已结束并因严格函数属性比较失败：节点47有1项、64和65各有180项与节点1不同。r510 样本拆解和 r512 全量核对确认：上述差异仅扩展归属，64与65 419项逐一一致；节点2/3和47另有少数历史诊断函数。证据 `validation/evidence_compat_fields_r512/result.json`，不能据此推断扩展升级或所有二进制兼容。r506-r510 原始证据已归档并完成 SHA 校验：`validation/evidence_node65_prep_r511/`。node65 已准备，加入请求现已发出；不要重复初始化。r510/r512 已结束，不要重新运行其独占证据目录。
- `validation/admit_node65_r511.py` 已结束，容器 exec 会话 **15050**，`request_returned=true`、返回1，**未通过**。服务端确认 `passive control-prefix catch-up` 安全暂停后，CLI 进入原键自动续做的复核，但当时 leader 1 的 `control_quorum=false`，因此没有发出第二次 add SQL。原键 `add:1dd4d518-2667-43e5-848c-a9fed74262ae:65:91c5f552-8150-44d3-95bf-2384bd544a49`。管理日志 `confirmed_stage=intent`、address 结果 unknown，原 stage UUID `14f28ea1-99a0-4aae-ba13-b8119a541a14`、address UUID `0166290a-b3b8-43ae-a91a-695dc7b63ffb`、activate UUID `8abb7c3a-9e42-41cf-a75e-2e7cc28de6c9`，changes=[] 不是共识未发生的证明。完整记录在容器 `/work/scale-e2e-v8/evidence/admit-node65-r511/`。接手必须先核实身份、原键、日志追平及各节点当前成员后才能同一请求续做，禁止重初始化或制造新身份。旧兼容包不能证明当前完整构建兼容。
- CLI 识别真实暂停并进入自动续做复核分支，但因未观察到多数派而安全停止；不能宣称自动续做成功。容器内 87 项 CLI 测试和 `git diff --check` 通过；不表示 r511 通过。历史 PID 已结束，不可当作当前进程状态。
- r511 首次失败及管理状态已归档至 `validation/evidence_admit65_r514/`，清单校验通过。已修复真实遇到的自动续做问题：仅当原服务端暂停已被明确确认、重新核对时结构化结果为 `leader=true/quorum=false`，才在原总时限内最多有限重验30次全部身份和配置；未知结果、连接错误、身份改变等仍需停止。修复后隔离容器 92 项 CLI 组件测试通过，真实暂停后的新重验尚未实测，不能宣称端到端通过。
- `validation/resume_node65_original_r515.py` 已结束，容器 exec 会话 **6296** 返回1：等待上限 2400 秒耗尽，`retry_started=false`、**未发出续做请求**，最后记录目标65 commit/applied=898，旧控制组 commit=931，quorum=true。证据已脱敏归档校验至 `validation/evidence_resume65_r517/`。不能把慢追平、明确等待超时写成正常链路通过；接手应检查实际新状态、同一原键及三个原 UUID；不能重复初始化或新建操作身份。脚本原计划只证明人工启动同一请求续做，不会证明自动重验路径发生。当前 CLI SHA-256 `5e34a5eed4a07b061316de8220c01cbe42c0b77ea6f47566ede3eac1606ad95a`，与 r511 旧 CLI 不同。
- `validation/resume_node65_original_r518.py` 容器 exec 会话 **95939** 已结束、返回1：节点65已追平至 commit/applied=931，脚本复核原身份/UUID/当时配置和多数派后启动同原键 CLI；CLI 自身预检随后观测到 `leader=true/quorum=false`，在发出新 add SQL 前停止。后续实际检查：1/2/3/47/64 投票集稳定、commit=931，65 staging 非投票且 commit=931，管理意图仍为原键；不能写成加入成功。失败证据已归档核验至 `validation/evidence_resume65_r519/`。不能重初始化或制造新身份。状态查询可能触发正常恢复写入。
- 由于真实扩容在首次预检又遇到该瞬时观测不足，已补充仅 add-node 初始预检中对 `_QuorumNotObserved` 的短时有界重验；每次完整重核身份/配置，其他错误立即停止。新版 CLI SHA-256 `1bdcf193243d9aa3c2f26564042b9ff5e26a23d364e30818303e4c3b4cbe498b`，隔离容器98项组件测试通过，新逻辑尚无真实集群验证。
- `validation/resume_node65_original_r520.py` 容器 exec 会话 **55088** 已结束、CLI 返回1；它绑定原键和3个原 UUID，使用 CLI SHA `1bdcf193243d9aa3c2f26564042b9ff5e26a23d364e30818303e4c3b4cbe498b`。目标追平931后，CLI 通过预检并发出原键 add；服务端 `activate` 阶段以 SQLSTATE 55000 返回 pending/结果未知，原 activate UUID `8abb7c3a-9e42-41cf-a75e-2e7cc28de6c9`，内部原因是目标尚未在当前 leader 任期内持久确认固定控制前缀。原始结果及日志已脱敏归档到 `validation/evidence_resume65_r521/`；不能把位置追平当作可投票或加入成功。错误可能代表部分远程动作已提交，不得盲目重发、重初始化或新建身份，待核实后同一原键续做。
- r520 结束后的六节点采样均为配置 term393/index928、投票集 `[1,2,3,47,64]`、无 learner，commit/applied=931；65 是 staging、非投票 follower。原 intent 3 个 UUID 不变，`change_ids=[]` 不是远程无副作用的证明。5 个旧节点的65 node_map/Citus为空，65自身已有 active node_map 映射但 Citus为空；这是不一致的进行中视图，不得手工补元数据或称为已加入。
- r520 初始预检直接通过，因此新加的多数派有限重验分支在真实集群中未触发。新的激活前缀确认失败是正常扩容的真实待处理问题，不能通过关闭检查或直接修改成员解决。
- 只读排查已定位 activate 前对固定 commit/applied 前缀发送认证空 AppendEntries，只有当前任期成功 ACK 才能继续核验；上述报错目前不能区分连接、锁等待、任期变化、拒绝或磁盘原因。65 日志在 r520 附近反复出现已退休51的 `address projection conflicts with its committed identity`，上下文为后台 `pg_raft_apply_committed()` → `reconcile_node_address_inventory()`；是否直接导致 ACK 失败尚未证明，正在核对实际投影和历史，不能手工覆盖数据或放松确认。
- 已只读复现正常缩容→新节点追平的独立缺陷：65 上 `node_map` 51 为默认 `node51:5432, active`，而 r405 持久退休身份为 `127.0.0.1:18751`；协调者无51 node_map 行，其已提交 SQL 描述符投影 index915–919 是在退休身份 index914 后的无地址51 active 状态。`raft_apply.c` 的 `OP_NODE_STATUS` 对无行且 payload 无地址生成 `node<id>:5432`。这些证据提供错误投影的具体来源，但不证明就是 r520 单次 ACK 失败直接原因；65 的 SQL raft_log 投影缺行也不等于 RDL 丢失。只读证据已归档 `validation/evidence_projection65_r521/result.json`，不得手工补/删 node_map，也不可绕过身份一致性。
- `pg-raft-src/src/raft_apply.c` 的局部草稿因独立审查发现会丢失缺行 `down` 状态、静默消费无效 payload，已仅撤回本次新增的草稿，该文件现无 diff；不得宣称缺陷已修复。候选及反例保存在 `validation/evidence_node_status_design_r524/`。可靠方案可能需要事务性待投影状态与快照/重放设计，目前未完成，也不解决既有冲突或退休/复用。
- 隔离 r523 只编译候选，候选被否决后仅定向终止它自身的编译子进程；没有启动测试数据库、没有运行组件测试。中止构建日志及结果归档 `validation/evidence_node_status_build_r525/` 并校验 SHA，容器 exec 会话 **44566 已结束**；不得当作测试通过。未安装到业务节点。
- 现有 `node_map` 没有来源、日志位置或 incarnation；已提交日志存在一条可生成相同占位的记录，仍不能严格证明现有具体行的来源。现阶段没有可靠证据自动删除该冲突，必须保留错误，不能单凭占位字符串手工或自动清理。后续需安全的来源标记或受控核验恢复方案。任何构建和测试不得写共享 `/work/pg-install` 或重启其他节点。
- 专用 leader 1 日志有合并心跳耗时约29秒（选举超时30秒）及组0 heartbeat lock timeout；日志提示慢 peer 或 CPU 饱和等可能，不能确定具体原因或认定节点离线。时间推移后须读取实时节点状态，不能据此判断已追平或加入。
- 前述慢心跳、锁超时和 node65 客户端连接中断的有限日志节选见 `validation/evidence_admit65_slow_observation_r516/OBSERVATION.md`；无法证明它们是追平变慢的原因，也不能据有限日志断言存储健康。
- 追平性能排查仅为假设：当前实际运行的 r342 Raft 构建中，控制历史追平有逐条 RPC、前缀扫描和日志重放/同步路径；连接复用时身份刷新也可能争用控制日志锁。r515 周期性观察本身可能增加负载，尚无分段耗时证明根因。不要为提速关闭同步、锁或身份校验；后续可在独立构建加分段计时和重放计数。
- r513a 同时观察六节点：1为leader，五投票者 `[1,2,3,47,64]` 稳定、commit/applied 931；65 非投票者、观察期间日志从86到87，尚未追平。证据容器 `/work/scale-e2e-v8/evidence/observe-node65-agent-r513a/result.json`，脚本 `validation/observe_node65_agent_r513a.py`；状态函数可能触发正常恢复/投影修复，不能称物理只读。该观察不是加节点成功。
- r511 结束后的诊断进一步看到五个投票者登记65的身份 `staging`、同一 incarnation，65 本地 follower 非投票者、journal_commit=113、last_applied=111，落后现有控制组931。此为当时观察，不代表已追平；不得把协调器 management journal 的 `intent` 或 `changes=[]` 当作全局最终状态。
- 随后直接查询节点65状态时，journal_commit=338、last_applied=337，仍非投票成员；该观察时间点无原请求在执行，不表示追平或加入完成。状态接口可能产生恢复写入。
- 旧 r463 兼容性预检漏报的两个关键 SQL 定义差异现已纳入新版12项清单，但清单未覆盖其他 SQL，且不能证明进程已加载的二进制；仍需运行中组件的构建/协议 ABI 标识。SQL 一致不等于 ABI 或升级兼容。r511 已结束。
- 当前 HEAD `e868209`；本次新增源码、文档、脚本和证据尚未提交。不要重置工作区。
- r407、r411、r412 已结束并失败；原事务155652的 COMMIT/CTS4400024 已核实，严禁重做写入。r419 已 PASS：恢复后的读取、独立回滚、数据和未决事务核对完成。
- r426 编译及三个组件测试 PASS；r428 独立安装副本准备 PASS；r429 仅在独立副本暂存新库/SQL PASS。所有这些任务均已结束。node63 已加载新库；旧业务节点仍加载旧库，优化在真实业务数据上的效果尚未验证。
- r409 已失败退出、未做产品步骤；r452 本地准备在创建目录前因 control_quorum 预检未观察到多数派应答失败；随后的 r455 按原参数续做的 node63 本地准备和相同参数重复准备均已 PASS；node63 正在独立运行时运行且状态 not_admitted，未进入投票组。旧 r408/r409 会写共享目录，禁止重跑。r430 尚未执行，预检因活动连接未获放行；必须重新核实所有前提，不能直接运行草稿。r459 全新节点64准备和重复准备 PASS，r463 产品预检 PASS，但 r464 须显式对齐旧版 SQL；r466 和 r472 两次安全暂停后，原请求 r479 成功、r482 重复执行及五节点实际状态核对 PASS。保留原失败证据，不能把这条记录写成自动一次通过。
- 原 `/work/pg-install` 与运行中的 node48 共用；r359 以前写入过该目录，已向用户披露。今后不再写旧树或操作 node48。进程已映射旧、已删除 inode 的实情和限制见下文。
- 宿主证据按 SHA 核对：`validation/evidence_postremove_r413/`、`validation/evidence_postremove_r416/`、`validation/evidence_postremove_r420/`、`validation/evidence_postremove_r425/`、`validation/evidence_candidate_build_r431/`。旧内容按时间顺序保留，出现“正在运行”的旧语句以本节和最新记录为准。

## 工作边界

- 仓库 `/home/zhanhao/shardpg-vacu-work`，分支 `shardpg-vacu`。本次恢复时 HEAD 为 `e868209`；此前的主要实现提交为 `3dbcde7`，基础检查点为 `47195c5`。启动时已跟踪工作区干净。不要重置、清理、切换业务分支或覆盖用户文件。
- 仅授权代码修改和隔离验证，不部署、不修改用户现有运行环境。唯一允许的测试容器是 `shardpg-complete-repair-20261102`，容器 ID `118ac2a4668cd0de4d7af986b975f0c921d241b8c3239b2f135fd1cffbc2ad59`、hostname `118ac2a4668c`、network `none`。容器中仅使用 `/work/scale-e2e-v8` 及其标记 `DISPOSABLE-SCALE-FIXTURE` 指定的专用数据目录。不能触碰其他容器、PGDATA 或宿主网络。
- 业务协议为 VACU 首分片协调。早先用户只要求正常情况下的扩缩容和副本迁移，要求把故障边界记录下来；不应自动扩大验证范围。若需恢复更早的完整故障任务，应遵循用户后续明确指令。
- 不读取、输出或复制密码文件内容。测试客户端可以用已有 `PGPASSFILE=/work/scale-e2e-v8/pgpass`。

## 已核实的进度

- 正常扩容、两组真实业务副本 51→47 的成员切换、迁移和源清理，以及原 node51 缩容，在相同隔离集群中分阶段成功；期间需要按同一请求重试。不能称为全新节点全程一次成功。
- 权威证据：`validation/evidence_normal_remove_r406/finish-remove-only-r405/result.json`；首组迁移和失败记录在 `validation/evidence_r154_r399/`；具体操作及边界见 `pg-partdist-src/docs/SHARDPGCTL_SCALE_GUIDE.md` 和 `pg-partdist-src/docs/VACU_REPAIR_20261103.md` 第 2201 行附近。
- r405 成功时控制组稳定成员 `[1,2,3,47]`，51 已退休且不在 Citus、节点映射、路由中。此前已验证目标47上既有业务数据、正常重启和迁移前 VACU 读/回滚。测试使用 `shardpg.prepare_timeout_ms=120000`；默认 30000 毫秒曾失败。
- 缩容后的业务提交与回滚由 r419 续测通过；首次提交后立即读取仍曾失败，见 r412。新节点63的本地准备与重复准备由 r455 通过，但尚未加入集群。前次排队的 r396/r398/r403 在任何产品步骤前取消，原 r395 因用户要求停止为 `KeyboardInterrupt()`；应使用 r405 真正成功的记录，不得伪造 r395 `passed`。
- 旧业务节点运行时库是 r357 C + r370 SQL；node63 加载私有新库，源码中的分叉标记 `snprintf` 修复已编译及组件测试，但没有在旧业务节点运行。完整状态 InstallSnapshot、故障矩阵和生产部署条件仍未完成；不可放开保护门禁。

## 当前正在做什么

node63 已准备且正在运行，因新旧构建兼容性尚未验证，尚未加入控制组。节点64已加入；r479/r482/r489/r499/r502 原请求续做和重复核验 PASS，但过程需要显式 SQL 对齐和续做，64未迁入业务分片。FINAL 传播竞态的 SQL 修复由 r486 局部安装，r489 只覆盖目标已追平路径。r492 加入后的两分片 VACU 读取/回滚 PASS，但读取耗时154.50/262.52秒；r493 对原只读事务155660在3/47的 dtx_peek 均返回 COMMIT/4400046，r495 索引刷新一次30秒超时、r497 另一次3.97秒成功，具体瓶颈未确认。CLI 明确暂停/原key自动续做已开发，容器87项单测与 r504 真实psql诊断的解析检查通过；真实暂停后因多数派观测失败安全停止，尚未验收成功。为验证该正常路径，r506 生成独立旧构建兼容测试包，r508 预检及 r507 node65 本地准备/重复准备均 PASS；r509 首次全量兼容性核对失败，r512 说明差异为扩展归属；r511 首次加入未通过，后续状态和原请求键以本文件顶部为准。不得重跑初始化。旧节点升级脚本 r430 未运行；node51 已退休，不要把它重新加入或删除它的历史。

## 待继续者注意

- 保留所有未提交文件；不得 `git reset`、`git clean`、手改 peers/投票成员或清除失败记录。
- `/work/scale-e2e-v8/evidence/` 保存容器内原始证据，仓库 `validation/evidence_*` 保存已归档证据。旧扩容/迁移失败与修复记录不得覆盖。
- 开始任何测试前先检查是否已有同一脚本或操作正在运行；已启动的事务及管理请求必须沿用原身份和原操作键。不得仅因等待超时重新发起新事务。
- 不把进程崩溃或模拟 I/O 错误称作真实断电验证；不把未运行的脚本说成测试通过。

接手此刻的操作顺序：

1. 在仓库检查 `git status --short --branch`，只查看指定容器 `docker inspect shardpg-complete-repair-20261102` 和容器内 `ps`；r511/r515/r518/r520 都已结束，其中 r520 已真正发出原键并在 activate 返回 pending。先查看 `validation/evidence_resume65_r521/` 和本节上方权威状态，不要重跑这些脚本或重建65。
2. 下一步应先检查原键、原3个 intent UUID、六节点实际配置、身份及 Citus 状态，并分析当前任期固定前缀的持久确认；节点65 的退休节点地址投影冲突须在可验证恢复依据下修复，不能盲目删除。管理 journal 的空 changes 不证明远端无副作用。只有条件满足才按同一原键续做；最终须独立核验六节点 FINAL/身份/Citus/node_map、原参数幂等及日志，不能仅凭 CLI 返回0或 prepare 成功判定。
3. 当前证据分段覆盖64加入、先前51→47真实业务副本迁移与51缩容；不能把局部成功合成64或65的全链路。若继续验证完整单次链路，需要选择明确的真实业务副本和目标，保留既有数据，并使用正式阶段接口。依据用户后续缩小范围的要求，优先正常扩缩容和迁移，不自行扩大到大量故障边界。
4. 已知预检未发现 SQL 补丁差异；92项组件测试通过但不能证明真实自动重验成功。说明旧兼容包、严重读延迟和未实现/未验证的故障边界；当前源码优化尚未在真实业务路径验证，不可宣称可部署。


## 2026-11-09 正在执行的正常业务验证

- 新增只针对正常业务的脚本 `validation/normal_post_remove_r407.py`；它复用此前已编写但未执行的 r395 post_move_business 函数，前置核对 r405 完成记录、退休身份、控制组、两组旧数据和历史后才使用唯一键 `1710001..1710040`。
- 已启动：`docker exec shardpg-complete-repair-20261102 python3 /source/validation/normal_post_remove_r407.py`；本会话 exec_command 会话 ID **8770**。容器内证据路径 `/work/scale-e2e-v8/evidence/post-remove-business-r407/result.json`。启动时没有声明测试成功。
- 接手时先检查运行进程及结果 JSON 的 `post_move_business.commit_started` / `commit_returned`。只有在确认进程已终止且调查原业务结果后，才能决定后续工作；不能删除证据目录、重新执行原脚本或重复写相同业务键。`commit_started=true` 且无 `commit_returned` 时结果未知，必须检查原事务身份和持久决议。
- 已使用 Python 语法检查，未重新构建或安装任何扩展。本次还新增 `validation/prepare_node63_r408.py` 和 `validation/normal_admission_r409.py`，仅完成语法检查，尚未运行；它们都必须等待 r407 真正通过后才可执行，原有 r396/r377 没有被覆盖。

- 正常扩容后续脚本 r408/r409 是在原 r377/r396 基础上以 r407 实际通过和 r405 的原退休封存为前置条件生成的；执行前仍需检查其参数、前置记录和目标目录。它只验证新节点准备和控制组正式加入，不启动故障注入或旧 r398 队列。

- r407 最新观察：旧数据、四节点控制成员和51退休身份已通过前置检查；组102012的 leader 正在正常转移并同步路由。尚未开始业务 COMMIT。后续须以容器 result.json 的最新字段为准。


### r407 首次结果：业务写入前的路由同步失败

会话 8770 已终止，`/work/scale-e2e-v8/evidence/post-remove-business-r407/result.json` 保存原始 `RaiseException` 和各节点日志。前置核对通过，102012 的真实 leader 从47向3的正常转移返回成功；随后的 `shardpg.sync_replica_route` 按旧 route 访问47时，47已不是 leader，远程 55000 被 `addr_exec` 包成 P0001，脚本未将其识别为可重试，因而在所有 INSERT 和 COMMIT 之前停止。`post_move_business.commit_started` 不存在，不能称业务检查通过。不得覆盖 r407 的证据或把实际错误改写为成功。当前需要只读检查新旧 leader 及正常 route 更新的收敛，再决定如何在保留首次失败的前提下续做尚未开始的业务事务；不能手工修改路由。原先规划的 r408/r409 尚未启动，它们只有 r407 passed 才会运行，不能以该条件运行，应设计新的实际续做前置。

- r410 只读实际观察已完成，证据 `/work/scale-e2e-v8/evidence/post-remove-route-observe-r410/result.json`：102012 在3为 leader、47为 follower，双方 term140、稳定成员[3,47]、commit/applied1398；控制路由仍是47/term139。102013 在47为 leader、路由47/term152。确认 r407 失败是转移后路由尚未跟上，安全检查阻止向旧 leader 同步；原业务写入仍未开始。等待正常 promote_prepare/控制路由收敛，不得直接编辑 metadata 或伪造报告。

### r411 正在等待正常路由收敛并续做

保留 r407 首次错误后，新建 `validation/normal_post_remove_resume_r411.py`，从尚未发生业务写入的状态继续；它先只读检查102012在3/47的唯一leader、稳定成员和1/3/47路由的节点及任期，等待普通升主流程更新路由；不重复已经完成的 leader 转移、不手改路由。收敛后才继续原计划的新业务提交、读取和回滚。已启动 Docker exec 会话 **35058**，证据目录 `/work/scale-e2e-v8/evidence/post-remove-business-resume-r411/`，正在运行，尚无通过结论。接手须先检查进程及 `post_move_business.commit_started`、`commit_returned`，禁止重复未知的 COMMIT。

r408/r409 尚未执行，已修改为依赖 r411 的实际 PASS，不能依赖已失败的 r407。

### r411 结果：升主尚未就绪前读取被保护机制拒绝

会话35058已终止，原始错误保存在 `/work/scale-e2e-v8/evidence/post-remove-business-resume-r411/result.json`。脚本在等待路由收敛之前对新leader3的副本壳表执行旧数据检查，数据库按设计拒绝（FEATURE_NOT_SUPPORTED），未执行 INSERT/COMMIT。r411 不是通过结果。必须先等升主和路由正常完成，再做表级读取；不能设置 `pg_partdist.allow_replica_access`、绕过保护或重做之前的 leader 转移。

### r412 等待路由并续做（当前）

`validation/normal_post_remove_resume_r412.py` 已启动，Docker exec 会话 **55213**，证据目录 `/work/scale-e2e-v8/evidence/post-remove-business-resume-r412/`。它保留 r407/r411 两个原失败，在控制组、未决事务及已退休身份检查后先等待新leader与各节点路由一致，之后才读业务数据和尝试新事务。尚未声明通过；接手先查 r412 进程和 JSON 的 `commit_started` / `commit_returned`，若结果未知先查原决议，不重复写事务。r408/r409 的前置条件现在是 r412 实际 PASS，二者尚未运行。

- r412 最新观察：正常路由已收敛（`normal_route_converged` 已记录），正在执行正式 `sync_replica_route`，业务 COMMIT 尚未开始。以上是运行中快照，接手仍应读取最新 JSON。

### r409 已排队，等待 r412 通过

`validation/normal_admission_r409.py` 已启动 Docker exec 会话 **87730**；证据目录 `/work/scale-e2e-v8/evidence/normal-admission-r409/`。它在 r412 实际 PASS 之前只等待，不操作节点；如果 r412 报错，队列应退出。r412 PASS 后，它核对51原退休封存，正常停止仅属该夹具的已退休51，使用当前 SQL 在新目录63运行 r408 的 `prepare-node`、重复准备和正式 `add-node`，检查控制组成员及各节点未决事务。未启动数据组迁移或故障测试。启动前只检查了密码文件是否存在，没有读取或输出其内容；node63 当时不存在。接手必须先核实 r409 实际进程、r412 结果、r409 各步骤和 node63 的现存目录，不能重复初始化或重跑创建脚本。

- r407/r410/r411 原始错误与只读观察已归档到宿主 `validation/evidence_postremove_r413/`，13文件、1,846,814字节，逐项 SHA-256 核验通过。r412/r409 仍运行，当前证据以容器原目录为准。

- r412 后续进度：两组 `sync_replica_route` 已返回，正在数据组的正式 `pg_raft_group_verify_replicas` 检查；截至该观察尚未开始 COMMIT。r409 仍在前置等待，未发起任何产品命令。

### 重要：r412 的业务 COMMIT 已发出

最新观察 `post_move_business.commit_started=true`、`commit_returned` 尚不存在，调用 `COMMIT` 正在等待；会话 **55213** 当时仍在运行。结果当前未知，不准中断后重做相同写事务。r412 的 JSON 中 `post_move_business.chosen` 和 `expected` 保存唯一业务键、预期摘要，`calls` 保存正在执行的语句。先检查该会话/进程、最新 result.json 和原始节点日志；如果会话终止但无确认，查找原 dtxid、原协调组的持久 COMMIT/ABORT 和各参与者准备状态，不能仅凭超时或查询不到行认定事务失败。r409 会在 r412 PASS 前等待；当前没有创建63。

- r414 实际只读观测保存于 `/work/scale-e2e-v8/evidence/post-remove-commit-observe-r414/result.json`：当时 node1 的业务后台仍在执行 COMMIT；node3 原协调组102012有事务 **155652**、阶段 PREPARE，node3 和47分别保留 `shardpg_fc_155652_102012_35` 与 `shardpg_fc_155652_102012_36` 原生 PREPARE。这只是过程观测，不能据此推断最终提交或回滚；必须等待会话或核对原持久决议。

### r412 结果：原 COMMIT 已返回，但后续读取失败

`post_move_business.commit_started=true` 且 `commit_returned=true`。第一次正式读取返回 SQLSTATE **40001**：节点47的分片 OID 27054、分片 xid81920、STS4400023 无法及时查询 gxid/dtxid **155652** 的原决议；原协调组为102012。`rollback_returned` 不存在，原计划回滚尚未执行。r412 整体失败，不可将其算成正常闭环通过，也绝不能重复原 INSERT/COMMIT。原错误和完整 calls 在 `/work/scale-e2e-v8/evidence/post-remove-business-resume-r412/result.json`。需先只读核实原协调组持久决议及两个参与者的 prepared/pending，等待正常恢复；然后使用相同业务键做只读结果核对，再用新事务做原计划的回滚（禁止重做首次写入）。r409 依赖 r412 PASS，应该因该错误安全退出；必须先核实其进程和 commands，再针对真实状态决定后续。

- 实际业务键：102012→1710003，预期MD5 `73c7784bc51f1d0427969631211b729e`；102013→1710001，预期MD5 `fd1067e1046ff1fbeb94209a3d2a952f`；均长度256。r409 进程已因 r412 失败退出，commands=0、calls=0，node63 未创建。r412 和 r409 会话都已结束。

### r415 原事务只读决议排查正在运行

`validation/diagnose_postremove_outcome_r415.py` 已启动 Docker exec 会话 **47439**，证据 `/work/scale-e2e-v8/evidence/post-remove-outcome-r415/`；只检查原事务155652的协调组持久决议、各节点 native PREPARE、pending、协调登记和组状态，不重复业务写入，也不手工结束 prepared。先等待该会话/检查 result.json；已持久 COMMIT/ABORT 只有 `partdist.dtx_peek(102012,155652)` 的匹配结果才可引用为对应事实，结果为空或错误仍为未知。

- r415 只读检查已完成，会话47439已结束。node3 `dtx_peek(102012,155652)` 返回 **COMMIT/CTS4400024**（1.28秒）；node47 同查询在 lock_timeout=2秒下以55P03失败（约4.7秒），不能据此否定 COMMIT。node47 当时仍有原 prepared `shardpg_fc_155652_102012_36`，node3 的协调登记中有155652/PREPARE 和后续失败读取155653/OPEN；待正常后台收敛。必须继续保留原数据和事务，不能重做业务写入或手工更改决议。结果详见容器 r415 的 result.json；该观察不是业务读取通过。

- r412/r414/r415 实际失败、原事务 PREPARE 观察、COMMIT/CTS4400024 证据已归档到宿主 `validation/evidence_postremove_r416/`，12文件、2,352,212字节，逐项 SHA-256 核对通过。r417 正常生产函数计时诊断已启动 Docker exec 会话 **15426**，证据 `/work/scale-e2e-v8/evidence/post-remove-orphan-diagnostic-r417/`；它查询原 node47 的 oid27054、sxid81920、STS4400023 和原决议，不发业务写入；该生产函数的底层 ParWAL 校验可能同步或修复已有物理尾部，因此不能称绝对只读。尚未取得结果。
- 当前正在源码审查经 RDL 全前缀严格校验后的 PREPARE 候选输出过滤，以改善精确决议查找的正常读取延迟。该优化尚未实现/验证，不能删除选中记录与 ParWAL 的校验，也不能通过放大超时或弱化未知决议来宣称解决。

- r417 已完成精确生产函数查询：node47 的 oid27054/sxid81920/STS4400023 当前 CLOG 已为 COMMIT/CTS4400024；`prepared_branch_decision` 校验返回原事务155652、协调组102012、原物理writer1970324837207594、COMMIT/CTS4400024，耗时 **13.01秒**；单独 `dtx_peek` 为1.18秒。这里证明当时精确查找超过C读取5秒预算，但不能单凭一次测量认定唯一瓶颈；完整结果 `/work/scale-e2e-v8/evidence/post-remove-orphan-diagnostic-r417/result.json`。

- r418 只读追踪同一原事务的后台收尾，Docker exec 会话 **35594**，证据 `/work/scale-e2e-v8/evidence/post-remove-outcome-r418/`。未重发原业务事务。

- r418 只读观测完成：node3 和47对原事务155652的 `dtx_peek` 均返回 COMMIT/4400024；所有观察节点 native PREPARE、pending、协调登记均归零。可以对相同业务键发起正常**读取**并用独立新事务验证回滚；绝不能重新 INSERT/COMMIT。

### r419 正在续做原已提交事务的读取和新回滚

`validation/post_remove_read_resume_r419.py` 已启动，Docker exec 会话 **52096**，证据 `/work/scale-e2e-v8/evidence/post-remove-read-resume-r419/`。它验证原事务155652的COMMIT/4400024后，只读取原已提交的两个业务键，再在新事务中修改并 ROLLBACK，重新读取并核验两组旧数据、未决项和原退休封存。没有重做原 INSERT 或 COMMIT。接手时检查进程和 `read_started` / `rollback_transaction_started` / `rollback_started` / `rollback_returned`，不要重复未知结果的业务事务；尚未通过。

- 已有子任务只在 `pg-raft-src` 实现候选记录输出过滤和组件测试草稿，尚未构建、执行或接入 `pg-partdist` SQL；见 Git diff。必须保留全前缀校验，实际诊断 13.01 秒尚不足以证明优化可以满足 5 秒。测试/构建须等 r419 当前真实业务结束，避免资源竞争。

- 源码优化已接入：`pg-raft-src` 新增 `pg_raft_group_committed_prepare_candidates`，在完整已提交 RDL 前缀及每条描述符/字节校验后仅输出PREPARE及prepare-marker；`pg-partdist-src/sql/replayed_verdict.sql` 和完整安装 SQL 的 `prepared_branch_decision` 改为使用该函数。原选中PREPARE/marker的ParWAL核验及协调决议核验保留。相关4个 Raft 文件和2个 PartDist SQL 文件有未提交修改；尚未编译、安装、运行新增测试或验证实际5秒预算。r419业务运行时仍用旧 r357 库 + r370 SQL。不可仅凭源码修改宣称问题解决。

- r417 生产函数计时及 r418 原事务收尾证据已归档宿主 `validation/evidence_postremove_r420/`，7文件、1,558,492字节、SHA-256 核对通过。

- r419 最新观察：原已提交数据的真实 VACU 首次读取已返回并匹配预期，新的修改事务 `ROLLBACK` 已返回（`rollback_returned=true`）；正在进行回滚后的读取及全部旧数据/未决项核对。会话 **52096** 仍运行，尚未判定整体 PASS。

- r419 进一步观察：回滚后的真实读取也已返回并匹配预期；两个分片旧数据校验已完成。当前等待后台清理：此前一次快照 node3 有1个 native prepared、node47 有1个协调登记，其他为0；不要手工 COMMIT/ROLLBACK PREPARED。仍未标记整体 PASS。

### r419 正常续做已通过；优化审查发现问题

会话52096已结束，`/work/scale-e2e-v8/evidence/post-remove-read-resume-r419/result.json` 为 `passed=true`：原155652 COMMIT/4400024不变，原业务键读取正确，新事务 ROLLBACK 返回，回滚后读取及两组原数据核对通过，5节点 native prepared/pending/协调登记归零、源退休封存和独立历史未变。第一次 r412 提交后读取的 40001 仍是实际失败，不能抹去。

对准备记录过滤优化的只读 review 发现：旧 committed_records 会对范围内每个记录执行 jsonb_in；过滤草稿原本跳过非候选记录的 JSON 解析，可能遮蔽损坏。正在修补并增加非候选损坏 JSON 拒绝测试；在完成、构建和实际集群验证前，不能安装或声称优化有效。

- 后续升级顺序：各节点先运行包含新 C 符号的匹配 Raft DSO 并创建 `pg_raft_group_committed_prepare_candidates`，再装依赖它的 PartDist SQL；旧库缺函数不可伪装成功。优化后需在真实已提交数据上逐字段对比旧 `committed_records` 加 WHERE 与候选函数，并测原155652分支精确决议和C读路径；组件 shim 测试不证明真实 PostgreSQL JSON、跨writer或alias语义。当前已有重复 PLSN alias 的既有风险，未由本改动解决。

- r419 正常续做及 r423 收尾观察已归档 `validation/evidence_postremove_r425/`，7文件、931,628字节，逐项SHA-256核验通过。

### r426 构建与组件验证进行中

业务 r419 实际 PASS 后已启动 `validation/build_prepare_candidates_r426.py`，Docker exec 会话 **62405**、证据 `/work/scale-e2e-v8/evidence/build-prepare-candidates-r426/`。仅在 `/work/pg-raft-src-r426-candidates` 和 `/work/pg-partdist-src-r426-candidates` 私有源码副本构建，不安装、不重启；包含候选过滤、严格决议组件和原先未测的分叉标记边界测试。审查指出的范围内 JSON 解析回归已补正，组件测试新增该拒绝用例。当前仍未有构建或测试通过结论；请先读会话、日志及 result.json。

- 对以往“只读”描述的限定：`prepared_branch_decision` 内部物理校验可能同步或修复缺失尾部，`dtx_peek` 在 locator 缺失时可能重建SQL投影；r417/r415/r418 没有重做业务写入或手工改决议，但调用这些正常生产函数不等于字节级只读。

- r426 当前进程核验：容器内 Python PID3115498 → make PID3115577 → gcc/cc1 PID3115724/3115725，确实仍在编译。日志大小暂未变化不等于退出；不要另起相同构建或删除私有副本。

### 重要隔离约束：禁止覆盖共享安装树

只读检查发现容器内 PID43124 的用户禁止操作的 node48 仍以 `/work/pg-install/bin/postgres -D /work/scale-e2e-v8/node48` 运行。它与本夹具共享原安装树；即使正常停止 node1/2/3/47/51，也不能在 `/work/pg-install` 执行 make install 或覆盖 `.so`/SQL，这会影响 node48。另有 PID72860 使用 `/work/peerhello-pg`，也不得操作。由于容器权限限制，对 `/proc/<pid>/exe` 和 maps 的读取返回 EACCES；以上基于可读 cmdline，足以禁止修改共享树。若继续真实测试，必须在新路径创建独立 PostgreSQL 安装副本，确认新副本的 pg_config/二进制 `$libdir` 指向新路径，旧树不变，且仅对已授权节点停启；先验证可重定位及运行库加载，不能因为此前安装脚本只停5个节点就沿用它。

- 已启动 `validation/prepare_isolated_runtime_r428.py`，Docker exec 会话 **11964**，证据 `/work/scale-e2e-v8/evidence/isolated-runtime-r428/`。该脚本只从 `/work/pg-install` 复制到新目录 `/work/pg-install-r428-isolated`，不替换共享库、不重启节点；会检查新副本的 pg_config bindir/pkglibdir/sharedir/pgxs 全指向新目录、无链接指回原安装树并校验两个库复制前后摘要。当前尚未得到执行结果，若异常保留目录/日志，不要覆盖或删除后盲目重试。仅路径检查不能替代实际新 postmaster 的库加载验证。

- r428 已 PASS：独立安装树 `/work/pg-install-r428-isolated` 已建立，pg_config 的 bindir/pkglibdir/sharedir/pgxs 都指向新树，没有指回原树的符号链接，初始两扩展库与旧树摘要一致。证据 `/work/scale-e2e-v8/evidence/isolated-runtime-r428/result.json`。尚未安装新库或启动任何新 postmaster；node48 和原 `/work/pg-install` 未修改。

- 新增 `validation/stage_private_runtime_r429.py`，只准备脚本、尚未执行。它要求 r426/r428 真正 PASS、源码与构建副本哈希匹配、私有安装树没有运行中的 postmaster，之后才在 **独立安装副本** 原子写入构建产物及完整安装SQL；不写共享旧 `/work/pg-install`、不重启节点。执行前应复核完整脚本。后续切换运行时必须在授权的5个夹具节点上完成真实身份、已提交前缀和原事务恢复核验，不触碰 node48。

- 已新增 `validation/compare_prepare_candidates_r427.py`、仅做语法检查，尚未运行：在新符号实际加载后比较两个真实数据组的新旧候选多重集合，并核验原155652分支。脚本明确说明生产函数可能触发文件同步/恢复，SQL READ ONLY 不能保证物理文件不变。任何结果不同或调用失败都保留错误，不转换成通过。

- **不要重启 r408/r409 旧脚本**：r409 已取消，且它原先会向共享 `/work/pg-install` 写完整扩展SQL；发现 node48 共用后，此步骤不再允许。后续新节点准备必须另写脚本，把 `--pg-bin` 和安装SQL路径都指向经过验证的 `/work/pg-install-r428-isolated`，保留 r409 的取消证据，不要覆盖其 evidence。

- r426 最新进度：`pg-raft-src` 完整私有副本构建已 PASS；正在继续构建 `pg-partdist-src` 及运行组件测试，整个 r426 尚未 PASS。

- 已草拟但**尚未执行** `validation/restart_private_runtime_r430.py`：需 r429 私有路径 stage 真正通过后才能只停启夹具的1/2/3/47/51，依次更新 Raft 函数和 PartDist SQL，核对原事务155652、成员身份、RDL CRC前缀和51退休封存；只使用独立 `/work/pg-install-r428-isolated`，不改旧共享树和 node48。该脚本仅语法检查，必须先独立代码审查和复核恢复逻辑，不能当作验收。

- 补充验证：在容器内用 `runuser -u postgres` 读取当前 node1 postmaster 的 `/proc/1111919/maps` 可见旧树中两个扩展库；以 root 读 EACCES 并非绝对不可查看。新 postmaster 验证时应以同一postgres UID读取maps，并核对两个扩展真实映射到私有目录；如无法证明则不宣称隔离加载。

### 必须披露：更早 r359 曾写入 node48 共用的安装树

在本次恢复之前，容器内 r359 原始证据记录曾运行 `make ... install PG_CONFIG=/work/pg-install/bin/pg_config` 安装两扩展。此前未识别到运行中的 node48（PID43124）也使用这棵树。以 postgres 用户读取 node48 `/proc/43124/maps`，可见 `/work/pg-install/lib/postgresql/pg_raft.so (deleted)` 和 `pg_partdist.so (deleted)` 的旧 inode；当前路径的 inode 已不同。这说明加载后共享库路径曾被替换，r359 的 make install 确实写过共享树。不能凭这些信息判断哪一次替换产生每个旧 inode，或 node48 运行/将来重启的实际影响。此次发现后未重启、停止或修改 node48，也没有为了“修复”而覆盖旧树；已向用户披露。必须保留 node48 状态及证据，之后只用独立副本，不能无授权恢复/重启/清理 node48。

- r429 私有stage脚本已增加逐级真实路径及 O_NOFOLLOW、临时文件独占、文件和目录同步；r430 草稿已按审查增加实际进程状态、失败恢复、匹配SQL按顺序重试、postgres用户 maps 校验和原共享库摘要检查。r430 尚在二次独立审查，**未执行**。配置检查点允许正常前进，但同一索引时 term/hash 必须相同；前缀条目仍逐项保持。

- r426 两个扩展的独立源码副本构建已各自 PASS，组件测试正在继续；整个构建/测试尚未 PASS。r430 第二轮审查还发现PGDATA真实路径/mount、发stop前二次身份核验、start超时后未知状态处理及全量hash复验需要加强，正在修复；该停启脚本仍**未执行**。

### r426 构建与组件测试通过

`/work/scale-e2e-v8/evidence/build-prepare-candidates-r426/result.json` 为 PASS：Raft 私有源码副本构建662.4秒、PartDist构建427.9秒；`test_committed_writer_filter`、`test_orphan_read_evidence`、`test_divergence_marker_bounds` 均退出0。组件测试有 PostgreSQL 边界替身，不能证明真实数据库表现或故障安全。两扩展库仍未安装到运行实例；r429尚未运行。原 user node48 共用旧目录，禁止向旧树安装。

- r429 私有stage已启动 Docker exec 会话 **31851**，证据 `/work/scale-e2e-v8/evidence/stage-private-runtime-r429/`；它只写新安装副本，不停节点。当前尚未得到结果；接手先确认进程和 evidence，不能重复覆盖半完成的临时文件。

- r429 **PASS**：构建产物和完整安装SQL已按哈希放入独立 `/work/pg-install-r428-isolated`，旧共享安装树未由r429修改；未停启节点、未运行新版。r430 尚在修复和审查，不得运行未经审查版本。

- r426/r428/r429 的构建、组件测试及独立安装副本准备结果归档宿主 `validation/evidence_candidate_build_r431/`，9文件、88,240字节，逐项SHA-256核验通过。新版尚未在数据库进程加载。

- r430 尚未执行；对五个目标目录的初步只读检查显示目录和 pg_wal 非符号链接、pg_tblspc 均为空。完整安全判断仍需脚本检查真实挂载、PostgreSQL配置及停机前重复身份核验，不能仅凭此快照停启。

- 为后续全新节点正常接纳准备了 `validation/prepare_node63_r432.py` 和 `validation/normal_admission_r433.py`，仅做语法检查，尚未运行。二者使用私有 `pg-install-r428-isolated`，且要求 r419、r430、r427 实际 PASS。r433 只校验已暂存文件哈希，删除了旧 r409 向共享安装树写SQL的步骤；但必须先复核后再启动，不能把模板当测试成功。

- r430 二次修订已加入PGDATA与挂载检查、配置/WAL/tablespace范围、发停止信号前身份复核，以及启动结果未知时拒绝自动重复start；尚需独立复核并结合实际夹具路径确认。组件测试不等于它在真实环境通过。

- r430 二次审查又发现：应固定首次PGDATA/WAL/表空间 inode 基准，`uncertain_stops` 不能因一次无pid观察立即重启；还需检查外部归档/恢复命令、限制 socket 路径和确认 PartDist 函数确实安装新接口。目标1/2/3现有socket在 `/work/scale-e2e-v8/socket`，47/51现有socket是容器 `/tmp`。不能将整个 `/tmp` 当作授权目录；若不能证明旧实例专属socket和安全停启，应拒绝而不是放宽检查。子任务正在修复 r430，未执行停启。

- r430 三审已进一步收紧 inode 基准、旧47/51在容器 /tmp 的专属 socket/lock 身份、异常 stop/start 拒绝重复操作及外部 shell 命令；尚未执行。现正由另一任务只读复核。若要验证脚本本身，应先运行独立命名的**仅预检**版本（确保执行流在任何 pg_ctl 前结束），确认现场信息后才能考虑原脚本；不能把预检写成重启通过。

- r430 四审发现待启动配置与当前运行设置可能不同：未reload/pending_restart 的socket、外部命令或路径不能仅凭 current_setting 排除。协作任务 `/root/snapshot_audit` 正在补相关文件配置、pending_restart、解析错误及include文件固定哈希检查；完成后仍需审查，且应先单独运行不含任何pg_ctl调用的预检副本。当前 r430 尚未执行，节点未停启。

### r435 仅预检安全拒绝

`validation/preflight_private_runtime_r435.py` 不含任何 `ctl` 调用；会话86327已结束，节点没有停启。它在 node1 检测到 PID2923753 和3124240 两个 application_name 为空的 active client backend，无法证明不是其他工作，因而安全退出；证据 `/work/scale-e2e-v8/evidence/private-runtime-preflight-r435/result.json`。不得关闭连接、取消查询或直接放宽 busy 检查；先只读识别其来源。当前 r430 仍未执行。

- r435 发现的 node1 PID2923753 后续查询时已 idle，且当时 query 形态为 `SELECT partdist.pg_raft...`；另一个 PID 已结束。这不足以无条件忽略空 application_name 连接，故仅将 r430 改为有界等待空闲，不杀连接、不按名称豁免。新建不含 `ctl` 调用的预检副本 `validation/preflight_private_runtime_r436.py` 并启动会话 **16522**；证据 `/work/scale-e2e-v8/evidence/private-runtime-preflight-r436/`。尚未得到结果，不能视为节点可停启。

- r436 预检最新快照：node1 身份/配置检查已过，正等待 node2 所有 active 或事务未结束的客户端自然空闲（观察到临时的 raft 与 `shardpg_dtx_internal` 活动）。这是预检等待，未停止节点、未安装运行库；以最新 result.json 和会话16522为准。

- r436 当前等待 node3 客户端空闲；只读活动观察显示当时 PID3114018 为 `SELECT partdist.pg_raft...`，PID3123905 的 application_name 是 `pg_raft_rpc` 且等待 Raft durable log 锁。脚本不会按名称直接豁免、不会终止连接；应等待自然空闲或保守拒绝。不能把这些观察等同于已经证明所有空 application_name 连接安全。

### r436 预检按设计拒绝，未停节点

会话16522已终止，`/work/scale-e2e-v8/evidence/private-runtime-preflight-r436/result.json` 保存错误：node3 在120秒内一直存在 active client backend，包括 pg_raft_rpc 和空 application_name，预检安全中止。node1/2检查过，未执行任何 pg_ctl、DDL或停启，r430从未执行。不能仅因名字像内部流量就忽略，也不能终止这些连接；正在只读追踪来源，需明确证明本测试集群后台和业务连接的区分方式后才能考虑下一步。

- r436 的 busy 流量不能仅按标签豁免：源码审查确认 `pg_raft_rpc` 连接也可由前台业务复制/转移发起；`shardpg_dtx_internal` 可能由实际业务事务发起；空 application_name 也可能是业务读者自连。因此若不能证实请求源进程及安全性，继续保守等待/拒绝，不得按标签批量忽略。

- 源码调查发现空 application_name 的 `pg_raft_apply_committed()` / `pg_raft_catchup()` 可能由对应 node3 的 apply/maintenance 后台工作者自连，但用户客户端同样可以发这些 SQL；仅函数名仍不能作为豁免依据。已安排只读 TCP 四元组、socket inode 和后台进程身份诊断，必须同时证明源进程属于授权 postmaster 且验证前后身份未变；来源未知继续阻塞。即使证明是后台，fast 正常停机也不代表故障安全。

- r435/r436 两次因活动连接的预检拒绝已归档宿主 `validation/evidence_private_preflight_r438/`，2文件、96,899字节，SHA-256核验通过；没有任何节点停启。

- 共享库历史问题的原始 maps、当前 inode 及 r359 make install 命令已归档 `validation/evidence_shared_install_r439/result.json`，未记录密码。它只说明路径和 inode 的事实，不证明哪一次替换造成特定映射或其业务后果。

### r437 正在观察活动连接来源

`validation/observe_internal_connections_r437.py` 以 postgres 用户运行，Docker exec 会话 **30275**；证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r437/`。该脚本只读 catalog 和 /proc，不停止连接或修改预检；通过 socket 四元组及 inode、连接和后台进程的双端身份复核，标记某一瞬间经验证的内部调用，无法证明时标 unknown。观察结果不是停机许可，也不代表故障安全。

- r437 已停止，夹具把 `current_setting(track_activity_query_size)` 的 `1kB` 当整数解析导致 ValueError；属于诊断脚本格式错误，未执行停启。新 `validation/observe_internal_connections_r440.py` 改从 `pg_settings.setting` 读数字，保留原失败证据；已启动 postgres 用户 Docker exec 会话 **5946**，新证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r440/`。仍仅做瞬时只读来源观察。

- r440 来源诊断已完成：五个postmaster及其后台工作者身份均可读取，但采样到的两条 `heartbeat_multi` / `catchup` 连接都因 socket 持有者缺失、歧义或不符合预期角色而保持 `unknown`；没有任何连接获得 verified_internal。证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r440/result.json`。这不证明它们是用户业务，也不授权排除或中断；r430仍未执行。

- r441 是来源诊断的只读补充，记录源 socket 匹配数、持有者数和同UID扫描是否不完整；会话 **72621**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r441/`。它不改变 r430 检查、不触发停启；r440的两条 unknown 保留。

- r441 来源诊断已完成：采样的一条 heartbeat_multi 四元组匹配1个源inode和1个可见持有者，但同UID进程句柄扫描不完整，故依然是 unknown，不能把它当安全内部连接。未执行 r430 或中断连接；详情 `/work/scale-e2e-v8/evidence/observe-internal-connections-r441/result.json`。

- 新 r442 仅补充记录 socket 观察期间同UID句柄权限不足的PID样本，未改变保护；Docker exec 会话 **12193**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r442/`。仍不得把来源不明连接排除。

- r442 证实同UID的/proc句柄扫描缺项，样本PID464、480、498等均为 zombie；不能持有socket但其fd路径会拒绝读取。r443 仅读取 status 并跳过明确 `State: Z` 的已退出任务，活进程权限失败仍标未知；会话 **55402**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r443/`。没有杀死任何 zombie，也未改变预检或停启节点。

- r443 完成：跳过已确认 zombie 后，同UID扫描已完整；所采样的 apply_committed 连接找到唯一源socket及持有者，但复核时连接状态/SQL/来源之一已变化，仍为 unknown；另一个 catchup 已消失，仍为 unknown。证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r443/result.json`。动态连接不能以过期快照授权停机，现有预检仍保持保守。

- r437及r440–443的来源观察已归档宿主 `validation/evidence_internal_observe_r445/`，5文件、32,230字节，SHA-256核对通过。r445归档脚本第一次误查 `error` 而实际字段为 `errors`，在创建归档前退出；修正断言后归档成功，不影响产品或原始证据。

- `validation/observe_internal_connections_r446.py` 已启动 postgres 用户 Docker exec 会话 **70516**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r446/`。只批量观察 `/proc` 和 pg_stat_activity，按 backend_start、query_start、xact_start、哈希及完整活动集合复核，避免同一连接重复SQL造成误判；结果仅为瞬时证据，不改变预检/不授权停机。

- r446 已完成：同UID两次扫描均完整，但初始2个活动连接在复核时已结束，期间另出现1个新活动连接；`active_set_stable=false`，新连接分类 unknown。证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r446/result.json`。不能沿用过时连接身份放行停机，r430未执行，原节点继续运行。

- r447 是在 r446 活动集合变化后进行的一次独立只读重采，仍核对 query_start/xact_start、防止相同SQL重复执行造成误判；Docker exec 会话 **1140**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r447/`。它不改变任何门禁或停机状态。

- r447 额外重采也完成：两次UID扫描完整，但活动集合仍不稳定；3个初始/3个复核连接之间发生结束、新增或状态改变，`apply_committed`/新 `heartbeat_multi`/`catchup` 均为 unknown。证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r447/result.json`。这两次观察均不能授权停机，r430仍未执行。

- r446/r447 动态来源观察已归档宿主 `validation/evidence_internal_observe_r449/`，2文件、9,098字节，逐项SHA-256核对通过；两个活动集合均变化，不能据此停机。

- r450 只读补充采样已启动会话 **22662**，证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r450/`：分开记录单连接“同一次操作的瞬时来源”和整体活动集合是否稳定，始终固定 `stop_authorized=false`，没有改 r430。r447 已复核，三条初始连接全部变化，没有一条可据旧证据回标。

- r450 结果：整体 `active_set_stable=false`、`stop_authorized=false`；其中 PID3129771 的 catchup 在两次采样中同一操作、唯一源socket与后台worker身份得到瞬时确认；PID3114018 的 apply_committed 在复核时执行身份已变，仍 unknown，另一个连接已结束。证据 `/work/scale-e2e-v8/evidence/observe-internal-connections-r450/result.json`。单条确认不是预检放行，r430未执行。

### r452 全新节点本地准备进行中

`validation/prepare_node63_r452.py` 使用私有 `/work/pg-install-r428-isolated/bin`，只在专用容器创建之前不存在的 node63，使用新节点名 edge63-recovery、端口18763；不发起控制组投票成员加入、不修改现有节点配置。脚本检查目标目录和本机TCP/专属Unix socket未被占用；它以 r419 和 r429 实际 PASS 为前置，不依赖未执行的r430。已启动 postgres 用户 Docker exec 会话 **53085**，证据 `/work/scale-e2e-v8/evidence/prepare-node63-r452/`。运行时可能已创建目录或启动进程；接手必须先核实实际进程、result、PGDATA及 CLI 阶段，绝不重跑 initdb 或删除部分目录。该节点与原集群二进制版本不同，未做节点兼容/数据成员加入验收，不能直接当作投票成员或用于业务。

- r452 会话53085已结束，首次 `prepare-node` 在创建PGDATA前失败：节点3为控制leader、稳定配置913/[1,2,3,47]，但 `quorum=false`；没有发起新成员变更。原日志 `/work/scale-e2e-v8/evidence/prepare-node63-r452/first.log`，结果 JSON 的 first 返回码非0。该失败是正常扩容预检失败，不可称为已准备或已加入；先核对 node63 确实不存在及控制组原因，再按相同参数续做；不得覆盖旧证据。

- r453 控制组现场观测已启动，会话 **62550**，证据 `/work/scale-e2e-v8/evidence/control-quorum-observe-r453/`；检查1/2/3/47 的实际配置、实时多数派提示、三类未决项以及node63目录是否存在，不发成员变更。r452 尚未初始化目标，能否同参重试应以该新观察及原阶段为准。

- r453 已观测1/2/3/47控制组均稳定、commit/applied921、leader3/term392；leader 的近期 durable quorum 提示仍 false，node63不存在。4节点日志近期均有 group0 合并心跳 lock timeout，尚不能从日志单独推断持久化故障。r454 正以会话 **24699** 对leader的真实 quorum 状态做6次短间隔观测，仅查询不发变更；证据 `/work/scale-e2e-v8/evidence/control-quorum-sample-r454/`，不绕过门禁。

- r454 六次对 node3 采样均为 `quorum=true`、leader term392、commit/applied921；r452 的 false 是先前实际观测，不予抹除。对应证据 `/work/scale-e2e-v8/evidence/control-quorum-sample-r454/result.json`。四节点均有过合并心跳 lock timeout；尚未确认具体持锁者，不可推定唯一根因。

### r455 原参数本地准备续做中

鉴于 r452 未创建目录且 r454 随后六次实际采样 quorum=true，`validation/prepare_node63_r455.py` 已启动 Docker exec 会话 **7804**；证据 `/work/scale-e2e-v8/evidence/prepare-node63-r455/`。CLI 使用相同 node63/18763、独立安装树和管理入口，不跳过 quorum、身份或兼容性检查；只做本地不投票准备，尚无实际通过结果。可能已创建目录；不要重复 initdb 或覆盖日志。

- 控制心跳源码审查仅提出待验证的潜在瓶颈：空心跳在同组 transition 锁内反复做身份历史及已提交前缀验证，可能引发300ms锁等待；r453/r454尚未证明具体持锁者。不得据此放宽多数派、超时或生成ACK，未对这部分代码做修复。

- r455 最新一次进程检查：容器内脚本 PID3131456 存活，evidence目录已创建，node63 PGDATA当时尚不存在，正在CLI前置检查。此状态会变化；不能根据此旧快照重跑脚本。

- r455 最新观察：`prepare-node` 首次返回码0，`/work/scale-e2e-v8/node63` 和 postmaster.pid 均已存在；脚本仍运行，正进行身份核验/相同参数重复准备。绝不能重新 initdb、删除目录或把首次0当成已加入投票组。

- r456 实际读取 postgres 用户 `/proc`：node63 postmaster PID3132105 的可执行文件以及 pg_raft.so、pg_partdist.so 的实际映射均为 `/work/pg-install-r428-isolated/`，证据 `/work/scale-e2e-v8/evidence/node63-runtime-observe-r456/result.json`。这证明该新进程加载私有副本，不证明成员加入或正常业务；旧node48未重启。

- r455 最终 PASS：node63 使用非默认名称 edge63-recovery 和端口18763完成首次准备；相同参数返回 already_prepared，节点号/身份和继承的超时配置核对通过；协调者的 node_map/Citus 未登记63；控制组本地角色 follower/term0、身份 not_admitted。它未加入集群。r452 首次 quorum=false 预检失败仍保留。没有重启旧node48、没有向旧安装树写入。

- r452–r456 的首次预检失败、六次多数派采样、实际准备与重复准备和私有库映射已归档 `validation/evidence_normal_newnode_r457/`，8 文件，逐项 SHA-256 核验通过。兼容性审查表明现有 CLI 和服务端格式检查不能证明不同扩展二进制及补丁的兼容性，不能因为检查通过就直接把 node63 加入旧构建集群；正只读评估能否使用旧集群同构建的新独立节点，避免停启既有节点或放宽检查。

- 四个现存投票节点1/2/3/47的实际 Raft、PartDist、Citus 映射 inode 与共享路径均一致；Raft、PartDist 的共享文件 SHA-256 均与 r357 构建一致。计划仅读取旧安装并复制到新私有目录 `/work/pg-install-r458-legacy`，为另一个全新节点准备同构建环境，保留63。r458 脚本第一次因生成时语法错误而在任何操作前退出；修正语法后才可尝试，必须检查目标路径不存在。

- r458 修正后已通过 Python 语法检查并启动，Docker exec 会话 **62270**，运行证据 `/work/scale-e2e-v8/evidence/isolated-runtime-r458/`。该脚本仅读共享安装、写独立目录，不启停节点；接手先检查会话和结果，不要覆盖或重跑目标目录。

- r458 已结束并 PASS；新目录与旧安装的 PostgreSQL 程序、Raft/PartDist/Citus 库、完整扩展安装 SQL 均按字节核对，pg_config 指向新目录。只读复制没有重启现有节点；node63 仍保留。准备了 `validation/prepare_node64_r459.py`，用于新节点 edge64-legacy、端口18764、本地目录 node64；尚未运行，运行前必须核实目录和端口，并保留其原始结果。

- r459 已启动 Docker exec 会话 **90532**，证据 `/work/scale-e2e-v8/evidence/prepare-node64-r459/`；在本地执行正式 prepare-node 和相同参数重复准备，不加入投票组。它可能已创建 PGDATA，接手必须先检查实际进程和 result.json，不能重复 initdb 或删除目录。

- r459 运行中观察到 node64 目录已存在；result.json 当时尚未生成，首次 prepare-node 是否成功仍未知。已准备 `validation/compare_newnode_sql_r460.py`，仅在 r459 最终通过后对比现有投票节点与64的 partdist/shardpg 函数定义和扩展版本；尚未运行。不能对64重新初始化或直接假定其完成。

- r459 最新结果：首次 prepare-node 返回码0，node64 postmaster PID3135265 已运行；脚本仍在做身份与重复准备核验，尚未给出整体 PASS。node64 未被证明已加入集群；不得重新初始化。

- r459 已结束且整体 PASS：64/edge64-legacy/18764 首次准备和同参 `already_prepared` 通过；身份 not_admitted，管理节点元数据未登记64，继承的超时配置符合既有集群。下一步核查函数定义、实际已映射库、预检和正式成员加入；尚不能声称扩容完成。

- r460 SQL 函数与扩展版本只读比较已启动，会话 **76369**，证据 `/work/scale-e2e-v8/evidence/compare-newnode-sql-r460/`。`complete` 不等于 `exact_match`，有差异必须分析。对于后续 add 请求，确定性操作键来自 64 的原 cluster_uuid/node_id/incarnation；结果未知应保留原请求身份并查询 operation-status、控制成员请求及各节点实际状态，不得重建节点或生成新身份。退休 node51 无需为了加入而停止。

- r460 已结束：所有节点扩展版本一致，但64与当前投票节点有两个真实生产函数定义不同：`partdist.drop_local_replicas(integer,bigint[],text[])`、`partdist.prepared_branch_decision(oid,bigint,bigint)`；其余缺少的3项是旧测试诊断函数，47另有2项诊断函数。应检查真实差异并为新节点应用经核对的现有修复，再重新比较；不能将 `exact_match=false` 当作通过，不能改身份或元数据伪造成功。当前尚未运行 add-node。

- r461 正在只读保存这两个生产函数在四个投票节点和64的差异，会话 **3035**，证据 `/work/scale-e2e-v8/evidence/diff-newnode-sql-r461/`。未改任何 SQL 函数或成员配置；须先检查其结果和源码才能决定如何处理。

- r461 完成：四个投票节点对这两个函数定义完全一致。`drop_local_replicas` 两侧都首先无条件报错，64多出的旧清理代码不可达；`prepared_branch_decision` 64仍对全部 PREPARE 逐条打开物理记录，投票节点是 r370 优化后的精确选中 PREPARE 读取。差异的原始 SQL 和 diff 均保留；这不是 SQL 精确匹配，尚未更改或加入64。

- r458–r461 的私有安装、64 准备、SQL 对比与生产函数差异已归档 `validation/evidence_legacy_newnode_r462/`，13 文件，逐项 SHA-256 核验通过。r460/r461 均已结束；没有正在运行的管理请求。

- 已启动 r463 正式 `add-node --check`，Docker exec 会话 **46956**，证据 `/work/scale-e2e-v8/evidence/precheck-node64-r463/`。只运行产品预检，没有发起成员加入；Raft 状态查询可能触发正常恢复。当前已知 SQL 定义差异仍未消除，即便预检通过也不能称 SQL 已一致或自动认定正式加入安全。

- r463 已结束，产品预检返回0并 PASS，但它没有检测出 r460 的两项生产函数定义差异，属于现有兼容性检查局限，预检通过不能单独证明补丁匹配。还未发起正式 add-node。当前新版工作区 SQL 需要旧库没有的候选函数，不能直接安装；拟仅在未加入的64执行受控旧版 SQL 补丁，使其与四个现存投票节点一致，并如实将这一步报告为额外升级步骤，不称为纯自动准备验收。

- r464 已启动会话 **54276**，证据 `/work/scale-e2e-v8/evidence/align-node64-legacy-sql-r464/`：先确认64未加入、两函数与 r461 旧值相同及四个投票节点定义/属性一致，随后仅对64在单个事务内关闭 Citus DDL 传播并安装那两个旧版一致的函数定义，不改身份、数据和成员集。接手须读取 `commit_started` / `commit_returned` 并核查实际定义；结果未知时不能简单重复。该手工版本对齐暴露自动预检/安装缺口，不能宣称自动流程已完全通过。

- r464 已结束并 PASS，事务提交已返回；64 两函数与四个投票节点一致，保留前后函数文本和哈希。此为额外的显式旧版 SQL 版本对齐，产品预检本身未发现差异；不能把 r459 宣称为自动完成了补丁同步。尚未发起 add-node。

- r465 对对齐后的全部函数定义做再次比较，已启动会话 **19564**，证据 `/work/scale-e2e-v8/evidence/compare-newnode-sql-r465/`。诊断辅助函数的差异仍会使全量 exact_match=false；必须逐项确认只剩已知诊断差异，不能把 false 直接当通过。

- r465 已结束：对齐后64的生产函数定义与3一致，剩余仅3个现场诊断函数缺失，扩展版本一致；47额外有2个诊断函数。重新检查1/2/3/47/64实际 postmaster 可执行文件及 Raft、PartDist、Citus 映射 inode，与各自路径和两套安装的对应 SHA-256 均一致。该检查不证明任意第三方构建兼容。

- r466 已启动正式 node64 `add-node` 脚本，会话 **82601**，证据 `/work/scale-e2e-v8/evidence/admit-node64-r466/`。脚本保存由节点64原 identity 派生的 operation_key，并先核对现有稳定成员与64尚未登记；提交前写入 `request_started=true` 和 `result_unknown`。接手必须检查脚本进程、result.json、原始日志、operation-status 和各节点成员状态；如果调用超时/断线/返回非0，不得认定未执行，也不得重建节点或生成新身份。脚本不会自行在结果未知时重发请求。

- r466 目前观察 `request_started=true`、`request_returned=false`，四个旧节点的成员预核对已完成；原操作键 `add:1dd4d518-2667-43e5-848c-a9fed74262ae:64:729dc696-79a1-41b7-817f-77edd7c7ce64`。现阶段 CLI 可能仍在预检，也可能已提交成员操作，只能标为结果未知，不能重复提交。

- r463–r465 原预检通过但漏检、明确的目标 SQL 对齐、对齐后差异已归档到 `validation/evidence_legacy_alignment_r467/`，8 文件 SHA-256 验证通过。r466 仍在执行，未将其进行中的结果当最终证据归档。

- r466 日志最新已到“正在执行入簇”；基础连接、版本对象、双向连接和当前多数派预检通过。调用仍未返回，服务端变更可能已开始；操作键仍为上文同一值，必须等结果或查询实际状态，不得发新身份请求。

- 新增 `pg-partdist-src/docs/SHARDPGCTL_SCALE_GUIDE.md` 中的 2026-11-09 兼容性限制说明：真实预检未识别 SQL 定义差异，扩展版本和对象不能证明已加载库及补丁一致，且新版 SQL 不能独立安装到旧库。该说明是遗留问题记录，不是修复或部署许可。

- r468 已启动原 operation-key 的 `operation-status` 观察，会话 **85294**，证据 `/work/scale-e2e-v8/evidence/observe-add64-r468/`；它不发起重试。原 add-node r466 会话82601仍在运行；状态查询结果不能单独代替各节点实际成员状态。

- r468 已结束，协调者日志确认原操作已记录：`confirmed_stage=intent`、`attempted_stage=address_registered`、`outcome=unknown`；原 stage UUID `e0da0519-528e-4319-8270-c12c312cba50`，address UUID `ef7dcf5d-4c07-4dd6-bdd3-d2a56ba078f4`。此为观察时的管理日志，不核验当前共识。r466 仍运行，切勿并发重发；须等待其返回后再查原 UUID 的 Raft 状态。

- r466 会话82601已结束、返回码1，保留 `/work/scale-e2e-v8/evidence/admit-node64-r466/add-first.log`。服务端报告 `passive control-prefix catch-up` 安全暂停：目标 commit/applied=56，required_commit=923，目标配置0，required_config=913，身份 not_admitted；结果不能算扩容通过。须检查当前 leader、原 stage/address UUID 和实际各节点控制状态及目标日志，再在条件满足时用完全相同 host/port/name 续做原请求；不能创建新身份或覆盖首次失败证据。

- r469 已启动只读逻辑状态和原节点日志观察，会话 **78310**，证据 `/work/scale-e2e-v8/evidence/observe-passive64-r469/`；普通 Raft 状态接口可能触发已有状态校验或恢复。没有发起新的 add 请求。

- r469 已结束：1/2/3/47 均确认64的原身份处于 staging，地址18764，控制组稳定成员仍 `[1,2,3,47]`、commit/applied923、配置913；64尚 not_admitted，控制组 commit/applied 已从56推进至约124/123，说明正在追赶，但其本地旧配置尚非最终配置。不能把 staging 当投票成员，等待实际追至现有组并保持原 UUID 后续做。r469 的常规 `node*/log*` 探测未找到日志文件，日志实际路径需另外核实。

- r470 已启动会话 **18011**、证据 `/work/scale-e2e-v8/evidence/wait-passive64-r470/`，每15秒观察 leader3 与64的现有控制组状态，最多等待1200秒，不提交/重试任何成员操作；仅在目标身份进入 staging/active 且配置及提交/应用位置追平当时 leader 时标记观察通过。leader变更、访问失败或超时不能视为通过；状态函数可能做恢复。接手先检查脚本进程和结果，勿并发启动重复监控或入组请求。

- r470 第一轮到64的客户端连接超时（10秒），该轮没有获得可比较进度，监控仍按规则继续。连接超时不是节点损坏结论，也不是可以重试成员变更的证据。

- r470 的通过条件仅核对 node_id=64 及身份状态，并不逐字段复核原 incarnation/system_identifier；即使它通过，重发前仍须将目标完整身份与 r459 原记录核对，并由产品接口重验原请求。管理日志中 stage/address 的 unknown 不能单独作为已提交或未提交证明。

- r470 第4次观测已恢复正常连接：目标 commit/applied=173/172、配置153，leader仍为923/913，64身份 not_admitted。已有持续进度，但尚远未追平；监控仍在运行。首次10秒连接超时保留在原始样本中。

- r466 首次加入暂停、r468 持久管理记录及 r469 各节点状态已归档 `validation/evidence_admission_retry_r471/`，5 文件 SHA-256 核验通过。r470 持续采样的最终证据尚未归档。

- r470 第8次观测目标 commit/applied=222/221、配置153，leader提交924/配置913，64身份仍 not_admitted；追赶继续，尚不能进行成员切换。

- 已准备但尚未运行 `validation/resume_admit_node64_r472.py`：要求 r470 真正通过，并核对原 UUID、system identifier、genesis、操作键和现有稳定投票集后，才对原地址及名称发一次正式续做；非零或超时均保留未知结果，不自动重发。运行前须再核查 r470 结果和脚本实际内容；其前置要求 Citus/节点映射尚未登记64，若状态已改变须调查而不是强行修改。

- r470 第17次观测目标 commit/applied=387/386、配置370，leader提交924/配置913，身份仍 not_admitted，监控运行中。追赶没有停止，也没有发生投票成员切换。

- r470 第25次观测目标 commit/applied=486/485，leader提交924，身份仍 not_admitted；后续进度以实时 result.json 为准。

- node64 的实际服务日志为 `/work/scale-e2e-v8/node64/shardpgctl.log`；尾部可见历史控制分区路由记录正在应用，另有一次 `pg_raft_reconcile_group_allocations(32)` 语句超时和客户端连接重置。仅凭这些日志不能认定追赶慢的唯一根因；应保留日志并结合实时进度。

- r470 第32次观测目标 commit/applied=552/550、leader提交924，监控还在运行，尚未达到续做条件。

- r470 第37次观测目标 commit/applied=634/633、leader提交924，身份未获投票权；仍需等待最终配置和进度一致。

- 为监控可能在20分钟内尚未追平的情况，已准备但未运行 `validation/wait_passive64_r473.py`：仅在 r470 已结束且未通过时开始另一段观察，仍不发成员变更。未运行的 r472 已调整为接受 r470 或 r473 任一真实通过，并继续完整身份和原操作键检查。不得并行启动两个观察或把监控超时当作追平失败/成功。

- r470 观察至约1122秒时目标 commit/applied=769/769、leader提交924，仍有缓慢进展；目标日志仍可见历史分区路由应用。监控到自身限时可能先退出，并不终止节点后台复制；若 r470 未通过退出，确认其已结束后使用 r473 延续观察。

- r470 已达到自身 1200 秒观察时限并退出，`passed=false`、56次采样；最后目标约776、leader924。只是观察窗口结束，原节点后台仍继续追赶，不能称已追平或认定追赶必然失败；r473 尚未启动。

- r473 已启动会话 **55215**，证据 `/work/scale-e2e-v8/evidence/wait-passive64-r473/`，顺序延续只观察控制前缀追赶，不提交或重试管理请求。r470 会话已结束；实际最新状态以 r473 的 result.json 和进程为准。

- r470 的56次采样、首次连接超时和观察窗口结束已归档 `validation/evidence_passive_wait_r474/`，SHA-256 核验通过。r473 继续运行，不能将 r470 的 `passed=false` 改写为通过。

- r473 第17次观测目标 commit/applied=916/915、leader提交924；仍未通过，须等待目标配置、身份状态及应用位置一并匹配。

- r473 后续观察：目标 commit/applied=924/924、配置913/term392、voters `[1,2,3,47]`、learners空、身份 staging，与当时3的成员视图一致；但 3 已是 follower、控制 leader 已变为1/term393，r473 固定要求3为leader，因此仍不能标记通过。此时须改为核对当前实际 leader1、再对照64的完整身份和配置；不能修改 r473 的旧证据以制造通过。

- 由于 r473 不会跟随 leader 变化，已向本次专用观察脚本 PID3145344 精确发送 SIGINT；会话55215以130结束，数据库进程未停止。原 result.json 保留 KeyboardInterrupt、历史样本和未通过状态。接下来新建基于实际 leader 的独立观察，不能把 r473 的中断改成通过。

- r475 当前 leader 检查已启动，会话 **83336**，证据 `/work/scale-e2e-v8/evidence/verify-passive64-r475/`；查询控制 leader、目标、再次确认 leader，核对原完整身份/地址及实际配置和提交应用位置，不发成员请求。r472 的准备条件现在接受 r475 的实际 PASS；两脚本都不会把 r473 的中断写成通过。

- r475 已结束并 PASS：按当前实际 leader 检查其前后任期、目标原 system identifier/incarnation/genesis/地址、staging身份及相同稳定配置、目标 commit/applied ≥ leader 位置。仅证明当时可以继续原请求，未证明成员加入完成。下一步检查并启动 r472 原请求续做。

- r472 已启动原身份/原地址正式续做，会话 **86157**，证据 `/work/scale-e2e-v8/evidence/resume-admit-node64-r472/`。接手先查 `request_started`/`request_returned`、实际进程与同一 operation-key，不得并发重试或重建节点；返回非0、超时或连接断开仍需调查原请求的真实状态。

- r472 已核对四个原成员并启动原 add-node CLI；最新 `request_started=true`、`request_returned=false`，operation-key 与 r466 完全相同。命令尚未返回，当前结果未知。

- r476 已启动对同一原操作键的 `operation-status` 查询，会话 **61372**，证据 `/work/scale-e2e-v8/evidence/observe-add64-r476/`；原续做 r472 仍在运行，不发起新变更。管理记录不能单独代表实时成员配置。

- r476 查询结束：原操作的管理日志 `confirmed_stage=address_registered`，最新尝试 `learner_ready`、结果 unknown；已持久分配 learner UUID `964eb158-be54-48eb-b142-fc445206e379` 和 promote UUID `9085b244-b5d3-4638-9d1d-8c8ef626c30a`。只表示原阶段已进入，不能认定 learner 已提交或最终投票配置；r472 仍运行，不得并发重试。

- r473 观察因 leader 切换而人为中断、r475 当前 leader 追平核验通过、r476 原操作阶段观察已归档 `validation/evidence_dynamic_leader_r477/`，4文件 SHA-256 核验通过。r472 尚无最终结果。

- r472 会话86157已结束、返回码1；数据库在 `shardpg.sync_node_metadata` 中报告 `target has not applied the committed stable control membership`。它已推进到元数据同步，因此成员切换可能已部分或完全提交；不能假定64仍是旧 staging 状态，也不能直接重跑有旧前提的 r472。须先核对各节点真实 stable/JOINT 配置、learner/promote 原 UUID 状态、目标应用位置、Citus/node_map 和原操作记录，再设计使用相同请求的续做。

- r478 成员、原 learner/promote UUID、身份和 Citus/node_map 状态观察已启动，会话 **53558**，证据 `/work/scale-e2e-v8/evidence/observe-admission64-r478/`。这是生产状态读取，可能触发正常恢复，不发新的管理请求；接手先查结果及其进程。

- r478 已结束：1/2/3/47/64 全部显示 control stable 配置928、commit/applied928、voters `[1,2,3,47,64]`、learner空，64原身份 active；原 learner UUID `learner_committed`/926，原 promote UUID `final_committed`/928（这是各节点本地观察）；64的 node_map 已 active，显示名为空，Citus 18764 尚未登记。说明真实控制成员切换已发生，但扩容未完成；下一步须用同一请求继续 Citus 登记/显示名，不能按未加入旧状态重做。

- r479 已启动原操作的元数据阶段续做，会话 **62608**，证据 `/work/scale-e2e-v8/evidence/resume-admit-node64-r479/`；它前置核查 r478 的五节点 FINAL 和原 promote UUID，保留64原身份，并且只发同一个 add-node 请求。接手须先查 `request_started`/`request_returned`、进程和操作记录，禁止并发重试或新建身份。

- r479 最新 `request_started=true`、`request_returned=false`，已核对四个既有成员；原操作 CLI 仍在执行，结果未知。

- r472 元数据同步暂停与 r478 对五节点控制 FINAL 的观察已归档 `validation/evidence_admission_final_r480/`，3文件逐项 SHA-256 核验通过；r479 当前结果仍在容器原目录，尚未作为最终证据归档。

- r481 原操作状态查询已启动会话 **78468**，证据 `/work/scale-e2e-v8/evidence/observe-add64-r481/`；它不发起变更，r479 仍在运行。

- r481 已结束：协调者持久管理记录显示原 add 操作 `confirmed_stage=complete`、`outcome=confirmed`、`metadata_verified=true`。这是管理记录证据，r479 CLI 仍在运行，显示名和各节点实际 Citus/映射、返回码、重复请求仍须核验；不能仅凭该记录宣称全部验收完成。

- r479 已结束且 PASS：原 add-node CLI 返回0，输出 Citus coordinator/register/sync `observed_committed`、`metadata_verified`、`joined`，并给64命名 edge64-legacy（control index929）；脚本在1/2/3/47/64核对 stable voters `[1,2,3,47,64]`、64 active 和 prepared/pending/协调登记为0。必须进一步核对五节点实际 node_map/Citus 和原参数重复调用；这次新节点准备曾需要额外旧版 SQL 对齐及两次带证据的续做，不能称为默认全自动一次成功。

- r482 已启动最终元数据和幂等核验，会话 **38495**，证据 `/work/scale-e2e-v8/evidence/repeat-admit-node64-r482/`；在五节点核对 FINAL、64原身份、node_map名称/Citus记录、未决事务后，仅按原参数重复已成功请求一次，再核对同样状态。接手先看进程及 `repeat_started`/`repeat_returned`；重复请求已发出但无结果时不得并发再发。

- r482 的重复前五节点状态核验已通过：FINAL、64原身份、edge64-legacy、Citus active primary 和 prepared/pending/协调登记均符合预期。原参数重复调用已发出（`repeat_started=true`），尚未收到结果，不得再次并发发起。

- 64 目前是控制组投票成员并已完成节点登记，但本次未向64迁移任何业务分片；已经验证的真实迁移是此前51→47且目标47本来承载其他分片。不能把这两段分别通过写成“新节点64完成业务迁移”或无暂停的一次性闭环。

- r479 正式成功的命令输出/五节点成员和事务核验、r481 管理日志状态已归档 `validation/evidence_node64_join_r483/`，4 文件逐项 SHA-256 通过。r482 重复请求仍在运行中。

- r482 已结束且 PASS：五节点在重复请求前后均为 stable `[1,2,3,47,64]`、64 原身份 active、node_map 显示 `edge64-legacy`、Citus active primary 记录唯一，prepared/pending/协调登记均为0；原参数重复 add-node 返回0。首次加入需额外旧版 SQL 对齐、首次控制前缀追赶暂停及成员 FINAL 后元数据暂停，原操作续做最后成功。此次没有把业务分片迁移到64；不可写成一条命令自动完成完整扩容迁移缩容。

- r482 重复前后五节点核对与重复命令日志已归档 `validation/evidence_node64_repeat_r484/`，2文件 SHA-256 核验通过。r479/r482 均已结束，目前无测试控制脚本运行；保留 node63、node64 和所有既有夹具数据。

## 2026-11-09 正常扩容竞态修复（进行中）

- 已核对当前分支、容器身份和 r479/r482 证据。针对 r472 已复现的 FINAL 提交后目标尚未应用即启动 Citus 同步的问题，在 `pg-partdist-src/sql/node_admission.sql`、`sql/pg_partdist--1.0.sql` 和 `sql/scale_operations.sql` 的 `shardpg.add_node` 中增加最多120秒的目标 FINAL 配置等待：核对完整节点身份、active/local_voter、双方 stable 配置/成员及目标已提交并应用 FINAL index，然后仍调用原有 `sync_node_metadata` 独立复核。目标身份不符立即停止；没有更改任何成员或关闭门禁。
- 此改动不解决 r466 的首次历史追赶超过120秒、CLI默认300秒与各阶段预算不一致、直接调用 sync 时不等待或动态库 ABI 检查缺失；这些继续如实记录。三份定义一致性测试通过；新增 CLI 阶段诊断测试通过。真实数据库运行路径尚未验证，不得称最终修复通过。
- 操作边界披露：一次 Python CLI 单元测试（82项）误在宿主机运行，使用 `tempfile` 创建并自动删除 `/tmp` 临时目录，initdb/pg_ctl 调用被测试模拟，未启动数据库；未操作其他容器或现有 PGDATA。已告知用户；后续验证仅在指定容器内进行。原共享安装 r359 历史问题仍按上文记录。
- 已在指定容器内重跑 CLI 单元测试，会话 **50474**，使用 fixture 目录作为 TMPDIR，结果尚未返回。新 SQL 等待逻辑尚未安装到任何测试数据库。
- r485 已启动会话 **66035**，证据 `/work/scale-e2e-v8/evidence/compile-admission-r485/`；在未加入的测试 node63 上以禁 Citus 传播的事务编译三份一致的实际函数定义，随后回滚并确认旧定义恢复。它只验证 PostgreSQL 编译与事务回滚，不测试等待行为；接手先查会话及 `rollback_returned`。
- 容器内 CLI 单元测试会话50474已结束，82项通过；r485 会话66035已结束且 PASS，回滚后确认 node63 的旧函数定义恢复。新 SQL 仍未持久安装到测试投票节点，也未验证运行行为。
- 已准备但尚未运行 `validation/install_admission_r486.py`：仅在原操作完成、五个测试节点身份/PGDATA/VACU/未决事务及无活动扩缩容请求检查通过后，对1/2/3/47/64分别本地事务安装单个新的 `shardpg.add_node` 定义，关闭的是该事务的 Citus DDL 传播，不关闭 VACU；记录原定义、权限、逐节点 commit 开始和返回。五节点非原子，若结果未知必须核查原节点实际定义，不能盲目重跑。计划随后对已完成的64原请求执行正常重复，验证新函数实际运行，但该测试不能证明目标落后→追平分支。
- r486 已启动会话 **5642**，证据 `/work/scale-e2e-v8/evidence/install-admission-r486/`。脚本可能已提交部分节点，接手须检查每个节点的 `commit_started`/`commit_returned` 和实际函数，禁止重跑脚本或在混版状态启动管理请求。
- r486 已结束且 PASS：五个专用测试节点均检查了身份、PGDATA、原操作完成、VACU开启、未决事务、活动管理请求和旧函数一致性；分别仅替换单个 add_node 函数并核验权限和定义一致，所有 commit 返回。未修改共享安装目录、node48 或其他 PGDATA。仍未运行新函数的实际 add-node 测试。
- r487 已启动会话 **62062**，证据 `/work/scale-e2e-v8/evidence/repeat-admit-node64-r487/`；使用原64已完成操作再次走实际新 add_node 代码，核对重复前后五节点配置/名称/Citus/未决事务。若 `repeat_started=true` 而未返回，不能并发重复；即使通过也只证明目标已追平时的即时路径及幂等，不证明落后→追平。
- r486 安装及 r487 启动后，为避免把本地 coordinator 应用状态说得过强，源码中的等待注释已改为“目标应用 coordinator 已提交的 FINAL 配置”；与测试节点上的函数仅该注释不同，执行逻辑未更改。r485/r486 中保存的是修改注释之前的源码哈希；报告测试覆盖时须说明此区别，不能声称当前源码字节与安装版本完全一致。
- r487 已结束并失败，CLI 在 control_quorum 预检报告 leader1 的近期多数派应答 false，明确未发起新的成员变更；因此新 add_node 等待代码未运行。记录 `/work/scale-e2e-v8/evidence/repeat-admit-node64-r487/repeat.log`。需先观察实际 leader/多数派及节点状态，确认恢复后再以同一已完成请求续测；不得覆盖原失败证据。
- r488 已启动会话 **44164**，证据 `/work/scale-e2e-v8/evidence/observe-quorum-r488/`；对协调节点控制组做6次活跃多数派与任期观察，不发成员变更；结果只能说明采样时状态。
- r488 已结束，6次采样均显示 leader1/term393、commit/applied929、quorum=true；这不抹除 r487 当时的 false，也不保证后续时刻仍可用。新函数正常路径仍需使用原已完成请求续测。
- r489 已启动会话 **52481**，证据 `/work/scale-e2e-v8/evidence/repeat-admit-node64-r489/`；它保留 r487 失败、先核验6次实际 quorum 和五节点状态，再对64同一已完成原操作做一次正常重复。接手先检查 `repeat_started`/`repeat_returned` 和进程；不发并发请求。此测试即使通过也仅覆盖目标已追平的路径，不证明等待分支。
- 容器内安装/升级 SQL 一致性单测会话 **71278** 已启动；该静态单测不连接数据库，不应等同于实际行为验证。
- 会话71278已结束且通过。r489 五节点重复前状态检查通过，`repeat_started=true`、`repeat_returned=false`，原操作 CLI 仍在运行；不得并发重复。
- r489 日志显示新一轮预检通过并正在执行服务端入簇；协调节点 pg_stat_activity 观察到该 add_node 调用 active、Extension wait。此为运行中观察，不能推断阶段完成或发起重复请求。
- r485 编译回滚、r486 五节点函数安装、r487 control_quorum 首次失败与 r488 采样已归档 `validation/evidence_admission_sql_r490/`，8文件 SHA-256 核验通过；r489 尚在运行，其最终证据未归档。
- r489 会话52481已结束且 PASS：在新函数安装后的真实五节点集群里，同一64原 add-node 请求成功返回，重复前后成员、原身份、名称、Citus和未决事务均核对一致。源码与测试安装定义只差注释。该结果覆盖目标已追平时的新代码即时路径及幂等；不能证明 FINAL 先落后后追平、120秒超时或故障安全。
- r489 真实重复加入及五节点核验已归档 `validation/evidence_admission_newsql_r491/`，2文件 SHA-256 核验通过；所有 r485–r489 会话均已结束。
- r492 已启动会话 **84014**，证据 `/work/scale-e2e-v8/evidence/verify-postjoin-vacu-r492/`：64加入后通过协调节点读取先前已提交的两组业务键，在单个 VACU 事务内修改后回滚、复核原值和五节点事务收尾，不执行新业务 COMMIT。接手先检查 `transaction_started`、`rollback_started`、`rollback_returned` 和活跃进程；任何断线或未知结果先查原事务/未决状态，不能重复事务制造通过。
- r492 最新已完成五节点前置状态查询，正在执行协调节点的首次业务 SELECT（第6个调用），尚无 `transaction_started`，尚未开始 UPDATE/ROLLBACK。此 SELECT 本身可能触发 VACU 读事务和后台收尾；进程仍在运行，不能并发重试。
- 对协调节点 pg_stat_activity 的一次观察显示 r492 首次 SELECT 在 Extension wait 活跃超过130秒；这不能单独证明与 r417 的精确决议读取延迟为同一根因。SQL 有300秒语句超时，当前不得重发；如果失败须保留原查询事务与后台收尾状态。
- r492 首次读取最终返回正确，两条业务摘要吻合，耗时约154.50秒；两个 UPDATE 各影响1行，原 ROLLBACK 已返回（`rollback_returned=true`）。目前正在进行回滚后的 SELECT，尚未验证原值或最终未决事务清零；进程仍在运行，不应重复该事务。
- r492 回滚后的 SELECT 一次观察持续约168秒、处于 Extension wait；尚无结论。它与首次 SELECT 的长延迟均属真实正常业务体验问题，根因尚未证明。
- 后续只读观察发现 node47 上当前只读事务155660的 `dtx_coordinate` 与 `dtx_status(102013,155660)` 运行，另两个 `dtx_record_commit` 调用在等待协调内部持有的 advisory 锁，调用参数出现CTS 4400046/4400047。只能证明该次慢读涉及决议链与锁排队，不能据此断言两种CTS均已持久或断言决议冲突；不得手动释放锁、清理事务或重做查询，待原请求完成后核查持久决议。node3/47 日志有合并心跳/append lock timeout，但因果未证明。
- r492 已结束并 PASS：首读154.50秒，两个 UPDATE 分别10.54/19.21秒，ROLLBACK 12.83秒，回滚后读取262.52秒；两组原业务行摘要一致，五节点 prepared/pending/协调登记最终全部归零。存在严重可用性/性能问题，慢读的内部具体耗时点尚未定位；同 xid 不同 CTS 目前仅为并发调用参数，`dtx_record_commit` 源码先取事务锁并在已有终局时返回原 CTS，不可据此断言出现两个持久决议。本次未提交新的业务写入，也不证明64承载业务副本。
- r492 原只读事务155660的3/47 SQL 投影均显示 COMMIT/CTS4400046，另一个4400047仅为并发调用参数，原 prepared 为空；投影可重建，单凭它不能证明持久终局。r493 会话 **85950** 正检查原事务的 `dtx_peek(102013,155660)` 及投影，不发新决议或重复原事务；生产读取可能校验、同步或修复磁盘，不能称物理只读。证据 `/work/scale-e2e-v8/evidence/observe-read-outcome-r493/`。
- r493 已结束：node3 与47的生产 `dtx_peek(102013,155660)` 分别返回 COMMIT/CTS4400046，且已通过对应已提交描述符及选中 ParWAL 校验；两者原 prepared 为空。查询结果支持该原终局，不证明扫描边界外、未提交尾部或真实断电下的唯一性；4400047 仍只是并发调用参数。读取延迟根因未确定。
- r492 两次真实读取、回滚和五节点事务收尾与 r493 原决议核验已归档 `validation/evidence_postjoin_vacu_r494/`，2文件 SHA-256 核验通过。r492/r493 均已结束，无正在运行的测试控制脚本。
- r495 已启动会话 **75676**，证据 `/work/scale-e2e-v8/evidence/measure-dtx-refresh-r495/`；识别102013当时唯一leader后，仅对原155660的已有终局、已提交位置和 `dtx_refresh_required` 做顺序计时，不调用可能仲裁决议的 dtx_status、也不重发业务。生产读取/刷新可能修复投影或同步文件，非绝对只读；顺序计时不能证明此前并发慢事务的唯一根因。
- r495 已结束且 `query_error=true`：当时102013唯一leader为47；读取已提交PLSN约2.96秒、原终局 dtx_peek 约3.68秒，而 `dtx_refresh_required(102013)` 在30秒 statement_timeout 下超时（57014，约30.81秒）。这确认独立刷新调用有明显耗时/等待，但尚不能区分复制认领等待、日志读取或 SQL 投影重建，也不能据此证明 r492 全部耗时的唯一根因。没有重发业务事务或决议。
- r495 实际顺序计时和 57014 原始错误已归档 `validation/evidence_dtx_timing_r496/`，SHA-256 核验通过；不能将 `complete=true` 当作所有查询成功。
- 另一次只读检查原 `/work/scale-e2e-v8/node47/server.log`：r492 慢读窗口 2026-11-09 14:35:00.575，独立调用 `dtx_status(102013,155658)` 明确报告等组102013复制认领位超过60秒，并记录当时 holder PID3162636。只能证明同组同期真实存在认领竞争，不证明155660或r495恰在等待同一认领，也不能断言 holder 的内部原因；原日志未修改。
- r497 会话 **67152** 正在目标确为102013 leader的隔离 node47 上做一次90秒上限的正常 `dtx_refresh_required` 调用，保存SQLSTATE、DETAIL和CONTEXT；它可能重建投影或同步文件，并非只读，但不提交新业务或决议。证据 `/work/scale-e2e-v8/evidence/observe-refresh-r497/`，不得并发重复；结束后须结合原后台会话及日志判定，不能自动归因。
- r497 已结束，实际刷新返回 true、耗时3.97秒；r495 的相同接口此前在30秒超时，表明耗时存在波动，但两次顺序观察仍不足以区分复制认领、日志读取或投影重建的耗时。r495失败不因此被覆盖，也不应再重复已有业务。
- r497 原始结果归档 `validation/evidence_dtx_retry_r498/`，SHA-256 核验通过。r495/r497 均已结束。

### 自动续做改动（未完成验证）

- 针对 r466 正常历史追赶超过120秒的实际暂停，`shardpgctl.py` 正在实现有预算的原请求自动续做：只接受 psql verbose 顶层 SQLSTATE55000、三种固定暂停文案及 DETAIL 中与初次目标完整身份推导的操作键完全一致，之后重新检查协调者/目标不可变身份、节点与成员能力、多数派和 Citus 连通性；重新发出相同 add-node SQL。网络断开、客户端超时、缺少/不符操作键及其他错误不自动重发。该机制不解决默认300秒无法覆盖20分钟历史追赶，`--timeout` 用作 add 服务端调用与重验的共同预算；其他阶段仍各自按参数限制。当前代码尚在审查，不能声称已验证完成。
- 在唯一授权容器内运行新的 CLI 单测，会话 **62120**；此前的实际 r489 成功只覆盖旧 CLI，不能作为自动续做代码已验证的证据。
- 会话62120已结束，容器内86项CLI单测通过，包括明确暂停与原key匹配才续做、身份变化/未知回复/预算耗尽不重发。自动续做尚未在真实暂停场景验证；接下来仅验证新CLI在现有64已完成请求上的正常兼容。
- 代码审查发现 `_confirmed_add_pause` 对“有效55000暂停+未带前缀的断线附加行”可能错误放行；该版本尚不安全，必须先收紧为严格可信的完整 stderr 文法并补测。r499（会话66688）在发现时已从五节点前置转为 `repeat_started=true`；试图只在发请求前中断的保护检查因状态已改变而拒绝，未发送信号。现有原请求可能已发，必须等待其结果、不可并发重发；测试使用的进程可能加载了修复前CLI，结果不能证明修复后的错误解析。
- 针对上述审查意见已在源码收紧：仅接受空 stdout、预期退出码和完整单行 PostgreSQL ERROR/DETAIL/可选 HINT/CONTEXT/LOCATION 顺序；任何未知/续行/断连信息、重复字段或模糊状态均停止。已增加无前缀断连、缩进续行、非空 stdout 等单测，尚未运行。r499 启动的 CLI 已在源码修改前加载旧版；不要把它的成功当作修复后的解析器验证。
- 容器内严格错误解析相关 CLI 全套单测已启动会话 **4225**；r499 会话 **66688** 仍可能在执行原请求，须分别查询，不得重复。
- 4225 已结束，容器内86项测试通过。随后审查发现空白 stdout 被 `.strip()` 误认为空，已改为严格空字符串并加入用例，需重新测试。r500 会话 **96352** 已启动，对未加入的隔离 node63 执行无成员/业务效果的合成 `RAISE`，用真实 psql verbose 输出验证解析器及附加断线行、空白 stdout 的拒绝；这是解析器测试，不是实际扩容续做验收。r499 仍需确认。
- r499 已结束且 PASS，但其 CLI 在严格解析修复前启动，只证明旧加载版本在已完成64上的正常重复，不证明新解析器。r500 合成 psql verbose 解析测试已 PASS；随后又修复 stdout 必须严格空、DETAIL 不允许重复 operation=，并让 CLI 在发送 add 前输出由原身份推导的操作键（明确不等于已登记）。新的 r501 解析测试会话 **57125**、容器内 CLI 86项测试会话 **13380** 正在运行；都不是实际暂停自动续做验收。
- r501 已 PASS：使用 node63 的合成 RAISE 获得真实 psql verbose 55000/DETAIL/HINT/CONTEXT/LOCATION 格式并验证严格解析，附加断连行、空白 stdout、错误操作键均拒绝；容器内 CLI 86项测试也通过。r502 会话 **21603** 已启动，在真实五节点上对已完成64重复原 add-node 以验证当前严格 CLI 的正常成功路径；接手检查 `repeat_started`/`repeat_returned`，不能并发重发。r502 即使通过仍不证明真实追赶暂停的自动续做。
- r502 CLI 启动后只读审查又发现 DETAIL 的第二个 `operation=` 前带逗号/分号时仍可能被接受；源码已改为统计全部 `operation=` 并补两个用例，未作为已发生生产错误描述。r502 加载的是此前版本，因此不能证明该最后修正；实际请求正在运行，不得中断后盲目重发。需要在容器重跑更新后的单测和合成解析测试，并再次单独验证最终CLI的真实正常路径。
- 容器内最新 CLI 单元测试会话 **10222** 正运行；r502 会话21603 仍须单独确认。源码在真实CLI执行中不可再随意变动而误称测试覆盖同一字节版本。
- 10222 已结束，容器内86项CLI单测通过；r504 使用 r501 捕获的真实 psql verbose 诊断及合成歧义变体核验当前解析器，PASS，包含不同行首/标点重复 operation、断连附加行、空白 stdout 和错误key，记录当前 CLI SHA。r502 已结束且 PASS：在真实五节点上对原64请求重复成功，前后实际状态核对通过；但其 CLI 在最后“任意位置第二个 operation= 拒绝”修正前加载，且没有实际触发暂停自动续做，不能称完全覆盖最终版本或真实暂停分支。当前无测试控制脚本运行。
- r499/r500/r501 已归档 `validation/evidence_cli_parser_r503/`；r502/r504 已归档 `validation/evidence_cli_resume_r505/`，逐文件 SHA-256 通过。不要把合成错误格式测试写成真实成员追赶暂停续做的端到端通过。
- 为实际验证正常历史追赶暂停后的自动续做，正在评估在同一个容器中新建节点65。`validation/prepare_runtime65_r506.py` 尚未运行：拟复制既有隔离旧版私有运行时到全新目录，只在新副本的扩展安装 SQL 合入已验证的三项兼容函数（两个既有旧版补丁和当前 add_node），以避免重启现有节点或混用新旧 DSO；这是旧构建兼容测试包，并非当前完整源码/DSO发布包。须先审查复制/打包及容量、实际身份和输出后才可执行；不得改写 `/work/pg-install` 或运行节点48。
- 容器内 CLI 最新87项单测通过，包括保留 psql 真实错误/退出码与严格自动续做分类；这些仍是组件测试。r506 增加五个实际投票 postmaster 映射 inode/哈希、私有路径、容量与缺失新候选符号检查，包内每个目标函数要求唯一并保留原后续 SQL；尚未运行。
- r506 已经只读审查包内3个函数定义唯一/边界、原 REVOKE、旧库无候选符号及新路径容量；会话 **89314** 已启动在新私有目录创建测试安装，证据 `/work/scale-e2e-v8/evidence/prepare-runtime65-r506/`。它不会创建或启动 node65。结果未知时不得覆盖已有目标目录或重跑。
- r506 已结束且 PASS：新私有目录 `/work/pg-install-r506-legacy` 已生成，五个投票节点实际映射库与拷贝源哈希一致，私有完整安装 SQL 的 SHA256 为 `36af053e0da8f5e38042e9246c4bcc3253ca99bffe2335115eeac599b541dc07`；它是为当前旧DSO测试组合定制的安装包，不是 HEAD 标准构建。`validation/prepare_node65_r507.py` 已准备但未执行，创建前还须验证节点65历史、端口、身份与存储容量；任何已有目录必须保留。
- r508 已启动会话 **69278**，证据 `/work/scale-e2e-v8/evidence/preflight-node65-r508/`：在创建65前检查端口/套接字/PGDATA不存在、五节点身份/配置及事务、唯一leader近期多数派、65历史/元数据冲突、磁盘容量和测试包SHA。状态读取可能做正常恢复；它不创建节点。r507 尚未启动。
- r508 已结束且 PASS。r507 已启动会话 **72535**，证据 `/work/scale-e2e-v8/evidence/prepare-node65-r507/`：用 r506 旧构建兼容测试包和非默认节点名 edge65-retry/18765 创建并重复核对全新65，仅做本地准备，不主动入投票组；运行中可能已创建 PGDATA，接手先检查进程、result/日志和实际路径，不能重跑 initdb 或删除现场。
- r507 运行中观察到 `/work/scale-e2e-v8/node65` 已创建，专用 postgres PID3176550 使用 r506 私有运行时启动；首次 prepare-node 尚未返回结果。必须保留该目录，不得重做 initdb。已准备未运行的 `validation/compare_node65_compat_r509.py`，待 r507 真正 PASS 后对6节点函数定义/属性/扩展成员和关键表结构比较，诊断辅助函数单独排除，不以版本号相等代替核验。
- r507 已结束并 PASS：65/edge65-retry/18765 首次本地准备及相同参数重复准备均成功，身份 `not_admitted`，协调者 Citus/node_map 仍无65，继承配置一致；尚未发起任何成员加入。启动期的“partdist schema 尚不存在”日志发生在扩展创建前，不作为通过或故障结论，原日志仍保留。接下来运行 r509 做真实安装结果对比。
- r509 已启动会话 **67750**，证据 `/work/scale-e2e-v8/evidence/compare-node65-compat-r509/`；比较65与既有五投票节点所有生产函数的定义、属性、owner/ACL、扩展依赖及关键表列/约束，预先明确排除历史诊断辅助函数；这是 SQL/catalog 校验，不能代替 C ABI 证明。未发成员请求。
- r509 已结束并失败：已有节点47与节点1的 `partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)` 在函数定义/owner/ACL/属性/扩展依赖组合上存在差异，关键表形状一致；额外 r61 函数属于历史诊断。脚本在核对节点47后停止断言，因此尚不能称65兼容性通过。先只读分解该差异，保留 r509；没有发起65加入或修改元数据。
