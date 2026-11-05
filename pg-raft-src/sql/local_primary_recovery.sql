BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_service_ready(bigint)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_group_service_ready'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_service_ready(bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_local_primary_ready(bigint,oid,bigint)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_group_local_primary_ready'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_local_primary_ready(bigint,oid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_promote_prepare_ex(
    p_group_id BIGINT,
    p_timeout_ms INTEGER,
    p_force BOOLEAN)
    RETURNS INTEGER
    LANGUAGE plpgsql VOLATILE
AS $promox$
DECLARE
    loid    OID;
    is_armed BOOLEAN;
    app     BIGINT;
    bound   BIGINT;
    got     BIGINT;
    cur_app BIGINT;              -- P7-N70：这一片追完之后的实际回放进度
    ndiv    BIGINT;
    caught_up BOOLEAN := true;   -- P7-N30：本次升主是否真的追平（兜底放行时为假）
    noop_idx  BIGINT;
BEGIN
    -- 1 = 物理恢复和事务收尾已验证；0 = 等待重试；-1 = 需要恢复并让位。
    -- p_force 只能促使没有进展的节点让位，不能代替任何持久化或回放证据。
    loid := partdist.local_partition_for_shard(p_group_id);
    IF loid IS NULL OR loid = 0 THEN
        -- ★★ R-P7-1（批次 #9）：这里原本无条件 RETURN 1，注释写"本节点没有该
        -- 分片，无事可做"。**那个假设是错的**：本函数的入参就是**这个组自己的**
        -- 分片，拿不到本地 OID 只有一个含义 —— **本节点根本没有这个分片的副本**。
        -- 放行等于把一个**没有任何数据**的节点选成主。
        --
        -- 它比 R-P4-15 拦的那一格更糟：R-P4-15 是"读到旧数据"，这是"读到空表"。
        -- 而 R-P4-15 的判据（get_follower_applied_part_lsn > 0）恰恰挡不住它 ——
        -- 从没被供给过的成员连字节都收不到（没有壳表 ⇒ shard_identity 里没有
        -- 本地 OID ⇒ 字节归不了档），那个值恒为 0，守卫判否直接放行。
        -- 实测：三成员组只供给了一个 follower，杀掉 leader 后选中的正是那个
        -- 从未被供给的陪跑节点，新主上连表都不存在。
        --
        -- 返回 -1（永不放行）而不是 0（重试）：没有副本不会自己长出来，重试只是
        -- 空转到 deadline 再被兜底放行 —— 缺陷原样回来，只是晚了一分钟。
        -- 正解是先供给（partdist.provision_shard_replica）再让它参选。
        -- 可用性：只排除这一个节点，同组其余**有副本**的成员照常可当选。
        RAISE WARNING 'pg_raft: 分片 (组 %) 拒绝升主：本节点没有该分片的本地副本 '
                      '（shard_identity 里查不到本地 OID）。从未被供给的成员当选 '
                      '= 新主上连表都没有。请先 partdist.provision_shard_replica() '
                      '把副本建起来再参选。', p_group_id;
        RETURN -1;
    END IF;
--
    -- ★ 第 6 步 b（§9.5）：快路径分叉的归队规则。
    --
    -- 必须排在 armed 判断**之前**：分叉的旧 leader 上，该分片是真表而不是
    -- 副本壳表，多半压根没有回放槽位 —— 若先判 armed 就会直接 RETURN 1 放行，
    -- 分叉检查形同虚设。
    ndiv := partdist.pg_raft_check_fastpath_divergence(loid);
    -- ★ P7-N111：NULL = 段流里有本机写的提交标记、那笔事务还在本机提交途中（标记先于本地提交，正常时序）。
    --   不是分叉，但也还不能判"无分叉"：返回 0，下一轮再查；兜底（p_force）也不放行，等它提交完。
    IF ndiv IS NULL THEN
        RAISE LOG 'pg_raft: 分片 % (组 %) 段流里有本机提交途中的事务（标记已写、本地提交未落），升主前置稍后再查（P7-N111）',
                  loid, p_group_id;
        RETURN 0;
    END IF;
    IF ndiv > 0 THEN
        RAISE WARNING 'pg_raft: 分片 % (组 %) 检测到快路径分叉：段流里有 % 条本节点写的 '
                      'COMMIT 标记，其事务在本地 CLOG 却不是 committed。'
                      '本节点拒绝升主，该分片须重做物理基线后才能重新参选。',
                      loid, p_group_id, ndiv;
        -- 顺手把回放槽位下电（若有），避免它以"看似正常"的姿态继续参与。
        BEGIN
            PERFORM partdist.replay_disable(loid::regclass);
        EXCEPTION WHEN OTHERS THEN
            NULL;               -- 没有槽位/已下电：无所谓
        END;
        RETURN -1;
    END IF;
--
    -- The independent committed journal is the only replay boundary. The
    -- SQL follower projection can be empty or stale after restart/rollback;
    -- zero there is never evidence that this replica has no foreign history.
    BEGIN
        noop_idx := partdist.pg_raft_group_propose(p_group_id, 'OP_NOOP', '{}');
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: group % current-term barrier is pending: %', p_group_id, SQLERRM;
        RETURN 0;
    END;
    IF coalesce(noop_idx,0)<=0 THEN RETURN 0; END IF;
    bound := partdist.pg_raft_group_committed_plsn(p_group_id);
    IF bound IS NULL OR bound<0 THEN RETURN 0; END IF;

    SELECT s.armed, s.applied INTO is_armed, app
      FROM partdist.replay_status() s WHERE s.shard = loid;
    IF NOT FOUND OR is_armed IS NOT TRUE THEN
        IF partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) IS DISTINCT FROM true THEN
            RAISE WARNING 'pg_raft: shard % (group %) cannot promote without a replay slot or verified local physical history at committed PLSN %', loid,p_group_id,bound;
            RETURN -1;
        END IF;
        -- Native initial replicas still execute WAL/transaction/allocator
        -- recovery below. A missing slot must not skip that cleanup either.
        app := bound;
    END IF;
    IF app IS NULL OR app<0 THEN RETURN 0; END IF;

    IF bound > app AND partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) THEN
        RAISE LOG 'pg_raft: 分片 % (组 %) 已验证持久物理检查点与本机写入历史，'
                  '无需按外部流重复回放 (%, %]',
                  loid, p_group_id, app, bound;
        app := bound;
    END IF;

    IF bound > app THEN
        BEGIN
            got := partdist.replay_catchup(loid::regclass, bound, p_timeout_ms);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主追平 shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
            -- ★ P7-N32（2026-09-18，P0 丢数据）：流内空洞是**永久**性的——等多久都补不上，
            --   兜底放行就是拿明知残缺的本地数据登记成主。实测（N25 回归）：原始主 A 重供后
            --   空洞追不上，被切回、60 s 后 force 登记，协调者从此只读到 120 行（应为 180），
            --   随后在册主 A 的心跳修复把这份残缺基线推给了健康的 B/C，丢失落地。
            --   返回 -1 ⇒ BGW 主动让位（P7-N14），由追平了的成员当选；新主的自动归队
            --   （P7-N25）会把回放 failed 的本节点重供基线。
            IF SQLERRM LIKE '%流内空洞%' THEN
                RAISE WARNING 'pg_raft: 分片 % (组 %) 回放流有空洞、永久追不上，拒绝升主'
                              '（兜底也不放行：否则登记的是残缺数据，P7-N32）', loid, p_group_id;
                RETURN -1;
            END IF;
            got := NULL;
        END;
        IF got IS NULL OR got < bound THEN
            -- ★ P7-N70（2026-10-05，P0 丢数据）：**追不平就不放行**，兜底轮也一样。
            --
            --   原兜底（N4/N6）过了截止期就以"可用性优先"放行：追平没完成也照常认领、上报、对外服务。
            --   确定性复现（截止期 1 ms + 冻结候选者回放进程）：①没回放的尾巴里那笔**已确认提交**
            --   读不到（读不一致）；②认领把它的分片 xid 当无主 RUNNING 改判；③升主后回放仍在跑，
            --   把旧主的整页镜像盖到新主正在用的页上 —— 旧主尾巴里的提交（51 号 = 515151）和升主后
            --   新写入的提交（17 号 = 171717，分片 xid 32768 在 clog 里是已提交、元组却已不存在）
            --   都永久丢失。惰性回放让副本积压整个任期的流，生产规模下追平超过 60 s 是常态。
            --
            --   现在：没追平一律返回 0，下个 tick 接着追（BGW 保持 leader，后台回放也在继续）；
            --   兜底轮里这一片**毫无进展**（回放卡死：结构栅栏、回放进程异常等）才返回 -1 让位，
            --   让别的成员去试 —— 不让一个永远追不上的节点死占 leader。
            --   另一种取舍（保留放行但跳过认领、拒绝写入直到追平）记在 P7 文档 N70，留待后续。
            -- 进度按回放槽位的实际 applied 量（超时是以异常抛出的，got 那时为 NULL，不能拿它判）
            SELECT s.applied INTO cur_app FROM partdist.replay_status() s WHERE s.shard = loid;
            IF p_force AND coalesce(cur_app, 0) <= coalesce(app, 0) THEN
                RAISE WARNING 'pg_raft: 分片 % (组 %) 过了追平截止期、这一片毫无进展（applied=% → %，目标=%），'
                              '本节点让位（P7-N70：追不平不放行）', loid, p_group_id, app, cur_app, bound;
                RETURN -1;
            END IF;
            RETURN 0;           -- 这一片没追完，下个 tick 接着追（兜底轮也不放行）
        END IF;
    END IF;

    -- ★ P7-N16（2026-09-18）：追平之后若该分片仍处在"全量物理基线半程"（收到
    --   FULL_BASELINE 截空了本地文件、还没收到 BASELINE_END 把 FPI 灌完），本地就是
    --   索引 0 字节的空壳，绝不能升主（升主即整片不可读、丢数据）。RETURN 0（不放行、
    --   继续等/追）而不是 -1：FPI 已提交则追平会把它连同 BASELINE_END 一起 apply、
    --   下一轮 pending 转假即放行；FPI 未提交则本就没有节点持有该数据，等待即正确。
    --   force 兜底也不许绕过——空壳主比暂时无主坏得多。
    --
    -- ★ P7-N63（2026-10-04）：过了追平截止期（p_force）仍未收尾 ⇒ 返回 -1 让位。
    --   上面"FPI 未提交则本就没有节点持有该数据"不成立的情形：供副本**中途**本节点被断电，
    --   基线流断了，而前任主手里有完整数据 —— 本节点等多久都等不来 FPI，却赢了选举、
    --   占着 leader 不让（实测组 106976 占了 10 分钟，路由停在前任主上，读写全被拒）。
    --   让位后由有完整数据的成员当选；截止期内仍返回 0 等待（保留 N16 的原意）。
    -- ★ P7-N64：先看磁盘事实。索引文件 0 字节 = 基线没灌完（重启会丢掉内存里的半程标记），
    --   等多久都不会好 —— 不等截止期，直接 -1 让位，由完整的成员当选、新主重供本节点。
    IF NOT partdist.shard_baseline_pending(loid) AND partdist.shard_local_copy_broken(loid) THEN
        RAISE WARNING 'pg_raft: 分片 % (组 %) 本地副本残缺（索引文件 0 字节，基线未灌完），'
                      '拒绝升主并让位（P7-N64）', loid, p_group_id;
        RETURN -1;
    END IF;
    IF partdist.shard_baseline_pending(loid) THEN
        IF p_force THEN
            RAISE WARNING 'pg_raft: 分片 % (组 %) 全量物理基线过了追平截止期仍未收尾，'
                          '本节点让位（P7-N63）', loid, p_group_id;
            RETURN -1;
        END IF;
        RAISE LOG 'pg_raft: 分片 % (组 %) 全量物理基线未收尾（FPI 未到齐），暂不升主',
                  loid, p_group_id;
        RETURN 0;
    END IF;
--
    -- Recheck baseline provenance and the committed physical prefix after
    -- catchup. Neither an armed shared slot nor reaching a numeric cursor
    -- replaces the RLI/FULL/END/mapping/checkpoint evidence.
    IF partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) IS DISTINCT FROM true THEN
        RAISE WARNING 'pg_raft: shard % (group %) physical recovery proof is pending at committed PLSN %',loid,p_group_id,bound;
        RETURN 0;
    END IF;

    -- ★★ T6.3b（解冻批次 #6）：推进本地 WAL 插入位点，越过 max_orig_lsn。
    --
    -- 必须排在追平**之后**（max_orig_lsn 这时才是终值），也必须排在下面任何
    -- 本地写**之前**。不做的后果不是性能问题而是丢数据：物理回放出来的页
    -- 带的是 leader 坐标的 LSN，升主后这些页改由本地 XLogInsert 保护；本地
    -- 插入位点若还低于页面现有 LSN，新记录的 LSN 就小于页 LSN，本地崩溃恢复
    -- 时 `lsn <= PageGetLSN(page)` 会把新记录当成"页面已经更新过"直接跳过。
    --
    -- 失败必须等待下次恢复：小于外来页 LSN 的新 PG WAL 不能保护这些页。
    BEGIN
        PERFORM partdist.advance_wal_past_shard(loid::regclass);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主推进 WAL 插入位点 shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- 追平之后才闭合 in-doubt：判决要按已回放到位的流来求，顺序不能反。
    -- 闭合失败保留原决议/事务，恢复守护与后续升主检查继续重试。
    BEGIN
        PERFORM partdist.dtx_close_indoubt(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主闭合 in-doubt shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- ★ 批次 #9：升主顺带修一次分叉标记。
    --
    -- 分叉标记是复制挂钩失败时就地写下的（§13 约束 13 的检测面，批次 #8），
    -- 修复动作是重做物理基线。此刻是个安全的自动触发点：追平刚做完、本节点
    -- 是组 leader（基线要走 raft 写路径）、且还没对外服务。
    -- 尽力而为：修不动不挡升主（多数派可能还没回来），标记留着下次再修。
    -- ★ P7-N30（2026-09-18，P0 丢数据）：上面那句"追平刚做完"在兜底放行时**不成立**。
    --   修复 = 以本地数据为准发全量物理基线、让其余副本截断重建；本地没追平时，那等于拿
    --   陈旧数据覆盖健康副本。实测（N25 回归）：原始主 A 流内空洞追不上，当选后 60 s 兜底，
    --   force 这一轮顺带修复发出基线（plsn 221），副本 C 截空后按 A 的 120 行重建；随后 C
    --   当选登记，B 任期内写的 60 行已提交数据从此不可见。没追平就不修，标记留给当上
    --   在册主之后的心跳自动修复（repair_diverged_shards 自己也只让在册主发基线）。
    IF caught_up THEN
        BEGIN
            -- ★ P7-N66：只修本分片；别的分片交给心跳自动修复，不让升主互相串等
            PERFORM partdist.repair_diverged_shards(loid::oid);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主顺带修复分叉标记 shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
        END;
    ELSE
        RAISE LOG 'pg_raft: 分片 % (组 %) 兜底放行、本地未追平，跳过升主顺带的分叉修复'
                  '（从落后数据发基线会覆盖健康副本，P7-N30）', loid, p_group_id;
    END IF;
--
    -- ★★ T6.4（解冻批次 #6）：§6.6 第三支，切主认领。
    --
    -- 顺序要害：**必须排在 dtx_close_indoubt 之后**。认领的判据是"流里没有
    -- 提交标记 ⇒ 从未提交过 ⇒ 改 ABORTED"，而未决的 2PC 分片 xid 在
    -- follower 上是 TXN_PREPARED（回放的 XLOG_XACT_PREPARE 分支写的），
    -- 认领本身不动 PREPARED；先闭合是为了让**有决议的**先落成终局，
    -- 剩下的才交给认领兜底。反过来做，语义上仍不会误伤（PREPARED 受保护），
    -- 但会把本可立刻定案的事务多晾一轮。
    --
    -- 吸收和认领失败时不发布服务路由，下轮按同一持久历史续做。
    BEGIN
        -- ★ P7-N18（之二）：认领之前先把"已复制、未 apply 的尾巴"里出现过的分片 xid 吸收进水位。
        -- 双重快切 + 可用性放行时 applied 远落后于 flush，那截 DATA 记录的分片 xid 既不在水位、
        -- 也不在影子（还没 redo）⇒ 不吸收就会重发旧号、老元组复活成重复行（N18 实测账户被复读）。
        -- 仅扫描已提交边界；本地 flush 不能授权消费未提交尾部。认领紧随其后，把这些
        -- 号里没有提交标记的一并改判 ABORTED。
        BEGIN
            PERFORM partdist.shard_absorb_tail_xids(
                        loid,
                        LEAST(partdist.get_follower_applied_part_lsn(loid),
                              coalesce((SELECT s.applied FROM partdist.replay_status() s
                                          WHERE s.shard = loid), 0)),
                        bound);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主吸收尾巴分片 xid shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
        RETURN 0;
        END;
        PERFORM partdist.shard_claim_on_promote(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主认领无主 RUNNING shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- ★ P7-N31：即将上报登记。标记"升主在途"，让读闸门在本地登记 apply 之前等一等而不是拒读。
    BEGIN
        PERFORM partdist.shard_mark_promotion_pending(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RETURN 0;
    END;
    RETURN 1;
END
$promox$;
COMMIT;
