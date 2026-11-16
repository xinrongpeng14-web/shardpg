/*
 * dtx_record.h
 *
 * 跨分区事务（DTX-2PC）在 pg_parwal 流里的记录载荷定义。
 * 设计依据：pg-partdist-src/docs/DTX_2PC_DESIGN.md §5。
 *
 * 这类记录复用 parwal-2.0 的 40 字节 PartWALRecord 头，靠头部 flags 里的
 * PARTWAL_FLAG_DTX 与数据记录区分；子类型放在头部 info 字段里
 * （DtxRecordKind），载荷是下面的 DtxRecordPayload。
 *
 * 头字段的取值约定（与 §5.1 一致，实现必须遵守）：
 *   rmid          = RM_XACT_ID —— 只为人眼/工具可读，回放侧**不据此分派**
 *   info          = DtxRecordKind，**不是** XLog info
 *   flags         = PARTWAL_FLAG_DTX
 *   orig_lsn      = InvalidXLogRecPtr(0) —— DTX 记录不是 WAL 记录，没有
 *                   leader 侧 end LSN；回放侧**禁止**拿它盖页 LSN
 *                   （它本来就不进 rm_redo，按 flags 在分派处即被路由走）
 *   xid           = 该分区上本事务的本地 top-level xid；无则 0
 *   partition_lsn = 与 DATA 记录同一序号空间，正常递增
 *   data_len      = sizeof(DtxRecordPayload) + 8 * nparticipants
 */
#ifndef DTX_RECORD_H
#define DTX_RECORD_H

#include "postgres.h"

typedef enum DtxRecordKind
{
    DTX_PREPARE  = 1,   /* 参与组：本事务在本组已 prepared          */
    DTX_DECISION = 2,   /* 协调组：全局决议（verdict 见下）         */
    DTX_COMMIT   = 3,   /* 参与组：提交标记                         */
    DTX_ABORT    = 4,   /* 参与组：中止标记                         */

    /*
     * 协调组：遗忘记录（presumed abort 的标准收尾，§9.7）。
     * 全部参与组都已回执（acked ⊇ participants）后由协调组 leader 追加并
     * 复制到多数派；每个成员 apply 它时把该 dtxid 的决议行从本地
     * partdist.dtx_decision 删除。此后不会再有人来问这笔决议——每个写过的
     * 参与者都已闭合并留下标记。载荷只有 dtxid/coord_gsid，participants 空。
     */
    DTX_FORGET   = 5,

    /* First-shard protocol: irrevocable COMMIT decision BEFORE asking TSO.
     * Carries participants, verdict=COMMIT, commit_ts=0. It is not a visibility
     * marker. A later DTX_DECISION record durably attaches commit_ts. */
    DTX_COMMIT_DECISION = 6
} DtxRecordKind;

#define DTX_VERDICT_COMMIT  UINT32_C(1)
#define DTX_VERDICT_ABORT   UINT32_C(2)

/* Versioned driver records use their own canonical network-order payload,
 * not DtxRecordPayload. They are permitted only after every voter has the
 * durable driver capability and the current Raft scope authorizes the exact
 * bytes. An older reader must not be allowed to apply these kinds. */
#define DTX_DRIVER_PREPARE_SET 7
#define DTX_DRIVER_PREPARED_VOTE 8
#define DTX_DRIVER_COMMIT_CHOICE 9
#define DTX_DRIVER_FINAL 10
#define DTX_DRIVER_WIRE_MAX (1024 * 1024)
#define DTX_DRIVER_MAX_BRANCHES 256
#define DTX_DRIVER_MAX_SHARDS 256
#define DTX_DRIVER_MAX_GID 63

typedef struct DtxDriverBranch
{
    uint32 node;
    uint64 system_id;
    unsigned char incarnation[16];
    uint32 database_oid;
    uint8 kind;
    bool is_driver;
    bool local_nonshard_writes;
    uint16 gid_len;
    char gid[DTX_DRIVER_MAX_GID + 1];
    uint16 shard_offset;
    uint16 shard_count;
} DtxDriverBranch;

typedef struct DtxDriverWireInfo
{
    uint8 kind;
    unsigned char cluster_uuid[16];
    unsigned char database_uuid[16];
    unsigned char request_uuid[16];
    uint64 gxid;
    uint64 coord_group;
    uint64 coord_generation;
    uint32 driver_node;
    uint64 driver_system_id;
    unsigned char driver_incarnation[16];
    uint32 driver_database_oid;
    char driver_gid[DTX_DRIVER_MAX_GID + 1];
    uint16 branch_count;
    uint16 shard_count;
    uint64 native_xid; /* original native FullTransactionId, including epoch */
    unsigned char prepare_evidence[32];
    uint8 verdict;
    uint64 commit_ts;
    DtxDriverBranch branches[DTX_DRIVER_MAX_BRANCHES];
    uint64 shards[DTX_DRIVER_MAX_SHARDS];
    unsigned char digest[32]; /* SHA-256 of the complete canonical record */
    unsigned char seal[32];   /* kind 7: digest; later kinds: recorded seal */
} DtxDriverWireInfo;

#define DTX_DRIVER_CODEC_API_VERSION 1
typedef struct DtxDriverCodecV1
{
    uint32 api_version, struct_bytes, info_bytes;
    void (*validate)(const unsigned char *, size_t, DtxDriverWireInfo *);
    unsigned char *(*encode)(const DtxDriverWireInfo *, size_t *);
    bool (*parse_gid)(const char *, uint64 *, uint64 *, uint64 *);
} DtxDriverCodecV1;

/* Private native manifest adoption. The authority reads committed original
 * history itself; the receiver is called only in that exact backend scope.
 * Local/global shard arrays come from the original executed branch, not SQL
 * caller assertions. No interface accepts a client-supplied canonical frame. */
typedef struct DtxSealReceiverV1
{
    uint32 api_version,struct_bytes;
    bool (*enter)(const char *,int64,const unsigned char *,const Oid *,int,
                  const unsigned char *,Size,bool);
} DtxSealReceiverV1;
typedef struct DtxSealAuthorityV1
{
    uint32 api_version,struct_bytes;
    bool (*adopt)(const char *,int64,int64,const Oid *,const int64 *,int,const unsigned char *);
} DtxSealAuthorityV1;

/* Validation is strict and side-effect free. The decoder throws ERROR for
 * malformed input, including unknown versions, non-canonical ordering and
 * failed CRC. It never certifies identity or authority. */
extern void DtxDriverWireValidate(const unsigned char *data, size_t len,
                                  DtxDriverWireInfo *info);
extern unsigned char *DtxDriverWireEncode(const DtxDriverWireInfo *info,
                                          size_t *out_len);
extern void DtxDriverWireInit(void);
extern Datum DtxDriverWireJson(const DtxDriverWireInfo *info);
extern bool DtxDriverGidParse(const char *gid, uint64 *gxid,
                              uint64 *coordinator, uint64 *connection);

/*
 * 定长部分 32 字节；participants[] 紧随其后，由 DECISION / COMMIT_DECISION 记录携带。
 * PREPARE 记录**不带**参与者清单——那正是 §2.2 用推定中止换掉"协调者续跑"
 * 所省掉的东西。
 */
typedef struct DtxRecordPayload
{
    uint64  dtxid;            /* 全局事务号                                    */
    int64   coord_gsid;       /* 协调组 global_shard_id；DECISION 中 = 自身    */
    uint64  commit_ts;        /* 提交时间戳；PREPARE/ABORT 为 0                */
    uint32  verdict;          /* 仅两种决议记录有效：DTX_VERDICT_*               */
    uint32  nparticipants;    /* 仅两种决议记录有效；其余为 0                    */
    /* int64 participants[nparticipants] 紧随其后：参与组 global_shard_id 升序 */
} DtxRecordPayload;

#define DtxPayloadSize(nparts) \
    (sizeof(DtxRecordPayload) + sizeof(int64) * (Size) (nparts))

#define DtxPayloadParticipants(p) \
    ((int64 *) ((char *) (p) + sizeof(DtxRecordPayload)))

static inline bool
DtxRecordKindIsValid(int kind)
{
    return kind >= DTX_PREPARE && kind <= DTX_COMMIT_DECISION;
}

/*
 * 往某分区的 parwal 流里追加一条 DTX 记录并 fsync，返回分配到的
 * partition_lsn。SQL 入口 partdist.partwal_append_dtx_record() 是它的薄包装。
 *
 * participants[] 由 DECISION / COMMIT_DECISION 记录写入（其余 kind 一律忽略，§5.2）；
 * xid 只有事务内写的 PREPARE 标记会带（见 §5.1 的头字段约定）。
 */
extern uint64 AppendDtxRecord(Oid partition_id, int kind,
                              int64 dtxid, int64 coord_gsid,
                              int64 commit_ts, int32 verdict,
                              const int64 *participants, int nparticipants,
                              TransactionId xid);

#endif /* DTX_RECORD_H */
