#ifndef SHARD_WORKER_CREATE_H
#define SHARD_WORKER_CREATE_H

#include "postgres.h"
#include "nodes/nodes.h"
#include "nodes/pg_list.h"
#include "storage/relfilelocator.h"
#include "utils/uuid.h"

#define SHARD_WORKER_AUTHN_MAX 256
#define SHARD_WORKER_AUTH_SCRAM 1
#define SHARD_WORKER_AUTH_CERT 2

/* Implemented by the trusted, versioned Raft admission provider. A successful
 * begin must prove current authority; capture must durably record the complete
 * identity before any ParWAL/fileset side effect; finish must verify the fence,
 * strict capture and transactional receipt. Missing providers never authorize. */
typedef struct ShardWorkerCreateAuthorization
{
    pg_uuid_t operation;
    pg_uuid_t cluster;
    pg_uuid_t allocation;
    pg_uuid_t database;
    pg_uuid_t source_incarnation;
    pg_uuid_t target_incarnation;
    uint64 shard_id;
    uint64 data_group;
    uint64 group_generation;
    uint64 target_local_incarnation;
    uint64 source_system_identifier;
    uint64 target_system_identifier;
    uint64 control_index;
    uint64 control_term;
    uint32 source_node;
    uint32 target_node;
    uint32 source_auth_method;
    Oid database_oid;
    uint8 control_digest[32];
    char source_principal[SHARD_WORKER_AUTHN_MAX];
    char source_session_role[NAMEDATALEN];
    char schema[NAMEDATALEN];
    char relation[NAMEDATALEN];
} ShardWorkerCreateAuthorization;

typedef struct ShardWorkerCreateOwner
{
    int pid;
    pg_uuid_t operation;
    pg_uuid_t cluster;
    pg_uuid_t target_incarnation;
} ShardWorkerCreateOwner;

typedef struct ShardWorkerCreateProviderV2
{
    uint32 version;
    uint32 struct_size;
    bool (*begin)(const pg_uuid_t *, ShardWorkerCreateAuthorization *);
    void (*before_capture)(const ShardWorkerCreateAuthorization *, Oid,
                           const RelFileLocator *);
    void (*finish)(const ShardWorkerCreateAuthorization *, Oid,
                   const RelFileLocator *);
    /* Must reject utility actions that could invalidate this particular
     * pending scope, while allowing safe actions for other scopes. */
    bool (*utility_allowed)(const ShardWorkerCreateAuthorization *, Node *);
} ShardWorkerCreateProviderV2;

/* A trusted control provider must durably authorize this exact Citus task,
 * bind the original operation, both endpoint identities and the complete
 * task commands, and return its original request UUID.  This interface alone
 * is not authorization. */
typedef struct ShardCitusTaskProviderV1
{
    uint32 version;
    uint32 struct_size;
    bool (*authorize_task)(Oid relation, uint64 shard, uint32 group,
                           const List *commands,
                           pg_uuid_t *operation);
} ShardCitusTaskProviderV1;

typedef struct ShardWorkerCreateBranchItem
{
    ShardWorkerCreateAuthorization auth;
    Oid relid;
    RelFileLocator locator;
} ShardWorkerCreateBranchItem;

extern void ShardWorkerCreateInit(void);
/* Committed local evidence only, not current control/quorum authorization.
 * Requires an active transaction and must run outside ParWAL/group locks.
 * Holds relation locks until transaction end; missing/unverifiable is false. */
extern bool ShardWorkerCreationReceiptMatches(uint32 version, uint32 auth_size,
                                              const ShardWorkerCreateAuthorization *auth,
                                              Oid relid, const RelFileLocator *locator);
extern void ShardWorkerCreateEnsureCitusHook(void);
extern bool ShardWorkerCreateBeforeCapture(Oid relid);
extern void ShardWorkerCreateCaptured(Oid relid);
extern void ShardWorkerCreateRegisterGuard(void);
extern bool ShardWorkerCreateGetOwner(Oid shard, ShardWorkerCreateOwner *owner);
/* Only callable without an LWLock by the same backend/PG transaction. The
 * trusted branch provider must independently verify the exact GID, gxid,
 * current authorization, source/target identity, receipt and data group. */
/* This proves at most one shard, not completeness of a branch write set. */
extern bool ShardWorkerCreateSingleShardProof(const char *gid, uint64 gxid, Oid *relid);
/* Requires a trusted v3 verifier to prove the complete durable branch write
 * set and common decision, not merely the items supplied by this backend. */
extern bool ShardWorkerCreateBranchProof(const char *gid, uint64 gxid, int *count);
extern void ShardWorkerCreateUtilityGuard(Node *utility);

#endif
