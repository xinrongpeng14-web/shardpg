/* Node-incarnation evidence for a cluster-committed control ledger.
 * This module alone cannot authenticate peers or authorize votes. */
#ifndef RAFT_NODE_IDENTITY_H
#define RAFT_NODE_IDENTITY_H
#include <stddef.h>
#include <stdint.h>
#define RNI_MAX_NODES 32U
#define RNI_MAX_EVENTS 4096U
#define RNI_CERT_MAX_BYTES (32U + RNI_MAX_NODES * 28U + 4U)
#define RNI_GENESIS_FILE "pg_raft_node_genesis"
#define RNI_GENESIS_GUARD "pg_raft_node_genesis.guard"
#define RNI_EVENT_MAX_BYTES 768U
#define RNI_HOST_MAX 127U
#define RNI_AUTH_PRINCIPAL_MAX 63U
#define RNI_LOCAL_FILE "pg_raft_node_identity"
#define RNI_LOCAL_GUARD "pg_raft_node_identity.guard"

typedef struct RniNodeIdentity
{
    uint32_t node_id;
    uint64_t system_identifier;
    unsigned char incarnation[16];
} RniNodeIdentity;
typedef struct RniGenesis
{
    unsigned char cluster_uuid[16];
    uint32_t count;
    RniNodeIdentity voters[RNI_MAX_NODES];
} RniGenesis;
/* Canonical, checksummed certificate. All initial voters must distribute and
 * compare the full identical bytes before allowing dynamic membership. CRC is
 * corruption detection, not an authentication signature. */
int rni_genesis_encode(const RniGenesis *genesis, unsigned char *out, size_t cap, size_t *length);
int rni_genesis_decode(const void *bytes, size_t length, RniGenesis *out);
int rni_genesis_check_bootstrap(const RniGenesis *genesis, const unsigned char cluster_uuid[16],
                                const uint32_t *voters, size_t count);
/* 1 exact match, 0 node not in genesis (not permission for a vote), -1 wrong
 * system ID/incarnation or malformed certificate. */
int rni_genesis_check_local(const RniGenesis *genesis, uint32_t node_id,
                            uint64_t system_identifier, const unsigned char incarnation[16]);
/* One-time offline install/read, caller ensures PGDATA stopped and protected.
 * A permanent, group-local guard serializes cooperating installers/readers and
 * binds the exact proposed bytes. Same-value retry rechecks/resyncs both files;
 * different, missing, partial or corrupted identity is never overwritten.
 * Directory replacement/renaming by noncooperating privileged actors is out of
 * scope; an absent/corrupt guard requires a separately verified repair. */
int rni_genesis_create_file(const char *directory, const RniGenesis *genesis);
int rni_genesis_read_file(const char *directory, RniGenesis *out);
/* Durable local incarnation, including nodes absent from the initial voter
 * certificate. Creation is offline/explicit and never runtime recovery.
 * A local identity alone grants neither peer admission nor any vote. */
int rni_local_create_file(const char *directory, const unsigned char cluster[16],
                          const RniNodeIdentity *identity);
int rni_local_read_file(const char *directory, unsigned char cluster[16],
                        RniNodeIdentity *identity);


typedef enum RniNodeState { RNI_STAGING=1, RNI_ACTIVE=2, RNI_RETIRED=3 } RniNodeState;
typedef enum RniNodeEventKind { RNI_STAGE=1, RNI_ACTIVATE=2, RNI_RETIRE=3, RNI_ADDRESS=4 } RniNodeEventKind;
typedef struct RniNodeEvent
{
    unsigned char cluster_uuid[16];
    RniNodeIdentity identity;
    unsigned char request_id[16];
    uint64_t log_index;
    uint64_t log_term;
    uint32_t kind;
    char hostname[RNI_HOST_MAX + 1];
    uint32_t port;
} RniNodeEvent;
/* Canonical JSON payload binds cluster/node/system-id/incarnation/request;
 * index and term come ONLY from the enclosing identity-bound RDL record. */
int rni_event_encode(const RniNodeEvent *event, char *out, size_t cap);
int rni_event_decode(const char *payload, uint64_t log_index, uint64_t log_term,
                     RniNodeEvent *out);
typedef struct RniNodeLedgerEntry
{
    RniNodeIdentity identity;
    uint64_t last_index;
    uint64_t last_term;
    uint32_t state;
    char hostname[RNI_HOST_MAX + 1];
    uint32_t port;
    /* Empty active principal means old/upgrade history is NOT authorized. */
    char active_principal[RNI_AUTH_PRINCIPAL_MAX + 1];
    char staged_principal[RNI_AUTH_PRINCIPAL_MAX + 1];
    unsigned char auth_stage_request[16];
    uint64_t auth_stage_index;
    uint64_t auth_activate_index;
    /* Latest committed control-log anchor for this exact incarnation. */
    uint64_t rli_anchor_sequence;
    uint64_t rli_anchor_index;
    uint64_t rli_anchor_term;
    unsigned char rli_anchor_sha256[32];
    uint32_t rli_anchor_present;
    /* One control-authorized managed DB per incarnation. Names are only
     * diagnostic; database_uuid and OID must both match local proof. */
    unsigned char database_uuid[16];
    unsigned char database_name[63];
    uint32_t database_oid, database_name_len;
    uint64_t database_bind_index, database_bind_term;
    uint32_t database_feature_state; /* 0 unknown, 1 explicitly disabled, 2 bound */
    uint64_t database_disabled_index, database_disabled_term;
} RniNodeLedgerEntry;
typedef struct RniNodeLedger
{
    unsigned char cluster_uuid[16];
    uint64_t applied_index;
    uint64_t last_term;
    uint64_t durable_capabilities; /* recovered from the same held RDL handle */
    uint32_t node_count;
    uint32_t event_count;
    RniNodeLedgerEntry nodes[RNI_MAX_NODES];
    /* Retain every identity and request ID; saturation fails closed. */
    RniNodeIdentity seen_identities[RNI_MAX_EVENTS + RNI_MAX_NODES];
    unsigned char seen_requests[RNI_MAX_EVENTS][16];
    uint32_t identity_count;
    /* Never silently reassign a previously used credential to another
     * identity or resurrect it after rotation/cancellation. */
    char seen_principals[RNI_MAX_EVENTS][RNI_AUTH_PRINCIPAL_MAX + 1];
    uint32_t principal_count;
} RniNodeLedger;

typedef enum RniAuthKind {
    RNI_AUTH_STAGE=1, RNI_AUTH_ACTIVATE=2, RNI_AUTH_CANCEL=3, RNI_AUTH_REVOKE=4
} RniAuthKind;
typedef struct RniAuthEvent
{
    unsigned char cluster_uuid[16];
    RniNodeIdentity identity;
    unsigned char request_id[16];
    unsigned char stage_request_id[16];
    uint64_t log_index, log_term;
    uint32_t kind;
    char principal[RNI_AUTH_PRINCIPAL_MAX + 1];
} RniAuthEvent;
/* Only per-node SCRAM role names in this canonical restricted alphabet.
 * The special shared postgres account is never a node principal. */
int rni_auth_principal_valid(const char *principal);
int rni_auth_event_encode(const RniAuthEvent *event, char *out, size_t cap);
int rni_auth_event_decode(const char *payload, uint64_t index, uint64_t term,
                          RniAuthEvent *out);
/* Replay state only: caller MUST separately verify actual SCRAM connection,
 * authn_id/session_user and an exact successful stage-specific probe before
 * proposing ACTIVATE. SQL input or this function alone cannot prove that. */
int rni_ledger_apply_auth(RniNodeLedger *ledger, const RniAuthEvent *event,
                          uint64_t committed_index);
/* 1=active principal copied, 0=no active principal, -1=identity/history error. */
int rni_ledger_auth_principal(const RniNodeLedger *ledger,
                              const RniNodeIdentity *identity,
                              char *out, size_t cap);

typedef struct RniRliAnchorEvent
{
    unsigned char cluster_uuid[16];
    RniNodeIdentity identity;
    unsigned char request_id[16];
    uint64_t previous_sequence, sequence;
    unsigned char previous_sha256[32], sha256[32];
    uint64_t log_index, log_term;
} RniRliAnchorEvent;
int rni_rli_anchor_encode(const RniRliAnchorEvent *event, char *out, size_t cap);
int rni_rli_anchor_decode(const char *payload, uint64_t index, uint64_t term,
                          RniRliAnchorEvent *out);
/* Deterministic journal state only. The caller must separately prove a
 * pristine first anchor, authorized exact pending request, quorum freshness,
 * local node identity and absence of downgrade before making it effective. */
int rni_ledger_apply_rli_anchor(RniNodeLedger *ledger, const RniRliAnchorEvent *event,
                                uint64_t committed_index);

typedef struct RniDatabaseBindEvent
{
    unsigned char cluster_uuid[16];
    RniNodeIdentity identity;
    unsigned char request_id[16], database_uuid[16], database_name[63];
    uint32_t database_oid, database_name_len;
    uint64_t log_index, log_term;
} RniDatabaseBindEvent;
typedef struct RniFeatureDisabledEvent
{
    unsigned char cluster_uuid[16];
    RniNodeIdentity identity;
    unsigned char request_id[16];
    uint64_t log_index, log_term;
} RniFeatureDisabledEvent;
int rni_feature_disabled_encode(const RniFeatureDisabledEvent *event, char *out, size_t cap);
int rni_feature_disabled_decode(const char *payload, uint64_t index, uint64_t term,
                                RniFeatureDisabledEvent *out);
int rni_ledger_apply_feature_disabled(RniNodeLedger *ledger,
                                      const RniFeatureDisabledEvent *event,
                                      uint64_t committed_index);
int rni_database_bind_encode(const RniDatabaseBindEvent *event, char *out, size_t cap);
int rni_database_bind_decode(const char *payload, uint64_t index, uint64_t term,
                             RniDatabaseBindEvent *out);
/* Deterministic committed-prefix replay only. Does not establish local DB
 * identity, old-data upgrade, authenticated authorization or quorum freshness. */
int rni_ledger_apply_database_bind(RniNodeLedger *ledger,
                                   const RniDatabaseBindEvent *event,
                                   uint64_t committed_index);
/* Genesis entries are ACTIVE at index zero. Both genesis provenance and the
 * full committed RDL prefix are caller obligations. Each event must be taken
 * from an identity-bound RDL record at its exact term/index <= committed;
 * transitions are NOT sufficient evidence that Raft config excludes/admits a
 * node. The caller must separately prove role/baseline/retirement ordering. */
int rni_ledger_init(RniNodeLedger *ledger, const RniGenesis *genesis);
int rni_ledger_apply(RniNodeLedger *ledger, const RniNodeEvent *event, uint64_t committed_index);
/* Exact identity state: RNI_STAGING/ACTIVE/RETIRED, 0 if node ID is absent,
 * -1 if invalid or the ID belongs to a different system/incarnation. */
int rni_ledger_state(const RniNodeLedger *ledger, const RniNodeIdentity *identity);
/* Return the committed record for node_id and its RNI_* state; 0 means no
 * identity exists, -1 means the ledger/input is invalid. */
int rni_ledger_lookup(const RniNodeLedger *ledger, uint32_t node_id, RniNodeIdentity *out);
/* 1 exact ACTIVE identity, 0 absent/staging/retired, -1 invalid/mismatch. */
int rni_hostname_valid(const char *hostname);
int rni_ledger_active(const RniNodeLedger *ledger, const RniNodeIdentity *identity);

typedef struct RniLedgerReplay
{
    RniNodeLedger *ledger;
    uint64_t next_index;
    uint64_t committed_index;
    uint64_t previous_term;
    uint32_t failed;
    uint32_t allow_node_auth; /* only after identity-bound RDL capability verification */
    uint32_t allow_rli_anchor; /* only after identity-bound RDL capability verification */
    uint32_t allow_database_bind; /* only after identity-bound RDL capability verification */
} RniLedgerReplay;
/* Replay MUST start at uncompacted index 1 and receive every committed RDL
 * entry exactly in order with its decoded operation and payload.
 * The caller supplies the independently validated journal commit cursor and
 * exact record index/term; never publish the ledger unless finish succeeds. */
int rni_replay_begin(RniLedgerReplay *replay, RniNodeLedger *ledger,
                     const RniGenesis *genesis, uint64_t base_index,
                     uint64_t committed_index);
int rni_replay_entry(RniLedgerReplay *replay, uint64_t index, uint64_t term,
                     const char *operation, const char *payload);
int rni_replay_finish(const RniLedgerReplay *replay);
#endif
