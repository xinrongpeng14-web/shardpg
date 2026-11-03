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
} RniNodeLedgerEntry;
typedef struct RniNodeLedger
{
    unsigned char cluster_uuid[16];
    uint64_t applied_index;
    uint64_t last_term;
    uint32_t node_count;
    uint32_t event_count;
    RniNodeLedgerEntry nodes[RNI_MAX_NODES];
    /* Retain every identity and request ID; saturation fails closed. */
    RniNodeIdentity seen_identities[RNI_MAX_EVENTS + RNI_MAX_NODES];
    unsigned char seen_requests[RNI_MAX_EVENTS][16];
    uint32_t identity_count;
} RniNodeLedger;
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
