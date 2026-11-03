/* Immutable node-local certificate for one explicitly chosen cluster UUID.
 * The file binds a PostgreSQL system identifier and Raft node number to the
 * common cluster incarnation. It is created only by an explicit initializer;
 * missing, corrupt or foreign files must never be regenerated at startup.
 * Whole-PGDATA rollback and cloning remain outside this local proof.
 */
#ifndef RAFT_CLUSTER_IDENTITY_H
#define RAFT_CLUSTER_IDENTITY_H

#include <stdint.h>

#define RCI_FILE "pg_raft_cluster_identity"
#define RCI_MAX_BOOTSTRAP_VOTERS 64
/* Current Raft peers[] has 32 slots. The on-disk envelope has spare space,
 * but creation and recovery must reject more than the runtime can hold. */
#define RCI_SUPPORTED_BOOTSTRAP_VOTERS 32

int rci_parse_uuid(const char *text, unsigned char out[16]);
void rci_format_uuid(const unsigned char uuid[16], char out[37]);
int rci_parse_voters(const char *text, uint32_t out[RCI_MAX_BOOTSTRAP_VOTERS],
                     uint32_t *n_voters);
int rci_create(const char *directory, uint64_t system_identifier,
               uint32_t node_id, const unsigned char uuid[16],
               const uint32_t *voters, uint32_t n_voters);
int rci_read(const char *directory, uint64_t system_identifier,
             uint32_t node_id, unsigned char uuid[16],
             uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters);
/* Revalidate all bytes/inodes without a repeat fsync. Only use after this
 * process has successfully called rci_read for the same immutable identity. */
int rci_read_nosync(const char *directory, uint64_t system_identifier,
                    uint32_t node_id, unsigned char uuid[16],
                    uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters);
/* Offline repair of this one local file from a validated backup and explicit
 * coordinator-provided identity. Never recreates a valid but different file,
 * never runs with postmaster.pid, and retains a damaged regular inode as
 * evidence. Existing journal/hardstate remain separately validated at boot. */
int rci_restore_from_backup(const char *directory, const char *backup_directory,
                            uint64_t system_identifier, uint32_t node_id,
                            const unsigned char expected_uuid[16],
                            const uint32_t *expected_voters,
                            uint32_t n_expected_voters);

#endif
