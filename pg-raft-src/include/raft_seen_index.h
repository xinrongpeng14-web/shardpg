/*
 * Node-local group history, used by raft_history.c and the initdb companion.
 * This is a local missing-state guard, not complete cluster identity/fencing.
 *
 * Preconditions: one trusted, stable parent directory per node incarnation;
 * every cooperating process uses the permanent lock file; external actors do
 * not replace/delete/replay the directory, its files or node identity. Calls on
 * one handle must be serialized and handles must not be shared across fork.
 * This module is not a membership authority, proof of bootstrap, or defence
 * against whole-directory rollback. It never removes an observed group ID.
 * At most 65,536 distinct historical groups are supported. Recovery sorts a
 * bounded in-memory lookup copy; production-scale I/O remains unvalidated.
 */
#ifndef RAFT_SEEN_INDEX_H
#define RAFT_SEEN_INDEX_H

#include <stdint.h>

typedef struct RaftSeenIndex RaftSeenIndex;

/* Caller must prove this is a genuinely new node incarnation. Explicit create
 * requires all three files and any interrupted anchor update to be absent,
 * uses O_EXCL and does not clean up partial state on error. Existing PGDATA
 * must never be adopted as an empty history. */
RaftSeenIndex *rsi_create(const char *directory, uint64_t system_identifier,
                          const unsigned char node_incarnation[16]);

/* Recovery never creates missing files. required_floor is an independently
 * trusted minimum count, if available. Without one, replacing both index and
 * anchor by a mutually consistent older copy cannot be detected. */
RaftSeenIndex *rsi_open(const char *directory, uint64_t system_identifier,
                        const unsigned char node_incarnation[16],
                        uint64_t required_floor);

/* 1=known group, 0=not present, -1=invalid/poisoned handle. A zero group ID
 * is valid for control group; values above INT64_MAX are rejected. */
int rsi_contains(RaftSeenIndex *index, uint64_t group_id);

/* Durably record a never-before-seen group before creating its hardstate or
 * allowing it to vote/ack. Returns 0 on durable success, -1 on error (EEXIST
 * when already seen). On any I/O error the handle is permanently unusable;
 * the result can be unknown and no automatic recovery is attempted. */
int rsi_record(RaftSeenIndex *index, uint64_t group_id);

/* Exposes count only after successful validation and durability barriers. */
int rsi_count(RaftSeenIndex *index, uint64_t *count);
void rsi_close(RaftSeenIndex *index);

/* Offline repair of EXACTLY ONE missing/damaged history component from a
 * validated backup. Every surviving component must match that backup byte
 * for byte, and postmaster.pid must be absent. The damaged original is kept
 * under a unique evidence name. This is not a group/hardstate recovery tool;
 * it cannot recover two missing components or prove an older full backup is
 * current. External exclusive ownership of PGDATA is required. */
int rsi_restore_one_component(const char *directory, const char *backup_directory,
                              uint64_t system_identifier,
                              const unsigned char node_incarnation[16]);

#endif
