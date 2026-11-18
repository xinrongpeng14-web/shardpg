MODULE_big = pg_partdist
OBJS = \
	src/pg_partdist.o \
	src/shard_worker_create.o \
	src/shard_schema_create.o \
	src/shard_storage_guard.o \
	src/shard_recovery_fence.o \
	src/shard_writer_lease.o \
	src/shard_durable_io.o \
	src/shard_managed_database.o \
	src/metadata_cache.o \
	src/router/write_router.o \
	src/wal/global_mvcc.o \
	src/wal/partition_wal.o \
	src/wal/partition_wal_writer.o \
	src/wal/partwal_conflict.o \
	src/wal/partwal_sync.o \
	src/wal/shard_fileset.o \
	src/worker/demux_worker.o \
	src/replay/enhanced_clog.o \
	src/replay/shard_replay.o \
	src/replay/replay_schema.o \
	src/replay/replica_fingerprint.o \
	src/replay/replica_log_image.o \
	src/replay/replay_checkpoint.o \
	src/replay/shard_route.o \
	src/replay/replay_worker.o \
	src/dtx/dtx_participant.o \
	src/dtx/dtx_coordinator.o \
	src/dtx/dtx_driver_wire.o \
	src/dtx/dtx_native_prepared.o \
	src/dtx/shard_twophase.o \
	src/dtx_pending.o \
	src/shard_guard.o \
	src/raft_boundary.o \
	src/shard_xid.o \
	src/shard_clog.o \
	src/shard_vacuum.o \
	src/shard_visibility.o \
	src/tso.o \
	src/tso_client.o \
	src/gxid.o \
	src/shardpg_ddl.o

EXTENSION = pg_partdist
DATA = sql/node_address_inventory.sql sql/pg_partdist--1.0.sql sql/original_replica_recovery.sql
DATA += sql/node_retirement.sql sql/node_removal.sql sql/replica_log_image.sql
DATA += sql/handover_reconciliation.sql
DATA += sql/first_shard_coordinator.sql sql/dtx_outcomes.sql
DATA += sql/dtx_driver_wire.sql
DATA += sql/native_prepared_proof.sql
DATA += sql/dtx_driver_replay.sql
DATA += sql/dtx_driver_vote.sql
DATA += sql/dtx_driver_delivery.sql
DATA += sql/node_recovery.sql
DATA += sql/dtx_scoped_poll.sql sql/repair_branch_terminal.sql
DATA += sql/onboarding_prepare.sql
DATA += sql/schema_creation.sql
DATA += sql/node_metadata_sync.sql sql/replica_route.sql sql/onboarding_readiness.sql
DATA += sql/learner_storage.sql sql/learner_baseline.sql sql/decision_projection_replay.sql
DATA += sql/replica_recovery.sql
DATA += sql/replay_recovery_catalog.sql
DATA += sql/replica_move_prepare.sql sql/replica_move_switch.sql
DATA += sql/replica_cleanup_fence.sql sql/replica_move_cleanup.sql
DATA += sql/parwal_batch_verification.sql sql/parwal_foreign_verification.sql
DATA += sql/table_activation.sql sql/node_admission.sql
DATA += sql/replica_schema.sql
DATA += sql/scale_operation_status.sql
DATA += sql/replayed_verdict.sql sql/former_coordinator_dispatch.sql sql/native_prepared_verdict.sql sql/readonly_branch_finish.sql sql/decision_retry_recovery.sql

PG_CPPFLAGS = -I$(CURDIR)/include -I$(shell $(PG_CONFIG) --includedir)
PG_CFLAGS += -Werror=implicit-function-declaration
ifdef SHARD_XID_RING_BITS
PG_CPPFLAGS += -DSHARD_XID_TEST_BITS=$(SHARD_XID_RING_BITS)
endif
ifdef SHARDPG_FAULT_TESTING
PG_CPPFLAGS += -DSHARDPG_FAULT_TESTING
endif
SHLIB_LINK += -L$(shell $(PG_CONFIG) --libdir) -lpq

REGRESS = \
	01_extension_create \
	02_partition_map_basic \
	03_node_map_basic \
	04_partition_constraints \
	05_node_constraints \
	06_secondary_nodes_array \
	07_version_control \
	08_schema_existence \
	09_extension_drop_recreate \
	10_citus_coexistence \
	11_cache_api \
	12_cache_invalidate \
	13_cache_stats \
	14_local_routing \
	15_remote_routing \
	16_partition_not_found \
	17_node_down_routing \
	18_metadata_version \
	19_concurrent_update \
	20_bench_routing \
	21_partwal_dir_create \
	22_partwal_dir_permissions \
	23_partwal_dir_cleanup \
	24_partwal_header_format \
	25_partwal_header_fields \
	26_partwal_boundary_conditions \
	27_partwal_crash_recovery \
	28_demux_shmem \
	29_count_parwal_records \
	30_demux_progress \
	31_demux_latency_stats \
	32_read_all_headers \
	33_partition_lsn_monotone \
	34_writer_deduplication \
	35_demux_worker_active \
	36_parwal_multi_partition \
	37_demux_full_cycle

REGRESS_OPTS = --inputdir=test --outputdir=/tmp/pg_partdist_regress

# PGXS installs both files in $(bindir), so the wrapper can import its sibling.
SCRIPTS += tools/shardpgctl/shardpgctl tools/shardpgctl/shardpgctl.py

PG_CONFIG = /work/pg-install/bin/pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
