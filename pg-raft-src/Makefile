MODULE_big = pg_raft
OBJS = \
	src/pg_raft.o \
	src/raft_leader.o \
	src/raft_consensus.o \
	src/raft_history.o \
	src/raft_seen_index.o \
	src/raft_cluster_identity.o \
	src/raft_cluster_identity_pg.o \
	src/raft_membership.o \
	src/raft_control_membership.o \
	src/raft_control_prefix.o \
	src/raft_control_data_history.o \
	src/raft_data_prefix.o \
	src/raft_learner_stage.o \
	src/raft_node_identity.o \
	src/raft_node_identity_rdl.o \
	src/raft_membership_replay.o \
	src/raft_local_incarnation.o \
	src/raft_local_incarnation_pg.o \
	src/raft_durable_log.o \
	src/raft_apply.o \
	src/raft_remote.o \
	src/raft_service_probe.o \
	src/raft_auth_context.o \
	src/topology_monitor.o

EXTENSION = pg_raft
DATA = sql/node_identity_inventory.sql sql/committed_data.sql  sql/pg_raft--1.0.sql sql/first_shard_decision.sql sql/membership_capability.sql sql/peer_identity_rpc.sql sql/group_bootstrap.sql sql/allocation_verify.sql sql/group_allocation_request.sql sql/data_group_bootstrap.sql sql/local_incarnation_status.sql sql/membership_status.sql sql/control_add_learner.sql sql/control_membership.sql sql/node_identity.sql sql/node_identity_status.sql sql/node_identity_stage.sql sql/node_address.sql sql/node_activate.sql sql/service_connectivity.sql sql/local_replica_recovery.sql sql/group_lifetime_status.sql sql/control_term_barrier.sql sql/control_prefix.sql sql/data_group_admission.sql sql/data_prefix.sql sql/data_learner_stage.sql sql/data_learner_import.sql sql/data_learner_baseline.sql sql/data_learner_admission.sql sql/data_learner_readiness.sql sql/data_membership.sql sql/local_primary_recovery.sql sql/original_replica_recovery.sql sql/data_replica_retirement.sql
DATA += sql/node_retirement.sql
DATA += sql/handover_reconciliation.sql
DATA += sql/auth_connection.sql
DATA += sql/replication_protocol.sql
DATA += sql/managed_database.sql
DATA += sql/local_history.sql
DATA += sql/dtx_driver_seal.sql

PG_CONFIG ?= $(if $(wildcard $(CURDIR)/../pg-install/bin/pg_config),$(CURDIR)/../pg-install/bin/pg_config,pg_config)

PG_CPPFLAGS = -I$(CURDIR)/include -I$(CURDIR)/../pg-partdist-src/include -I$(shell $(PG_CONFIG) --includedir) $(shell $(PG_CONFIG) --cppflags)
ifdef SHARDPG_FAULT_TESTING
PG_CPPFLAGS += -DSHARDPG_FAULT_TESTING
endif
SHLIB_LINK += $(shell $(PG_CONFIG) --ldflags) -lpq
EXTRA_CLEAN += pg_raft_init_history pg_raft_init_new_cluster pg_raft_repair_history_component pg_raft_repair_cluster_identity pg_raft_repair_local_incarnation pg_raft_node_genesis

PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

all: pg_raft_init_history pg_raft_init_new_cluster pg_raft_repair_history_component pg_raft_repair_cluster_identity pg_raft_repair_local_incarnation pg_raft_node_genesis

pg_raft_init_history: tools/raft_init_history.c src/raft_seen_index.c include/raft_seen_index.h src/raft_cluster_identity.c include/raft_cluster_identity.h src/raft_local_incarnation.c include/raft_local_incarnation.h src/raft_durable_log.c include/raft_durable_log.h include/raft_bootstrap_format.h
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_init_history.c src/raft_seen_index.c src/raft_cluster_identity.c src/raft_local_incarnation.c src/raft_durable_log.c -o $@

pg_raft_init_new_cluster: tools/raft_init_new_cluster.c include/raft_bootstrap_format.h src/raft_seen_index.c src/raft_cluster_identity.c src/raft_local_incarnation.c src/raft_node_identity.c src/raft_durable_log.c
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_init_new_cluster.c src/raft_seen_index.c src/raft_cluster_identity.c src/raft_local_incarnation.c src/raft_node_identity.c src/raft_durable_log.c -o $@

pg_raft_repair_history_component: tools/raft_repair_history_component.c src/raft_seen_index.c include/raft_seen_index.h
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_repair_history_component.c src/raft_seen_index.c -o $@

pg_raft_repair_cluster_identity: tools/raft_repair_cluster_identity.c src/raft_cluster_identity.c include/raft_cluster_identity.h
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_repair_cluster_identity.c src/raft_cluster_identity.c -o $@

pg_raft_repair_local_incarnation: tools/raft_repair_local_incarnation.c src/raft_local_incarnation.c include/raft_local_incarnation.h src/raft_cluster_identity.c include/raft_cluster_identity.h
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_repair_local_incarnation.c src/raft_local_incarnation.c src/raft_cluster_identity.c -o $@

pg_raft_node_genesis: tools/raft_node_genesis.c src/raft_node_identity.c include/raft_node_identity.h src/raft_cluster_identity.c include/raft_cluster_identity.h
	$(CC) -std=c11 -O2 -Wall -Wextra -Iinclude tools/raft_node_genesis.c src/raft_node_identity.c src/raft_cluster_identity.c -o $@

install: install-history
.PHONY: install-history
install-history: pg_raft_init_history pg_raft_repair_history_component pg_raft_repair_cluster_identity pg_raft_repair_local_incarnation pg_raft_node_genesis
	$(MKDIR_P) '$(DESTDIR)$(bindir)'
	$(INSTALL_PROGRAM) pg_raft_init_history '$(DESTDIR)$(bindir)/pg_raft_init_history'
	$(INSTALL_PROGRAM) pg_raft_repair_history_component '$(DESTDIR)$(bindir)/pg_raft_repair_history_component'
	$(INSTALL_PROGRAM) pg_raft_repair_cluster_identity '$(DESTDIR)$(bindir)/pg_raft_repair_cluster_identity'
	$(INSTALL_PROGRAM) pg_raft_repair_local_incarnation '$(DESTDIR)$(bindir)/pg_raft_repair_local_incarnation'
	$(INSTALL_PROGRAM) pg_raft_node_genesis '$(DESTDIR)$(bindir)/pg_raft_node_genesis'
	$(INSTALL_SCRIPT) tools/pg_raft_initdb '$(DESTDIR)$(bindir)/pg_raft_initdb'
