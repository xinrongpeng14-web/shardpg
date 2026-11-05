#include "raft_control_membership.h"
#include "raft_membership_replay.h"
#include <errno.h>
#include <string.h>
#include <limits.h>

int
raft_control_build_change(const RaftMembershipMachine *machine,
                          RaftMembershipEvent event, uint32_t target,
                          const unsigned char request[16], uint64_t index,
                          uint64_t term, RaftMembershipConfig *out)
{
    RaftMembershipConfig next;
    RaftMembershipMachine preview;
    int i, position = -1, n = 0;

    if (!machine || !request || !out || machine->has_pending || !index || !term ||
        raft_membership_config_validate(machine ? &machine->committed : NULL) < 0)
        goto bad;
    next = machine->committed;
    preview = *machine;
    if (event == RAFT_MEMBERSHIP_EVENT_FINAL)
    {
        if (target != 0 || next.phase != RAFT_MEMBERSHIP_JOINT ||
            memcmp(next.change_id, request, 16) != 0)
            goto bad;
        next.phase = RAFT_MEMBERSHIP_STABLE;
        next.old_count = next.new_count;
        memcpy(next.old_voters, next.new_voters,
               next.new_count * sizeof(next.old_voters[0]));
        memset(next.new_voters, 0, sizeof(next.new_voters));
        next.new_count = 0;
    }
    else
    {
        if (next.phase != RAFT_MEMBERSHIP_STABLE || !target || target >= UINT16_MAX)
            goto bad;
        for (i = 0; i < next.learner_count; i++)
            if (next.learners[i] == target)
                position = i;
        if (event == RAFT_MEMBERSHIP_EVENT_LEARNER_ADD)
        {
            if (position >= 0 || next.learner_count >= RAFT_MEMBERSHIP_MAX_PEERS ||
                raft_membership_is_voter(&next, target) != 0)
                goto bad;
            position = 0;
            while (position < next.learner_count && next.learners[position] < target)
                position++;
            memmove(&next.learners[position + 1], &next.learners[position],
                    (next.learner_count - position) * sizeof(next.learners[0]));
            next.learners[position] = target;
            next.learner_count++;
        }
        else if (event == RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT)
        {
            if (position < 0 || next.old_count >= RAFT_MEMBERSHIP_MAX_PEERS)
                goto bad;
            memmove(&next.learners[position], &next.learners[position + 1],
                    (next.learner_count - position - 1) * sizeof(next.learners[0]));
            next.learner_count--;
            for (i = 0; i < next.old_count; i++)
            {
                if (n == i && target < next.old_voters[i])
                    next.new_voters[n++] = target;
                next.new_voters[n++] = next.old_voters[i];
            }
            if (n == next.old_count)
                next.new_voters[n++] = target;
            next.new_count = (uint16_t) n;
            next.phase = RAFT_MEMBERSHIP_JOINT;
        }
        else if (event == RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT)
        {
            if (next.old_count <= 1 || raft_membership_is_voter(&next, target) != 1)
                goto bad;
            for (i = 0; i < next.old_count; i++)
                if (next.old_voters[i] != target)
                    next.new_voters[n++] = next.old_voters[i];
            next.new_count = (uint16_t) n;
            next.phase = RAFT_MEMBERSHIP_JOINT;
        }
        else
            goto bad;
        memcpy(next.change_id, request, 16);
    }
    next.config_index = index;
    next.config_term = term;
    if (raft_membership_machine_append(&preview, event, target, &next) < 0)
        goto bad;
    *out = next;
    return 0;
bad:
    errno = EINVAL;
    return -1;
}

int
raft_control_outgoing_leader_pending(const RaftMembershipMachine *m,
                                     uint32_t leader, uint64_t term)
{
    if (!m || !leader || leader >= UINT16_MAX || !term || term > INT64_MAX ||
        raft_membership_machine_quorum(m, NULL, 0) < 0)
        return 0;
    return m->has_pending && m->pending_event == RAFT_MEMBERSHIP_EVENT_FINAL &&
           m->committed.phase == RAFT_MEMBERSHIP_JOINT &&
           m->effective.phase == RAFT_MEMBERSHIP_STABLE &&
           m->effective.config_term == term &&
           raft_membership_is_voter(&m->committed, leader) == 1 &&
           raft_membership_is_voter(&m->effective, leader) == 0;
}

static int
same_config(const RaftMembershipConfig *a, const RaftMembershipConfig *b)
{
    unsigned char x[RAFT_MEMBERSHIP_MAX_BLOB], y[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t nx, ny;
    return raft_membership_encode_snapshot(a,x,sizeof(x),&nx) == 0 &&
           raft_membership_encode_snapshot(b,y,sizeof(y),&ny) == 0 &&
           nx == ny && memcmp(x,y,nx) == 0;
}

int
raft_control_outgoing_append_allowed(const RaftMembershipMachine *m,
                                     uint32_t leader, uint64_t current_term,
                                     uint64_t request_term,
                                     uint64_t prev_index, uint64_t prev_term,
                                     uint64_t leader_commit,
                                     uint64_t entry_index, uint64_t entry_term,
                                     const char *config_payload)
{
    RaftMembershipConfig config;
    RaftMembershipEvent event;
    uint32_t target;
    uint64_t final_index;

    if (current_term != request_term ||
        !raft_control_outgoing_leader_pending(m, leader, current_term))
        return 0;
    final_index = m->effective.config_index;
    if (!final_index || prev_index > INT64_MAX || prev_term > request_term ||
        (prev_index == 0) != (prev_term == 0) || leader_commit > final_index)
        return 0;
    if (!entry_index)
        return entry_term == 0 && config_payload == NULL &&
               prev_index == final_index && prev_term == m->effective.config_term;
    /* The preceding term is verified against RDL by the normal AE path.
     * Only this exact durable configuration may be retransmitted. */
    return entry_index == final_index && prev_index == final_index - 1 &&
           entry_term == m->effective.config_term && config_payload != NULL &&
           raft_membership_record_decode(config_payload, entry_index, entry_term,
                                          &event, &target, &config) == 0 &&
           event == RAFT_MEMBERSHIP_EVENT_FINAL && target == 0 &&
           same_config(&config, &m->effective);
}

int
raft_control_ack_update(RaftControlDurableAck *slot, const RaftMembershipMachine *current,
                        uint32_t leader_node, uint64_t leader_term,
                        const RaftMembershipConfig *sent_config, uint64_t sent_term,
                        uint32_t peer_node, uint64_t response_term, uint64_t match_index,
                        uint64_t leader_last_index, int durable_ack)
{
    RaftControlDurableAck next;
    const RaftMembershipConfig *cfg;
    unsigned i;
    int replica = 0, same_generation;

    if (!slot || !current || !sent_config || slot->valid > 1 ||
        !leader_node || leader_node >= UINT16_MAX || !peer_node || peer_node >= UINT16_MAX ||
        leader_node == peer_node || !leader_term || leader_term > INT64_MAX ||
        sent_term != leader_term || response_term != leader_term || durable_ack != 1 ||
        leader_last_index > INT64_MAX || match_index > leader_last_index ||
        current->log_commit_index > leader_last_index ||
        raft_membership_machine_quorum(current,NULL,0) < 0 ||
        !same_config(&current->effective,sent_config)) goto bad;
    cfg = &current->effective;
    if (raft_membership_is_voter(cfg,leader_node) != 1 || match_index < cfg->config_index)
        goto bad;
    replica = raft_membership_is_voter(cfg,peer_node) == 1;
    for (i=0; i<cfg->learner_count; i++)
        if (cfg->learners[i]==peer_node) replica=1;
    if (!replica) goto bad;
    if (slot->valid && (slot->peer_node != peer_node || slot->leader_term > leader_term ||
                        slot->group_id != cfg->identity.group_id ||
                        slot->group_generation != cfg->identity.group_generation ||
                        memcmp(slot->cluster_uuid,cfg->identity.cluster_uuid,16) != 0))
        goto bad;
    same_generation = slot->valid && slot->leader_term == leader_term &&
                      slot->config_index == cfg->config_index && slot->config_term == cfg->config_term;
    if (same_generation && !same_config(&slot->config,cfg)) goto bad;
    if (same_generation && slot->match_index > leader_last_index) goto bad;
    memset(&next,0,sizeof(next));
    memcpy(next.cluster_uuid,cfg->identity.cluster_uuid,16);
    next.group_id=cfg->identity.group_id;
    next.group_generation=cfg->identity.group_generation;
    next.leader_term=leader_term;
    next.config_index=cfg->config_index;
    next.config_term=cfg->config_term;
    next.peer_node=peer_node;
    next.match_index=same_generation && slot->match_index > match_index ? slot->match_index : match_index;
    next.valid=1;
    next.config=*cfg;
    *slot=next;
    return 0;
bad:
    errno=EINVAL;
    return -1;
}

int
raft_control_validate_catchup(const RaftMembershipMachine *local, uint64_t term,
                              const RaftControlCatchupEvidence *e,
                              const RaftControlDurableAck *ack)
{
    const RaftMembershipConfig *cfg;
    unsigned i;
    int learner = 0;
    if (!local || !e || !ack || !term || term > INT64_MAX || local->has_pending ||
        raft_membership_config_validate(&local->committed) < 0 ||
        raft_membership_machine_quorum(local,NULL,0) < 0 ||
        !same_config(&local->committed,&local->effective)) goto bad;
    cfg = &local->committed;
    if (cfg->phase != RAFT_MEMBERSHIP_STABLE || !e->target_node ||
        e->target_node >= UINT16_MAX) goto bad;
    for (i=0; i<cfg->learner_count; i++) if (cfg->learners[i]==e->target_node) learner=1;
    if (!learner || raft_membership_is_voter(cfg,e->target_node) != 0 ||
        ack->valid != 1 || ack->peer_node != e->target_node || ack->leader_term != term ||
        ack->group_id != cfg->identity.group_id ||
        ack->group_generation != cfg->identity.group_generation ||
        memcmp(ack->cluster_uuid,cfg->identity.cluster_uuid,16) != 0 ||
        ack->config_index != cfg->config_index || ack->config_term != cfg->config_term ||
        ack->match_index != e->leader_match_index || !same_config(&ack->config,cfg) ||
        !same_config(cfg,&e->remote_committed) || !same_config(cfg,&e->remote_effective) ||
        e->leader_term != term || e->ack_term != term ||
        e->ack_config_index != cfg->config_index || e->ack_config_term != cfg->config_term ||
        e->local_commit_index != local->log_commit_index || e->local_last_index > INT64_MAX ||
        e->local_commit_index < cfg->config_index || e->local_commit_index > e->local_last_index ||
        e->leader_match_index < e->local_commit_index || e->leader_match_index > e->local_last_index ||
        e->remote_commit_index < e->local_commit_index || e->remote_commit_index > e->remote_last_index ||
        e->remote_applied_index < e->local_commit_index || e->remote_applied_index > e->remote_commit_index ||
        e->remote_last_index < e->leader_match_index || e->remote_last_index > INT64_MAX)
        goto bad;
    return 0;
bad:
    errno=EINVAL;
    return -1;
}

int
raft_control_request_scan_begin(RaftControlRequestScan *scan, const unsigned char request[16])
{
    unsigned char copy[16];
    unsigned i;
    int nonzero = 0;
    if (!scan || !request) goto bad;
    for (i=0;i<16;i++) if (request[i]) nonzero=1;
    if (!nonzero) goto bad;
    memcpy(copy,request,16);
    memset(scan,0,sizeof(*scan));
    memcpy(scan->request,copy,16);
    return 0;
bad:
    errno=EINVAL;
    return -1;
}

int
raft_control_request_scan_observe(RaftControlRequestScan *scan, uint64_t index,
                                  RaftMembershipEvent event, uint32_t target,
                                  const RaftMembershipConfig *config)
{
    if (!scan || scan->failed || !config || !index || index <= scan->previous_index ||
        index != config->config_index || raft_membership_config_validate(config) < 0 ||
        event < RAFT_MEMBERSHIP_EVENT_LEARNER_ADD || event > RAFT_MEMBERSHIP_EVENT_FINAL ||
        ((event == RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT || event == RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT) ?
         config->phase != RAFT_MEMBERSHIP_JOINT : config->phase != RAFT_MEMBERSHIP_STABLE) ||
        (event == RAFT_MEMBERSHIP_EVENT_FINAL ? target != 0 : (!target || target >= UINT16_MAX)))
        goto bad;
    /* A scan covers exactly one durable group incarnation, including entries
     * with another request UUID. Otherwise a foreign group could supply a
     * matching UUID/FINAL at the same index and masquerade as this outcome. */
    if (scan->identity_bound &&
        (scan->identity.group_id != config->identity.group_id ||
         scan->identity.group_generation != config->identity.group_generation ||
         memcmp(scan->identity.cluster_uuid, config->identity.cluster_uuid, 16)))
        goto bad;
    scan->identity = config->identity;
    scan->identity_bound = 1;
    scan->previous_index=index;
    if (memcmp(scan->request,config->change_id,16) != 0)
        return 0;
    if (event == RAFT_MEMBERSHIP_EVENT_FINAL)
    {
        if (scan->final_index || !scan->origin_index ||
            (scan->origin_event != RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT &&
             scan->origin_event != RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT)) goto bad;
        scan->final_index=index;
    }
    else
    {
        if (scan->origin_index || scan->final_index) goto bad;
        scan->origin_index=index;
        scan->origin_event=(uint32_t)event;
        scan->origin_target=target;
    }
    return 0;
bad:
    if (scan) scan->failed=1;
    errno=EILSEQ;
    return -1;
}

int
raft_control_request_scan_result(const RaftControlRequestScan *scan,
                                 RaftMembershipEvent wanted, uint32_t target,
                                 uint64_t committed_index,
                                 uint64_t *index_out, int *committed_out)
{
    uint64_t index;
    if (!scan || scan->failed || !index_out || !committed_out ||
        wanted < RAFT_MEMBERSHIP_EVENT_LEARNER_ADD || wanted > RAFT_MEMBERSHIP_EVENT_FINAL ||
        (wanted == RAFT_MEMBERSHIP_EVENT_FINAL ? target != 0 : (!target || target >= UINT16_MAX)) ||
        committed_index > INT64_MAX)
    { errno=EINVAL; return -1; }
    if (!scan->origin_index)
    { *index_out=0; *committed_out=0; return 0; }
    if (wanted == RAFT_MEMBERSHIP_EVENT_FINAL)
    {
        if (scan->origin_event != RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT &&
            scan->origin_event != RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT)
        { errno=EEXIST; return -1; }
        index=scan->final_index;
    }
    else
    {
        if (scan->origin_event != (uint32_t)wanted || scan->origin_target != target)
        { errno=EEXIST; return -1; }
        index=scan->origin_index;
    }
    *index_out=index;
    *committed_out=index && index<=committed_index;
    return index ? 1 : 0;
}
