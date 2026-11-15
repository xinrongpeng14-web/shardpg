#include "raft_membership_replay.h"
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <limits.h>

static int hex_value(char c);

static void cleanup_hex(const unsigned char *bytes,char out[33])
{
    static const char digits[]="0123456789abcdef";unsigned i;
    for(i=0;i<16;i++){out[i*2]=digits[bytes[i]>>4];out[i*2+1]=digits[bytes[i]&15];}
    out[32]=0;
}

int raft_cleanup_fence_encode(int release,const RaftCleanupFence *f,char *out,size_t cap)
{
    char request[33],source[33],target[33];int n;
    if(!f || !out || !cap || (release!=0 && release!=1)){errno=EINVAL;return -1;}
    cleanup_hex(f->request,request);cleanup_hex(f->source_incarnation,source);
    cleanup_hex(f->target_incarnation,target);
    n=snprintf(out,cap,"\"F1:%c:%s:%s:%s:%u:%u:%llu:%llu:%llu:%llu:%llu\"",
        release?'R':'B',request,source,target,f->source_node,f->target_node,
        (unsigned long long)f->group_generation,(unsigned long long)f->config_index,
        (unsigned long long)f->config_term,(unsigned long long)f->route_index,
        (unsigned long long)f->route_term);
    if(n<0 || (size_t)n>=cap || (unsigned)n>=RAFT_CLEANUP_RECORD_MAX)
    {errno=EMSGSIZE;return -1;}
    return 0;
}

static int cleanup_unhex(const char **cursor,const char *end,unsigned char out[16])
{
    const char *s=*cursor;
    unsigned i;
    if(s>end || (size_t)(end-s)<32)return -1;
    for(i=0;i<16;i++) {
        int a=hex_value(s[i*2]),b=hex_value(s[i*2+1]);
        if(a<0 || b<0)return -1;
        out[i]=(unsigned char)((a<<4)|b);
    }
    *cursor=s+32;
    return 0;
}

static int cleanup_number(const char **cursor,uint64_t *number)
{
    const char *p=*cursor;
    uint64_t value=0;
    if(*p<'0' || *p>'9')return -1;
    do {
        unsigned digit=(unsigned)(*p++-'0');
        if(value>(UINT64_MAX-digit)/10)return -1;
        value=value*10+digit;
    } while(*p>='0' && *p<='9');
    *cursor=p;*number=value;return 0;
}

int raft_cleanup_fence_decode(const char *payload,int *release,RaftCleanupFence *out)
{
    RaftCleanupFence f={0};char canonical[RAFT_CLEANUP_RECORD_MAX],mode;
    const char *p;uint64_t node1,node2;size_t len;int r;
    if(!payload || !release || !out)goto bad;
    for(len=0;len<RAFT_CLEANUP_RECORD_MAX && payload[len];len++){}
    /* Fixed-width UUID decoding below requires all 96 hexadecimal digits. */
    if(len<108 || len>=RAFT_CLEANUP_RECORD_MAX || strncmp(payload,"\"F1:",4))goto bad;
    p=payload+4;mode=*p++;
    if((mode!='B' && mode!='R') || *p++!=':' ||
       cleanup_unhex(&p,payload+len,f.request)<0 || *p++!=':' ||
       cleanup_unhex(&p,payload+len,f.source_incarnation)<0 || *p++!=':' ||
       cleanup_unhex(&p,payload+len,f.target_incarnation)<0 || *p++!=':' ||
       cleanup_number(&p,&node1)<0 || node1>UINT32_MAX || *p++!=':' ||
       cleanup_number(&p,&node2)<0 || node2>UINT32_MAX || *p++!=':' ||
       cleanup_number(&p,&f.group_generation)<0 || *p++!=':' ||
       cleanup_number(&p,&f.config_index)<0 || *p++!=':' ||
       cleanup_number(&p,&f.config_term)<0 || *p++!=':' ||
       cleanup_number(&p,&f.route_index)<0 || *p++!=':' ||
       cleanup_number(&p,&f.route_term)<0 || *p++!='"' || *p)goto bad;
    f.source_node=(uint32_t)node1;f.target_node=(uint32_t)node2;r=mode=='R';
    if(raft_cleanup_fence_encode(r,&f,canonical,sizeof canonical)<0 || strcmp(payload,canonical))goto bad;
    *release=r;*out=f;return 0;
bad:errno=EILSEQ;return -1;
}

int raft_cleanup_request_scan_begin(RaftCleanupRequestScan *scan,const RaftCleanupFence *wanted)
{
    unsigned char nonzero=0;unsigned i;
    if(!scan || !wanted){errno=EINVAL;return -1;}
    for(i=0;i<sizeof(wanted->request);i++)nonzero|=wanted->request[i];
    if(!nonzero){errno=EINVAL;return -1;}
    memset(scan,0,sizeof(*scan));scan->wanted=*wanted;return 0;
}

int raft_cleanup_request_scan_entry(RaftCleanupRequestScan *scan,uint64_t index,
                                    const char *op,const char *payload)
{
    RaftCleanupFence found;char expected[RAFT_CLEANUP_RECORD_MAX];int release;
    if(!scan || !index || !op){errno=EINVAL;return -1;}
    if(strcmp(op,RAFT_OP_CLEANUP_BEGIN) && strcmp(op,RAFT_OP_CLEANUP_RELEASE))return 0;
    if(raft_cleanup_fence_decode(payload,&release,&found)<0 ||
       release!=(strcmp(op,RAFT_OP_CLEANUP_RELEASE)==0))goto bad;
    if(memcmp(scan->wanted.request,found.request,sizeof(found.request)))return 0;
    if(raft_cleanup_fence_encode(release,&scan->wanted,expected,sizeof(expected))<0)goto bad;
    if(strcmp(expected,payload))return 1;
    if(!release) {
        if(scan->begin_index || scan->release_index)goto bad;
        scan->begin_index=index;
    } else {
        if(!scan->begin_index || scan->release_index || index<=scan->begin_index)goto bad;
        scan->release_index=index;
    }
    return 0;
bad:errno=EILSEQ;return -1;
}

static int
record_event_valid(RaftMembershipEvent event, uint32_t target)
{
    return event >= RAFT_MEMBERSHIP_EVENT_LEARNER_ADD &&
           event <= RAFT_MEMBERSHIP_EVENT_FINAL &&
           ((event == RAFT_MEMBERSHIP_EVENT_FINAL && target == 0) ||
            (event != RAFT_MEMBERSHIP_EVENT_FINAL && target > 0 && target < UINT16_MAX));
}

int
raft_membership_record_encode(RaftMembershipEvent event, uint32_t target,
                              const RaftMembershipConfig *config, char *out, size_t cap)
{
    static const char hex[] = "0123456789abcdef";
    unsigned char blob[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t n, i, used;
    int prefix;
    if (!out || !cap || !record_event_valid(event, target) ||
        raft_membership_encode_snapshot(config, blob, sizeof(blob), &n) < 0)
        goto invalid;
    prefix = snprintf(out, cap, "{\"v\":1,\"event\":%u,\"target\":%u,\"config\":\"",
                      (unsigned) event, target);
    if (prefix < 0 || (size_t) prefix >= cap) goto overflow;
    used = (size_t) prefix;
    if (n > (RAFT_MEMBERSHIP_RECORD_MAX - used - 3) / 2 ||
        n > (cap - used - 1) / 2 || used + n * 2 + 3 > cap)
        goto overflow;
    for (i = 0; i < n; i++) { out[used++] = hex[blob[i] >> 4]; out[used++] = hex[blob[i] & 15]; }
    out[used++] = '"'; out[used++] = '}'; out[used] = 0;
    return 0;
overflow:
    errno = EMSGSIZE;
    return -1;
invalid:
    errno = EINVAL;
    return -1;
}

static int
hex_value(char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

static int
read_number(const char **cursor, uint32_t *number)
{
    const char *p = *cursor;
    uint32_t v = 0;
    if (*p < '0' || *p > '9') return -1;
    do {
        unsigned d = (unsigned)(*p++ - '0');
        if (v > (UINT32_MAX - d) / 10) return -1;
        v = v * 10 + d;
    } while (*p >= '0' && *p <= '9');
    *number = v; *cursor = p;
    return 0;
}

int
raft_membership_record_decode(const char *payload, uint64_t index, uint64_t term,
                              RaftMembershipEvent *event, uint32_t *target,
                              RaftMembershipConfig *config)
{
    uint32_t ev, node;
    const char *p;
    size_t off;
    size_t len, i, bytes;
    unsigned char blob[RAFT_MEMBERSHIP_MAX_BLOB];
    RaftMembershipConfig tmp;
    char canonical[RAFT_MEMBERSHIP_RECORD_MAX];
    if (!payload || !event || !target || !config || !index || !term) goto bad;
    for (len = 0; len < RAFT_MEMBERSHIP_RECORD_MAX && payload[len]; len++) {}
    if (len >= RAFT_MEMBERSHIP_RECORD_MAX || strncmp(payload, "{\"v\":1,\"event\":", 15)) goto bad;
    p = payload + 15;
    if (read_number(&p, &ev) < 0 || strncmp(p, ",\"target\":", 10)) goto bad;
    p += 10;
    if (read_number(&p, &node) < 0 || strncmp(p, ",\"config\":\"", 11)) goto bad;
    p += 11; off = (size_t)(p - payload);
    if (len < off + 2 || payload[len-2] != '"' || payload[len-1] != '}') goto bad;
    bytes = len - off - 2;
    if ((bytes & 1) || bytes / 2 > sizeof(blob)) goto bad;
    bytes /= 2;
    for (i = 0; i < bytes; i++)
    {
        int a = hex_value(payload[off + i*2]), b = hex_value(payload[off + i*2 + 1]);
        if (a < 0 || b < 0) goto bad;
        blob[i] = (unsigned char)((a << 4) | b);
    }
    if (ev > RAFT_MEMBERSHIP_EVENT_FINAL ||
        !record_event_valid((RaftMembershipEvent)ev, node) ||
        raft_membership_decode_snapshot(blob, bytes, &tmp) < 0 ||
        tmp.config_index != index || tmp.config_term != term ||
        raft_membership_record_encode((RaftMembershipEvent)ev, node, &tmp, canonical, sizeof(canonical)) < 0 ||
        strcmp(payload, canonical)) goto bad;
    *event = (RaftMembershipEvent)ev; *target = node; *config = tmp;
    return 0;
bad:
    errno = EILSEQ;
    return -1;
}

static int
replay_begin(RaftMembershipReplay *r, const RaftMembershipConfig *genesis,
             uint64_t last, uint64_t committed, int control)
{
    RaftMembershipReplay tmp;
    if (!r || !genesis ||
        (control ? genesis->identity.group_id != 0 || genesis->identity.group_generation != 1 :
                   genesis->identity.group_id == 0 || genesis->old_count != 1 ||
                   genesis->identity.group_generation != genesis->identity.group_id + 1) ||
        genesis->config_index || genesis->config_term || genesis->phase != RAFT_MEMBERSHIP_STABLE ||
        genesis->learner_count || last > INT64_MAX || committed > last)
        goto invalid;
    memset(&tmp, 0, sizeof(tmp));
    if (raft_membership_machine_init(&tmp.machine, genesis, 0) < 0) goto invalid;
    tmp.next_index = 1; tmp.end_index = last; tmp.commit_index = committed;
    *r = tmp;
    return 0;
invalid:
    errno = EINVAL;
    return -1;
}

int
raft_membership_replay_begin(RaftMembershipReplay *r, const RaftMembershipConfig *genesis,
                             uint64_t last, uint64_t committed)
{
    return replay_begin(r, genesis, last, committed, 0);
}

int
raft_membership_replay_begin_control(RaftMembershipReplay *r, const RaftMembershipConfig *genesis,
                                     uint64_t last, uint64_t committed)
{
    return replay_begin(r, genesis, last, committed, 1);
}

int
raft_membership_replay_entry(RaftMembershipReplay *r, uint64_t index, uint64_t term,
                             const char *payload)
{
    return raft_membership_replay_entry_fenced(r,index,term,payload?"OP_CONFIG":NULL,payload);
}

int
raft_membership_replay_entry_fenced(RaftMembershipReplay *r, uint64_t index, uint64_t term,
                                    const char *operation,const char *payload)
{
    RaftMembershipReplay tmp;
    RaftMembershipConfig cfg;
    RaftMembershipEvent event;
    RaftCleanupFence fence;
    int release;
    uint32_t target;
    if (!r || index != r->next_index || index > r->end_index ||
        !term || term > INT64_MAX || term < r->previous_term) goto bad;
    tmp = *r;
    if(operation && !strcmp(operation,"OP_CONFIG")) {
        if(!payload || raft_membership_record_decode(payload,index,term,&event,&target,&cfg)<0 ||
           raft_membership_machine_append(&tmp.machine,event,target,&cfg)<0)goto bad;
    } else if(operation && (!strcmp(operation,RAFT_OP_CLEANUP_BEGIN) ||
                            !strcmp(operation,RAFT_OP_CLEANUP_RELEASE))) {
        if(!r->allow_cleanup_fence || !payload || raft_cleanup_fence_decode(payload,&release,&fence)<0 ||
           release!=(!strcmp(operation,RAFT_OP_CLEANUP_RELEASE)) ||
           raft_membership_cleanup_append(&tmp.machine,release,index,&fence)<0)goto bad;
    }
    if (raft_membership_machine_commit(&tmp.machine,
            index < tmp.commit_index ? index : tmp.commit_index, index) < 0) goto bad;
    tmp.next_index++; tmp.previous_term = term; *r = tmp;
    return 0;
bad:
    errno = EILSEQ;
    return -1;
}

int
raft_membership_replay_checkpoint(RaftMembershipReplay *r,
                                  const RaftMembershipConfig *checkpoint,
                                  uint64_t index, uint64_t term)
{
    RaftMembershipReplay tmp;
    unsigned char a[RAFT_MEMBERSHIP_MAX_BLOB], b[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t na, nb;

    if (!r || !checkpoint || !index || index > r->commit_index ||
        index > r->end_index || r->next_index != index + 1 || r->machine.cleanup_pending ||
        term != r->previous_term || r->machine.has_pending ||
        r->machine.log_commit_index != index ||
        raft_membership_validate_snapshot_context(checkpoint,
            &r->machine.committed.identity, index, term) < 0 ||
        raft_membership_encode_snapshot(checkpoint, a, sizeof(a), &na) < 0 ||
        raft_membership_encode_snapshot(&r->machine.committed, b, sizeof(b), &nb) < 0 ||
        na != nb || memcmp(a, b, na))
    { errno = EILSEQ; return -1; }
    tmp = *r;
    if (raft_membership_machine_init(&tmp.machine, checkpoint, index) < 0)
        return -1;
    /* The cache encodes configuration only. The verified retained prefix has
     * already reconstructed the fence; it must survive this local checkpoint. */
    tmp.machine.cleanup=r->machine.cleanup;
    tmp.machine.cleanup_active=r->machine.cleanup_active;
    *r = tmp;
    return 0;
}

int
raft_membership_replay_finish(const RaftMembershipReplay *r, RaftMembershipMachine *out)
{
    if (!r || !out || r->next_index != r->end_index + 1 ||
        r->machine.log_commit_index != r->commit_index)
    { errno = EILSEQ; return -1; }
    *out = r->machine;
    return 0;
}
