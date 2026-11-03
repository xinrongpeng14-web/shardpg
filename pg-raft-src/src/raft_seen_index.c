/* Node-local group history; runtime integration lives in raft_history.c. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "raft_seen_index.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define RSI_HEADER_SIZE 40u
#define RSI_RECORD_SIZE 24u
#define RSI_ANCHOR_SIZE 24u
#define RSI_MAX_GROUPS 65536u
#define RSI_LOCK "pg_raft_seen_index.lock.experimental"
#define RSI_DATA "pg_raft_seen_index.experimental"
#define RSI_ANCHOR "pg_raft_seen_anchor.experimental"
#define RSI_NEXT "pg_raft_seen_anchor.next.experimental"

struct RaftSeenIndex
{
    int dirfd, lockfd, datafd, anchorfd;
    char *directory;
    struct stat directory_stat, lock_stat, data_stat, anchor_stat;
    unsigned char header[RSI_HEADER_SIZE], anchor[RSI_ANCHOR_SIZE];
    uint64_t *groups;
    uint64_t count;
    uint32_t tail;
    pid_t owner;
    bool poisoned;
};

static void put32(unsigned char *p, uint32_t v)
{ p[0]=(unsigned char)(v>>24); p[1]=(unsigned char)(v>>16); p[2]=(unsigned char)(v>>8); p[3]=(unsigned char)v; }
static uint32_t get32(const unsigned char *p)
{ return (uint32_t)p[0]<<24 | (uint32_t)p[1]<<16 | (uint32_t)p[2]<<8 | (uint32_t)p[3]; }
static void put64(unsigned char *p, uint64_t v)
{ put32(p,(uint32_t)(v>>32)); put32(p+4,(uint32_t)v); }
static uint64_t get64(const unsigned char *p)
{ return (uint64_t)get32(p)<<32 | get32(p+4); }

/* CRC is a corruption detector, not authentication or an anti-rollback MAC. */
static uint32_t
crc32_update(uint32_t crc, const unsigned char *p, size_t n)
{
    size_t i;
    for (i=0; i<n; i++)
    {
        unsigned int j;
        crc ^= p[i];
        for (j=0; j<8; j++)
            crc = (crc >> 1) ^ (UINT32_C(0xedb88320) & (uint32_t)-(int32_t)(crc & 1));
    }
    return crc;
}

static uint32_t
bound_crc(const unsigned char *header, const unsigned char *payload, size_t n)
{
    uint32_t crc=UINT32_MAX;
    crc=crc32_update(crc, header, RSI_HEADER_SIZE);
    crc=crc32_update(crc, payload, n);
    return ~crc;
}

static int
write_at(int fd, const unsigned char *buf, size_t n, off_t pos)
{
    size_t done=0;
    while (done<n)
    {
        ssize_t z=pwrite(fd, buf+done, n-done, pos+(off_t)done);
        if (z<0 && errno==EINTR) continue;
        if (z<=0) { if (z==0) errno=EIO; return -1; }
        done+=(size_t)z;
    }
    return 0;
}

static int
read_at(int fd, unsigned char *buf, size_t n, off_t pos)
{
    size_t done=0;
    while (done<n)
    {
        ssize_t z=pread(fd, buf+done, n-done, pos+(off_t)done);
        if (z<0 && errno==EINTR) continue;
        if (z<=0) { if (z==0) errno=EIO; return -1; }
        done+=(size_t)z;
    }
    return 0;
}

static int
stat_file(int fd, struct stat *st)
{
    if (fstat(fd,st)<0) return -1;
    if (!S_ISREG(st->st_mode) || st->st_nlink!=1) { errno=EINVAL; return -1; }
    return 0;
}

static bool
same_identity(const struct stat *a, const struct stat *b)
{ return a->st_dev==b->st_dev && a->st_ino==b->st_ino; }

static int
verify_named(RaftSeenIndex *x, const char *name, int fd, const struct stat *saved)
{
    struct stat a,b;
    if (stat_file(fd,&a)<0 || fstatat(x->dirfd,name,&b,AT_SYMLINK_NOFOLLOW)<0)
        return -1;
    if (!S_ISREG(b.st_mode) || b.st_nlink!=1 || !same_identity(&a,&b) ||
        !same_identity(&a,saved)) { errno=ESTALE; return -1; }
    return 0;
}

static int
verify_handle(RaftSeenIndex *x)
{
    struct stat a,b;
    if (!x || x->poisoned) { errno=EIO; return -1; }
    if (x->owner!=getpid()) { errno=ECHILD; return -1; }
    if (fstat(x->dirfd,&a)<0 || lstat(x->directory,&b)<0 ||
        !S_ISDIR(b.st_mode) || !same_identity(&a,&b) ||
        !same_identity(&a,&x->directory_stat) ||
        verify_named(x,RSI_LOCK,x->lockfd,&x->lock_stat)<0 ||
        verify_named(x,RSI_DATA,x->datafd,&x->data_stat)<0 ||
        verify_named(x,RSI_ANCHOR,x->anchorfd,&x->anchor_stat)<0)
    { x->poisoned=true; if (!errno) errno=ESTALE; return -1; }
    return 0;
}

static RaftSeenIndex *
allocate_handle(const char *directory)
{
    RaftSeenIndex *x;
    if (!directory || directory[0]!='/') { errno=EINVAL; return NULL; }
    x=calloc(1,sizeof(*x));
    if (!x) return NULL;
    x->dirfd=x->lockfd=x->datafd=x->anchorfd=-1;
    x->owner=getpid();
    x->directory=strdup(directory);
    if (!x->directory) { free(x); return NULL; }
    x->dirfd=open(directory,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (x->dirfd<0 || fstat(x->dirfd,&x->directory_stat)<0)
    { int e=errno; rsi_close(x); errno=e; return NULL; }
    return x;
}

static int
open_lock(RaftSeenIndex *x, bool create)
{
    int flags=O_RDWR|O_NOFOLLOW|O_CLOEXEC;
    if (create) flags|=O_CREAT|O_EXCL;
    x->lockfd=openat(x->dirfd,RSI_LOCK,flags,0600);
    if (x->lockfd<0 || stat_file(x->lockfd,&x->lock_stat)<0) return -1;
    if (flock(x->lockfd,LOCK_EX|LOCK_NB)<0) return -1;
    if (create && (fsync(x->lockfd)<0 || fsync(x->dirfd)<0)) return -1;
    return 0;
}

/* A stale update may be the only remaining evidence of an interrupted anchor
 * transition. Never adopt the directory as a new empty history or publish an
 * opened one while that evidence exists, including dangling symlinks. */
static int
require_no_pending_anchor(RaftSeenIndex *x)
{
    struct stat pending;

    if (fstatat(x->dirfd, RSI_NEXT, &pending, AT_SYMLINK_NOFOLLOW) == 0)
    {
        errno = EUCLEAN;
        return -1;
    }
    return errno == ENOENT ? 0 : -1;
}

static bool
valid_identity(uint64_t system_identifier, const unsigned char *node)
{
    unsigned char zero[16]={0};
    return system_identifier!=0 && node && memcmp(node,zero,sizeof(zero))!=0;
}

static void
make_header(unsigned char *p, uint64_t system_identifier, const unsigned char *node)
{
    memcpy(p,"RSIDX001",8); put32(p+8,1); put64(p+12,system_identifier);
    memcpy(p+20,node,16); put32(p+36,~crc32_update(UINT32_MAX,p,36));
}

static void
make_anchor(RaftSeenIndex *x, unsigned char *p, uint64_t count, uint32_t tail)
{
    memcpy(p,"RSANC001",8); put64(p+8,count); put32(p+16,tail);
    put32(p+20,bound_crc(x->header,p,20));
}

static int
new_file(RaftSeenIndex *x, const char *name, const unsigned char *data, size_t n, int *fd)
{
    *fd=openat(x->dirfd,name,O_RDWR|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
    if (*fd<0 || write_at(*fd,data,n,0)<0 || fsync(*fd)<0) return -1;
    return 0;
}

RaftSeenIndex *
rsi_create(const char *directory, uint64_t system_identifier, const unsigned char node[16])
{
    RaftSeenIndex *x;
    if (!valid_identity(system_identifier,node)) { errno=EINVAL; return NULL; }
    x=allocate_handle(directory);
    if (!x) return NULL;
    /* The first check avoids creating a lock in an already-known incomplete
     * directory; the second, under the cooperative lock, closes the race
     * with another cooperating initializer. */
    if (require_no_pending_anchor(x)<0 || open_lock(x,true)<0 ||
        require_no_pending_anchor(x)<0) goto fail;
    make_header(x->header,system_identifier,node);
    x->tail=get32(x->header+36);
    make_anchor(x,x->anchor,0,x->tail);
    if (new_file(x,RSI_DATA,x->header,sizeof(x->header),&x->datafd)<0 ||
        new_file(x,RSI_ANCHOR,x->anchor,sizeof(x->anchor),&x->anchorfd)<0 ||
        stat_file(x->datafd,&x->data_stat)<0 ||
        stat_file(x->anchorfd,&x->anchor_stat)<0 || fsync(x->dirfd)<0 ||
        verify_handle(x)<0 || require_no_pending_anchor(x)<0) goto fail;
    return x;
fail:
    { int e=errno; rsi_close(x); errno=e; return NULL; }
}

static bool
already_seen(const RaftSeenIndex *x, uint64_t group)
{
    size_t lo=0, hi=(size_t)x->count;
    while (lo<hi)
    {
        size_t mid=lo+(hi-lo)/2;
        if (x->groups[mid]<group) lo=mid+1;
        else hi=mid;
    }
    return lo<(size_t)x->count && x->groups[lo]==group;
}

static int
compare_group_ids(const void *a, const void *b)
{
    uint64_t x=*(const uint64_t *)a, y=*(const uint64_t *)b;
    return (x>y)-(x<y);
}

RaftSeenIndex *
rsi_open(const char *directory, uint64_t system_identifier, const unsigned char node[16],
         uint64_t required_floor)
{
    RaftSeenIndex *x;
    unsigned char expected[RSI_HEADER_SIZE], record[RSI_RECORD_SIZE];
    uint64_t i, total;
    if (!valid_identity(system_identifier,node)) { errno=EINVAL; return NULL; }
    x=allocate_handle(directory);
    if (!x) return NULL;
    if (open_lock(x,false)<0) goto fail;
    if (require_no_pending_anchor(x)<0) goto fail;
    x->datafd=openat(x->dirfd,RSI_DATA,O_RDWR|O_NOFOLLOW|O_CLOEXEC);
    x->anchorfd=openat(x->dirfd,RSI_ANCHOR,O_RDWR|O_NOFOLLOW|O_CLOEXEC);
    if (x->datafd<0 || x->anchorfd<0 || stat_file(x->datafd,&x->data_stat)<0 ||
        stat_file(x->anchorfd,&x->anchor_stat)<0 ||
        x->data_stat.st_size<(off_t)RSI_HEADER_SIZE ||
        x->anchor_stat.st_size!=(off_t)RSI_ANCHOR_SIZE ||
        read_at(x->datafd,x->header,sizeof(x->header),0)<0 ||
        read_at(x->anchorfd,x->anchor,sizeof(x->anchor),0)<0) goto invalid;
    make_header(expected,system_identifier,node);
    if (memcmp(expected,x->header,sizeof(expected)) || memcmp(x->anchor,"RSANC001",8) ||
        get32(x->anchor+20)!=bound_crc(x->header,x->anchor,20)) goto invalid;
    total=get64(x->anchor+8);
    if (total>RSI_MAX_GROUPS || total<required_floor ||
        x->data_stat.st_size!=(off_t)(RSI_HEADER_SIZE+total*RSI_RECORD_SIZE)) goto invalid;
    if (total && !(x->groups=calloc((size_t)total,sizeof(*x->groups)))) goto fail;
    x->tail=get32(x->header+36);
    for (i=0; i<total; i++)
    {
        uint64_t group;
        if (read_at(x->datafd,record,sizeof(record),(off_t)(RSI_HEADER_SIZE+i*RSI_RECORD_SIZE))<0)
            goto fail;
        group=get64(record+8);
        if (get64(record)!=i+1 || group>INT64_MAX ||
            get32(record+16)!=x->tail || get32(record+20)!=bound_crc(x->header,record,20)) goto invalid;
        x->groups[x->count++]=group;
        x->tail=get32(record+20);
    }
    /* The on-disk sequence remains append-only; the in-memory lookup copy is
     * sorted once so group validation does not grow quadratically at restart. */
    if (x->count>1)
        qsort(x->groups,(size_t)x->count,sizeof(*x->groups),compare_group_ids);
    for (i=1; i<x->count; i++) if (x->groups[i-1]==x->groups[i]) goto invalid;
    if (x->tail!=get32(x->anchor+16) || verify_handle(x)<0) goto invalid;
    /* Previously failed sync could leave valid bytes visible only in cache. */
    if (fsync(x->datafd)<0 || fsync(x->anchorfd)<0 || fsync(x->dirfd)<0 ||
        verify_handle(x)<0 || require_no_pending_anchor(x)<0) goto fail;
    return x;
invalid:
    errno=EUCLEAN;
fail:
    { int e=errno; rsi_close(x); errno=e; return NULL; }
}

int
rsi_contains(RaftSeenIndex *x, uint64_t group)
{
    if (group>INT64_MAX) { errno=EINVAL; return -1; }
    if (verify_handle(x)<0) return -1;
    return already_seen(x,group) ? 1 : 0;
}

int
rsi_count(RaftSeenIndex *x, uint64_t *count)
{
    if (!count) { errno=EINVAL; return -1; }
    if (verify_handle(x)<0) return -1;
    *count=x->count;
    return 0;
}

int
rsi_record(RaftSeenIndex *x, uint64_t group)
{
    unsigned char record[RSI_RECORD_SIZE], next[RSI_ANCHOR_SIZE];
    unsigned char current_anchor[RSI_ANCHOR_SIZE];
    struct stat st;
    uint64_t *groups;
    int nextfd=-1, old_anchor;
    if (group>INT64_MAX) { errno=EINVAL; return -1; }
    if (verify_handle(x)<0) return -1;
    if (already_seen(x,group)) { errno=EEXIST; return -1; }
    if (x->count>=RSI_MAX_GROUPS) { errno=ENOSPC; return -1; }
    groups=realloc(x->groups,(size_t)(x->count+1)*sizeof(*groups));
    if (!groups) return -1;
    x->groups=groups;
    if (stat_file(x->datafd,&st)<0 || st.st_size!=(off_t)(RSI_HEADER_SIZE+x->count*RSI_RECORD_SIZE) ||
        read_at(x->anchorfd,current_anchor,sizeof(current_anchor),0)<0 ||
        memcmp(current_anchor,x->anchor,sizeof(current_anchor))) goto fail;
    put64(record,x->count+1); put64(record+8,group); put32(record+16,x->tail);
    put32(record+20,bound_crc(x->header,record,20));
    if (write_at(x->datafd,record,sizeof(record),(off_t)st.st_size)<0 || fsync(x->datafd)<0)
        goto fail;
    make_anchor(x,next,x->count+1,get32(record+20));
    if (new_file(x,RSI_NEXT,next,sizeof(next),&nextfd)<0) goto fail;
    if (close(nextfd)<0) { nextfd=-1; goto fail; }
    nextfd=-1;
    if (renameat(x->dirfd,RSI_NEXT,x->dirfd,RSI_ANCHOR)<0 || fsync(x->dirfd)<0) goto fail;
    old_anchor=x->anchorfd;
    x->anchorfd=openat(x->dirfd,RSI_ANCHOR,O_RDWR|O_NOFOLLOW|O_CLOEXEC);
    if (x->anchorfd<0) { x->anchorfd=old_anchor; goto fail; }
    if (close(old_anchor)<0 || stat_file(x->anchorfd,&x->anchor_stat)<0 || verify_handle(x)<0)
        goto fail;
    memcpy(x->anchor,next,sizeof(next));
    {
        size_t lo=0, hi=(size_t)x->count;
        while (lo<hi)
        {
            size_t mid=lo+(hi-lo)/2;
            if (x->groups[mid]<group) lo=mid+1;
            else hi=mid;
        }
        memmove(&x->groups[lo+1],&x->groups[lo],
                ((size_t)x->count-lo)*sizeof(*x->groups));
        x->groups[lo]=group;
        x->count++;
    }
    x->tail=get32(record+20);
    return 0;
fail:
    { int e=errno ? errno : EIO; if (nextfd>=0) (void)close(nextfd); x->poisoned=true; errno=e; return -1; }
}

void
rsi_close(RaftSeenIndex *x)
{
    if (!x) return;
    if (x->anchorfd>=0) (void)close(x->anchorfd);
    if (x->datafd>=0) (void)close(x->datafd);
    if (x->lockfd>=0) (void)close(x->lockfd);
    if (x->dirfd>=0) (void)close(x->dirfd);
    free(x->groups); free(x->directory); free(x);
}

static int
same_component(int dst, int src, const char *name, bool *same, bool *missing)
{
    unsigned char a[4096], b[4096];
    struct stat ds, ss;
    off_t pos;
    int df=-1, sf=-1, rc=-1;

    *same=false; *missing=false;
    sf=openat(src,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    if (sf<0 || stat_file(sf,&ss)<0) goto done;
    df=openat(dst,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    if (df<0 && errno==ENOENT) { *missing=true; rc=0; goto done; }
    if (df<0 || stat_file(df,&ds)<0) goto done;
    if (ds.st_size!=ss.st_size) { rc=0; goto done; }
    for (pos=0; pos<ss.st_size; pos+=(off_t)sizeof(a))
    {
        size_t n=(size_t)((ss.st_size-pos)<(off_t)sizeof(a) ? ss.st_size-pos : (off_t)sizeof(a));
        if (read_at(df,a,n,pos)<0 || read_at(sf,b,n,pos)<0) goto done;
        if (memcmp(a,b,n)) { rc=0; goto done; }
    }
    *same=true; rc=0;
done:
    { int e=errno; if (df>=0) close(df); if (sf>=0) close(sf); errno=e; return rc; }
}

int
rsi_restore_one_component(const char *directory, const char *backup_directory,
                          uint64_t system_identifier,
                          const unsigned char node_incarnation[16])
{
    static const char *names[]={RSI_LOCK,RSI_DATA,RSI_ANCHOR};
    RaftSeenIndex *backup=NULL, *check=NULL;
    struct stat dst_stat, live;
    char evidence[128], temp[128];
    int dst=-1, lock=-1, input=-1, output=-1, bad=-1, rc=-1;
    int i;
    bool same, missing, bad_missing=false;
    unsigned char buf[4096];

    if (!directory || !backup_directory || !valid_identity(system_identifier,node_incarnation))
    { errno=EINVAL; return -1; }
    backup=rsi_open(backup_directory,system_identifier,node_incarnation,0);
    if (!backup) return -1;
    dst=open(directory,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (dst<0 || fstat(dst,&dst_stat)<0 ||
        same_identity(&dst_stat,&backup->directory_stat) ||
        flock(dst,LOCK_EX|LOCK_NB)<0)
    { if (dst>=0 && errno==0) errno=EINVAL; goto done; }
    if (fstatat(dst,"postmaster.pid",&live,AT_SYMLINK_NOFOLLOW)==0 || errno!=ENOENT)
    { errno=EBUSY; goto done; }
    if (fstatat(dst,RSI_NEXT,&live,AT_SYMLINK_NOFOLLOW)==0 || errno!=ENOENT)
    { errno=EUCLEAN; goto done; }
    lock=openat(dst,RSI_LOCK,O_RDWR|O_NOFOLLOW|O_CLOEXEC);
    if (lock>=0 && (stat_file(lock,&live)<0 || flock(lock,LOCK_EX|LOCK_NB)<0)) goto done;
    if (lock<0 && errno!=ENOENT) goto done;
    for (i=0; i<3; i++)
    {
        if (same_component(dst,backup->dirfd,names[i],&same,&missing)<0) goto done;
        if (!same)
        {
            if (bad>=0) { errno=EUCLEAN; goto done; }
            bad=i; bad_missing=missing;
        }
    }
    if (bad<0) { errno=EALREADY; goto done; }
    snprintf(evidence,sizeof(evidence),"pg_raft_history_damaged.%d.%d",(int)getpid(),bad);
    snprintf(temp,sizeof(temp),"pg_raft_history_repair.%d",(int)getpid());
    if (!bad_missing)
    {
        /* Hard-link before unlinking: an interrupted repair leaves the exact
         * damaged inode as evidence, while a double-linked original is
         * rejected by the normal recovery validator. */
        if (linkat(dst,names[bad],dst,evidence,0)<0 ||
            unlinkat(dst,names[bad],0)<0 || fsync(dst)<0) goto done;
    }
    input=openat(backup->dirfd,names[bad],O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    output=openat(dst,temp,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
    if (input<0 || output<0 || fstat(input,&live)<0 || !S_ISREG(live.st_mode) ||
        live.st_nlink!=1) goto done;
    {
        off_t pos=0;
        while (pos<live.st_size)
        {
            size_t n=(size_t)((live.st_size-pos)<(off_t)sizeof(buf) ? live.st_size-pos : (off_t)sizeof(buf));
            if (read_at(input,buf,n,pos)<0 || write_at(output,buf,n,pos)<0) goto done;
            pos+=(off_t)n;
        }
    }
    if (fsync(output)<0 || close(output)<0) { output=-1; goto done; }
    output=-1;
    if (linkat(dst,temp,dst,names[bad],0)<0 ||
        unlinkat(dst,temp,0)<0 || fsync(dst)<0) goto done;
    if (lock>=0) { close(lock); lock=-1; }
    close(dst); dst=-1;
    check=rsi_open(directory,system_identifier,node_incarnation,0);
    if (!check) goto done;
    rc=0;
done:
    {
        int e=errno;
        if (output>=0) close(output);
        if (input>=0) close(input);
        if (lock>=0) close(lock);
        if (dst>=0) close(dst);
        rsi_close(check);
        rsi_close(backup);
        errno=e;
        return rc;
    }
}
