#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "raft_cluster_identity.h"

#include <errno.h>
#include <fcntl.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define RCI_SIZE (48 + RCI_MAX_BOOTSTRAP_VOTERS * 4)
#define RCI_CRC_OFFSET (RCI_SIZE - 4)

static void
put32(unsigned char *p, uint32_t v)
{
    unsigned int i;
    for (i=0; i<4; i++) p[i]=(unsigned char)(v>>(8*i));
}

static void
put64(unsigned char *p, uint64_t v)
{
    unsigned int i;
    for (i=0; i<8; i++) p[i]=(unsigned char)(v>>(8*i));
}

static uint32_t
get32(const unsigned char *p)
{
    uint32_t v=0;
    unsigned int i;
    for (i=0; i<4; i++) v|=(uint32_t)p[i]<<(8*i);
    return v;
}

static uint64_t
get64(const unsigned char *p)
{
    uint64_t v=0;
    unsigned int i;
    for (i=0; i<8; i++) v|=(uint64_t)p[i]<<(8*i);
    return v;
}

static uint32_t
checksum(const unsigned char *p, size_t n)
{
    uint32_t crc=UINT32_MAX;
    size_t i;
    for (i=0; i<n; i++)
    {
        int bit;
        crc^=p[i];
        for (bit=0; bit<8; bit++)
            crc=(crc>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(crc&1));
    }
    return ~crc;
}

static bool
valid_identity(uint64_t sid, uint32_t node, const unsigned char uuid[16])
{
    int i;
    bool any=false;
    if (!sid || !node || node>=65535 || !uuid) return false;
    for (i=0; i<16; i++) if (uuid[i]) any=true;
    return any;
}

static bool
valid_voters(const uint32_t *voters, uint32_t n_voters)
{
    uint32_t i;
    if (!voters || n_voters==0 || n_voters>RCI_SUPPORTED_BOOTSTRAP_VOTERS)
        return false;
    for (i=0; i<n_voters; i++)
        if (voters[i]==0 || voters[i]>=65535 ||
            (i>0 && voters[i-1]>=voters[i])) return false;
    return true;
}

int
rci_parse_voters(const char *value,
                 uint32_t out[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters)
{
    uint32_t n=0;
    const char *p=value;
    if (!p || !*p || !out || !n_voters) { errno=EINVAL; return -1; }
    for (;;)
    {
        char *end;
        unsigned long v;
        if (n>=RCI_SUPPORTED_BOOTSTRAP_VOTERS || *p<'0' || *p>'9')
        { errno=EINVAL; return -1; }
        errno=0;
        v=strtoul(p,&end,10);
        if (errno || v==0 || v>=65535 || (n>0 && v<=out[n-1]))
        { errno=EINVAL; return -1; }
        out[n++]=(uint32_t)v;
        if (*end=='\0') break;
        if (*end!=',') { errno=EINVAL; return -1; }
        p=end+1;
    }
    *n_voters=n;
    return 0;
}

static int
hex_digit(char ch)
{
    if (ch>='0' && ch<='9') return ch-'0';
    if (ch>='a' && ch<='f') return ch-'a'+10;
    if (ch>='A' && ch<='F') return ch-'A'+10;
    return -1;
}

int
rci_parse_uuid(const char *value, unsigned char out[16])
{
    size_t i;
    int j=0;
    if (!value || !out || strlen(value)!=36) { errno=EINVAL; return -1; }
    for (i=0; i<36; i++)
    {
        int hi, lo;
        if (i==8 || i==13 || i==18 || i==23)
        {
            if (value[i]!='-') { errno=EINVAL; return -1; }
            continue;
        }
        hi=hex_digit(value[i]);
        if (hi<0 || ++i>=36 || (lo=hex_digit(value[i]))<0)
        { errno=EINVAL; return -1; }
        out[j++]=(unsigned char)((hi<<4)|lo);
    }
    if (j!=16) { errno=EINVAL; return -1; }
    return 0;
}

void
rci_format_uuid(const unsigned char uuid[16], char out[37])
{
    static const char hex[]="0123456789abcdef";
    int i, j=0;
    for (i=0; i<16; i++)
    {
        if (j==8 || j==13 || j==18 || j==23) out[j++]='-';
        out[j++]=hex[uuid[i]>>4];
        out[j++]=hex[uuid[i]&15];
    }
    out[36]='\0';
}

static int
write_full(int fd, const unsigned char *p, size_t len)
{
    while (len)
    {
        ssize_t n=write(fd,p,len);
        if (n<0 && errno==EINTR) continue;
        if (n<=0) { if (n==0) errno=EIO; return -1; }
        p+=n; len-=(size_t)n;
    }
    return 0;
}

static int
read_full(int fd, unsigned char *p, size_t len)
{
    while (len)
    {
        ssize_t n=read(fd,p,len);
        if (n<0 && errno==EINTR) continue;
        if (n<=0) { if (n==0) errno=EILSEQ; return -1; }
        p+=n; len-=(size_t)n;
    }
    return 0;
}

static int
open_directory(const char *directory)
{
    int fd;
    struct stat st;
    if (!directory) { errno=EINVAL; return -1; }
    fd=open(directory,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (fd<0) return -1;
    if (fstat(fd,&st)<0 || !S_ISDIR(st.st_mode))
    { int e=errno ? errno : EINVAL; close(fd); errno=e; return -1; }
    return fd;
}

int
rci_create(const char *directory, uint64_t sid, uint32_t node,
           const unsigned char uuid[16], const uint32_t *voters,
           uint32_t n_voters)
{
    unsigned char buf[RCI_SIZE];
    int dir=-1, fd=-1, rc=-1;
    uint32_t i;
    if (!valid_identity(sid,node,uuid) || !valid_voters(voters,n_voters))
    { errno=EINVAL; return -1; }
    dir=open_directory(directory);
    if (dir<0) return -1;
    fd=openat(dir,RCI_FILE,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
    if (fd<0) goto done;
    memset(buf,0,sizeof(buf));
    memcpy(buf,"RCLID002",8);
    put32(buf+8,2);
    put64(buf+12,sid);
    put32(buf+20,node);
    memcpy(buf+24,uuid,16);
    put32(buf+40,n_voters);
    for (i=0; i<n_voters; i++) put32(buf+44+i*4,voters[i]);
    put32(buf+RCI_CRC_OFFSET,checksum(buf,RCI_CRC_OFFSET));
    if (write_full(fd,buf,sizeof(buf))<0 || fsync(fd)<0 || fsync(dir)<0)
        goto done;
    rc=0;
done:
    { int e=errno; if (fd>=0) close(fd); close(dir); errno=e; return rc; }
}

static int
rci_read_impl(const char *directory, uint64_t sid, uint32_t node,
              unsigned char uuid[16],
              uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters,
              bool sync)
{
    unsigned char buf[RCI_SIZE];
    struct stat st, after;
    int dir=-1, fd=-1, rc=-1;
    uint32_t count, i;
    if (!directory || !sid || !node || node>=65535 || !uuid ||
        !voters || !n_voters)
    { errno=EINVAL; return -1; }
    dir=open_directory(directory);
    if (dir<0) return -1;
    fd=openat(dir,RCI_FILE,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    if (fd<0) goto done;
    if (fstat(fd,&st)<0 || !S_ISREG(st.st_mode) || st.st_nlink!=1 ||
        st.st_size!=(off_t)sizeof(buf) || read_full(fd,buf,sizeof(buf))<0 ||
        memcmp(buf,"RCLID002",8) || get32(buf+8)!=2 ||
        get64(buf+12)!=sid || get32(buf+20)!=node ||
        get32(buf+RCI_CRC_OFFSET)!=checksum(buf,RCI_CRC_OFFSET))
    { errno=EUCLEAN; goto done; }
    memcpy(uuid,buf+24,16);
    if (!valid_identity(sid,node,uuid)) { errno=EUCLEAN; goto done; }
    count=get32(buf+40);
    if (count==0 || count>RCI_SUPPORTED_BOOTSTRAP_VOTERS)
    { errno=EUCLEAN; goto done; }
    for (i=0; i<count; i++) voters[i]=get32(buf+44+i*4);
    if (!valid_voters(voters,count)) { errno=EUCLEAN; goto done; }
    for (i=count; i<RCI_MAX_BOOTSTRAP_VOTERS; i++)
        if (get32(buf+44+i*4)!=0) { errno=EUCLEAN; goto done; }
    if (sync && (fsync(fd)<0 || fsync(dir)<0)) goto done;
    if (fstatat(dir,RCI_FILE,&after,AT_SYMLINK_NOFOLLOW)<0 ||
        after.st_dev!=st.st_dev || after.st_ino!=st.st_ino ||
        after.st_size!=st.st_size || after.st_nlink!=st.st_nlink)
    { errno=EUCLEAN; goto done; }
    *n_voters=count;
    rc=0;
done:
    { int e=errno; if (fd>=0) close(fd); close(dir); errno=e; return rc; }
}

int
rci_read(const char *directory, uint64_t sid, uint32_t node,
         unsigned char uuid[16],
         uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters)
{
    return rci_read_impl(directory,sid,node,uuid,voters,n_voters,true);
}

int
rci_read_nosync(const char *directory, uint64_t sid, uint32_t node,
                unsigned char uuid[16],
                uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], uint32_t *n_voters)
{
    return rci_read_impl(directory,sid,node,uuid,voters,n_voters,false);
}

int
rci_restore_from_backup(const char *directory, const char *backup_directory,
                        uint64_t sid, uint32_t node,
                        const unsigned char expected_uuid[16],
                        const uint32_t *expected_voters,
                        uint32_t n_expected_voters)
{
    unsigned char actual_uuid[16], buf[RCI_SIZE], candidate[RCI_SIZE];
    uint32_t actual_voters[RCI_MAX_BOOTSTRAP_VOTERS], actual_n;
    struct stat dst_stat, backup_stat, file_stat, existing;
    char evidence[100], temp[100];
    int dst=-1, backup=-1, input=-1, output=-1, target=-1, rc=-1;
    bool had_file=false;

    if (!directory || !backup_directory ||
        !valid_identity(sid,node,expected_uuid) ||
        !valid_voters(expected_voters,n_expected_voters))
    { errno=EINVAL; return -1; }
    if (rci_read(backup_directory,sid,node,actual_uuid,
                 actual_voters,&actual_n)<0) return -1;
    if (memcmp(actual_uuid,expected_uuid,16) || actual_n!=n_expected_voters ||
        memcmp(actual_voters,expected_voters,actual_n*sizeof(*actual_voters)))
    { errno=EUCLEAN; return -1; }

    backup=open_directory(backup_directory);
    dst=open_directory(directory);
    if (backup<0 || dst<0 || fstat(backup,&backup_stat)<0 ||
        fstat(dst,&dst_stat)<0 ||
        (backup_stat.st_dev==dst_stat.st_dev && backup_stat.st_ino==dst_stat.st_ino))
    { if (errno==0) errno=EINVAL; goto done; }
    if (flock(dst,LOCK_EX|LOCK_NB)<0) goto done;
    if (fstatat(dst,"postmaster.pid",&existing,AT_SYMLINK_NOFOLLOW)==0 || errno!=ENOENT)
    { errno=EBUSY; goto done; }

    if (fstatat(dst,RCI_FILE,&existing,AT_SYMLINK_NOFOLLOW)==0)
    {
        if (!S_ISREG(existing.st_mode) || existing.st_nlink!=1)
        { errno=EUCLEAN; goto done; }
        had_file=true;
        target=openat(dst,RCI_FILE,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
        if (target<0) goto done;
        /* A valid certificate for another SID/node/cluster is evidence of a
         * different identity, not a damaged component to replace. */
        if (existing.st_size==(off_t)sizeof(candidate))
        {
            if (read_full(target,candidate,sizeof(candidate))<0)
            {
                if (errno!=EILSEQ) goto done;
            }
            else if (memcmp(candidate,"RCLID002",8)==0 &&
                     get32(candidate+8)==2 &&
                     get32(candidate+RCI_CRC_OFFSET)==checksum(candidate,RCI_CRC_OFFSET))
            { errno=EALREADY; goto done; }
        }
        close(target);
        target=-1;
    }
    else if (errno!=ENOENT) goto done;

    input=openat(backup,RCI_FILE,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    if (input<0 || fstat(input,&file_stat)<0 ||
        !S_ISREG(file_stat.st_mode) || file_stat.st_nlink!=1 ||
        file_stat.st_size!=(off_t)sizeof(buf) ||
        read_full(input,buf,sizeof(buf))<0)
    { if (errno==0) errno=EUCLEAN; goto done; }
    snprintf(evidence,sizeof(evidence),"pg_raft_cluster_identity.damaged.%ld",(long)getpid());
    snprintf(temp,sizeof(temp),"pg_raft_cluster_identity.repair.%ld",(long)getpid());
    if (had_file &&
        (linkat(dst,RCI_FILE,dst,evidence,0)<0 ||
         unlinkat(dst,RCI_FILE,0)<0 || fsync(dst)<0))
        goto done;
    output=openat(dst,temp,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
    if (output<0 || write_full(output,buf,sizeof(buf))<0 ||
        fsync(output)<0) goto done;
    if (close(output)<0) { output=-1; goto done; }
    output=-1;
    if (linkat(dst,temp,dst,RCI_FILE,0)<0 ||
        unlinkat(dst,temp,0)<0 || fsync(dst)<0) goto done;
    if (rci_read(directory,sid,node,actual_uuid,actual_voters,&actual_n)<0 ||
        memcmp(actual_uuid,expected_uuid,16) || actual_n!=n_expected_voters ||
        memcmp(actual_voters,expected_voters,actual_n*sizeof(*actual_voters)))
    { errno=EUCLEAN; goto done; }
    rc=0;
done:
    {
        int e=errno;
        if (output>=0) close(output);
        if (target>=0) close(target);
        if (input>=0) close(input);
        if (dst>=0) close(dst);
        if (backup>=0) close(backup);
        errno=e;
        return rc;
    }
}
