#ifndef DTX_NATIVE_PREPARED_H
#define DTX_NATIVE_PREPARED_H

#include "postgres.h"
#include "access/xlogdefs.h"
#include "dtx_record.h"

/* Evidence from the original still-prepared PG transaction, never a SQL
 * projection. The observer is called while native GXACT completion is held
 * off. This does not certify the participant seal, a Raft quorum, the
 * original durability settings, or authority to choose/finish a decision. */
#define DTX_NATIVE_PREPARED_API_VERSION 1
#define DTX_NATIVE_PREPARED_GID_MAX 63
typedef struct DtxNativePreparedProofV1
{
    uint32 api_version, struct_bytes;
    uint64 full_xid, system_identifier;
    Oid database, owner;
    XLogRecPtr prepare_start_lsn, prepare_end_lsn;
    uint32 image_bytes;
    char gid[DTX_NATIVE_PREPARED_GID_MAX + 1];
    unsigned char digest[32];
    bool from_file;
} DtxNativePreparedProofV1;

typedef bool (*DtxNativePreparedObserverV1)(const DtxNativePreparedProofV1 *, void *);
typedef struct DtxNativePreparedProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*supported)(void);
    bool (*with_proof)(const char *, DtxNativePreparedObserverV1, void *);
} DtxNativePreparedProviderV1;

/* Separate from the original POD ABI. Manifest pointers are borrowed only
 * during the observer, while native GXACT completion remains excluded. */
#define DTX_NATIVE_DRIVER_SEAL_INFO 2
typedef struct DtxNativePreparedDriverProofV1
{
    uint32 api_version, struct_bytes;
    DtxNativePreparedProofV1 native;
    const DtxDriverWireInfo *manifest;
    const unsigned char *frame;
    Size frame_bytes;
} DtxNativePreparedDriverProofV1;
typedef bool (*DtxNativePreparedDriverObserverV1)(const DtxNativePreparedDriverProofV1 *, void *);
typedef struct DtxNativePreparedDriverProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*supported)(void);
    bool (*with_proof)(const char *, const unsigned char *,
                        DtxNativePreparedDriverObserverV1, void *);
} DtxNativePreparedDriverProviderV1;

/* Native completion remains excluded after the observer returns, until
 * this backend's explicit top-level transaction ends or the backend exits.
 * This is a lifetime guarantee, not a vote/durability/decision certificate.
 * Never retain borrowed pointers: hold returns only the observer's result. */
typedef struct DtxNativePreparedScopeProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*supported)(void);
    bool (*hold)(const char *, DtxNativePreparedObserverV1, void *);
    bool (*hold_driver)(const char *, const unsigned char *,
                        DtxNativePreparedDriverObserverV1, void *);
    bool (*held)(const char *, uint64);
} DtxNativePreparedScopeProviderV1;

/* A participant's own native GID can belong to a remote branch rather than
 * the driver named in the manifest header. Select exactly one complete
 * branch from the original image; all pointers remain observer-borrowed. */
typedef struct DtxNativePreparedBranchProofV1
{
    uint32 api_version, struct_bytes;
    DtxNativePreparedProofV1 native;
    const DtxDriverWireInfo *manifest;
    const DtxDriverBranch *branch;
    uint16 branch_index;
    const unsigned char *frame;
    Size frame_bytes;
} DtxNativePreparedBranchProofV1;
typedef bool (*DtxNativePreparedBranchObserverV1)(const DtxNativePreparedBranchProofV1 *,void *);
typedef struct DtxNativePreparedBranchProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*supported)(void);
    bool (*hold_supported)(void);
    bool (*with_proof)(const char *,const unsigned char *,DtxNativePreparedBranchObserverV1,void *);
    bool (*hold)(const char *,const unsigned char *,DtxNativePreparedBranchObserverV1,void *);
    bool (*held)(const char *,uint64);
} DtxNativePreparedBranchProviderV1;

/* Native completion owns its original GXACT from before verification until
 * PG writes COMMIT/ABORT PREPARED. A borrowed image observation may not drop
 * that ownership or retain a second scope. No outcome is certified here.
 * supported/installed additionally require core's persistent finish policy;
 * an optional completion hook alone cannot protect a committed receipt. */
typedef struct DtxNativePreparedFinishProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*supported)(void);
    bool (*installed)(void);
    bool (*held)(const char *,uint64);
} DtxNativePreparedFinishProviderV1;

/* Produced only by the native committed coordinator-history reader while
 * core owns the original GXACT. Neither SQL inputs nor an absent outcome can
 * construct this result. Shard terminal delivery is a separate prerequisite. */
typedef struct DtxNativePreparedFinalV1
{
    uint32 api_version, struct_bytes, verdict;
    uint64 commit_ts, final_plsn;
} DtxNativePreparedFinalV1;
typedef struct DtxNativePreparedFinalProviderV1
{
    uint32 api_version, struct_bytes;
    bool (*verify)(const DtxNativePreparedBranchProofV1 *,bool,
                   DtxNativePreparedFinalV1 *,const char **);
} DtxNativePreparedFinalProviderV1;

extern void DtxNativePreparedInit(void);
extern bool DtxNativePreparedSupported(void);
extern bool DtxNativePreparedScopeSupported(void);
extern bool DtxNativePreparedFinishSupported(void);
extern bool DtxNativePreparedFinishInstalled(void);
extern bool DtxNativePreparedFinishScopeHeld(const char *,uint64);
extern void DtxNativePreparedInstallFinishHook(void);
extern bool DtxNativePreparedScopeHeld(const char *, uint64);
extern bool DtxHoldNativePreparedProof(const char *, DtxNativePreparedObserverV1, void *);
extern bool DtxHoldNativePreparedDriverProof(const char *, const unsigned char *,
                                  DtxNativePreparedDriverObserverV1, void *);
extern bool DtxWithNativePreparedBranchProof(const char *,const unsigned char *,
                                   DtxNativePreparedBranchObserverV1,void *);
extern bool DtxHoldNativePreparedBranchProof(const char *,const unsigned char *,
                                   DtxNativePreparedBranchObserverV1,void *);
extern bool DtxWithNativePreparedProof(const char *gid,
                                      DtxNativePreparedObserverV1 observer,
                                      void *arg);
extern bool DtxWithNativePreparedDriverProof(const char *gid,
                       const unsigned char *expected_seal,
                       DtxNativePreparedDriverObserverV1 observer, void *arg);

#endif
