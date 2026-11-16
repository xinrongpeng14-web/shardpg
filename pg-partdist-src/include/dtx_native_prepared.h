#ifndef DTX_NATIVE_PREPARED_H
#define DTX_NATIVE_PREPARED_H

#include "postgres.h"
#include "access/xlogdefs.h"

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

extern void DtxNativePreparedInit(void);
extern bool DtxNativePreparedSupported(void);
extern bool DtxWithNativePreparedProof(const char *gid,
                                      DtxNativePreparedObserverV1 observer,
                                      void *arg);

#endif
