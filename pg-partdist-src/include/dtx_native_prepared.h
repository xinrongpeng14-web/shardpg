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

extern void DtxNativePreparedInit(void);
extern bool DtxNativePreparedSupported(void);
extern bool DtxWithNativePreparedProof(const char *gid,
                                      DtxNativePreparedObserverV1 observer,
                                      void *arg);
extern bool DtxWithNativePreparedDriverProof(const char *gid,
                       const unsigned char *expected_seal,
                       DtxNativePreparedDriverObserverV1 observer, void *arg);

#endif
