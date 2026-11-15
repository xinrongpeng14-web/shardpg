#ifndef PARTWAL_PRISTINE_H
#define PARTWAL_PRISTINE_H

#include "postgres.h"
#include "storage/relfilelocator.h"

/* Backend-private provider, installed only around the original authenticated
 * initialization request. begin must prove exact node/group incarnation,
 * committed allocation, initial configuration and pristine physical
 * baseline, absence of any earlier checkpoint/history, and absence of
 * pending or in-flight writer, deferred-checkpoint and capture state. It
 * returns the baseline's actual local relfilenode. Empty local files are
 * never proof. Its non-revocable scoped proof must already be acquired before
 * PartWALCtl; begin and end are bounded local checks, never SPI, I/O or waits.
 * On false/ERROR begin must release anything it acquired; end must not ERROR.
 */
typedef struct PartWALPristineProviderV1
{
    uint32 version;
    uint32 bytes;
    bool (*begin)(Oid partition_id, RelFileNumber *baseline_relfilenode);
    void (*end)(void);
} PartWALPristineProviderV1;

/* Checks the existing directory and its parent without ever creating them. */
extern void PartWALRequireExistingDirectory(Oid partition_id);

/* Caller must hold the exact data-group/storage authority and PartWALCtl in
 * exclusive mode. A historical or unproven missing checkpoint errors and is
 * preserved. Repeating the same authorized pristine request is idempotent. */
extern void PartWALInitializePristineCheckpoint(Oid partition_id);
extern void PartWALPristineInit(void);

#endif
