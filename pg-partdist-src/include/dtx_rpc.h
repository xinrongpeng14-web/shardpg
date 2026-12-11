#ifndef SHARDPG_DTX_RPC_H
#define SHARDPG_DTX_RPC_H

#include "postgres.h"

extern void DtxRpcDefineGUCs(void);
extern char *DtxRpcExecute(const char *const *keys, const char *const *values,
                          const char *sql, bool expand_dbname, int timeout_ms);
extern int DtxRpcExecuteParallelBool(int ntargets,
                                     const char *const * (*keys_arr),
                                     const char *const * (*values_arr),
                                     const char *sql, int timeout_ms,
                                     bool *all_ok_out);

#endif
