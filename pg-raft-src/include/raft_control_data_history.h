#ifndef RAFT_CONTROL_DATA_HISTORY_H
#define RAFT_CONTROL_DATA_HISTORY_H

#include "postgres.h"

/* Recognize every control operation that can assign a data replica. False
 * means an unknown/malformed operation, never proof of an unused node.
 * No SPI, network, locks, writes or transaction-outcome inference. */
extern bool raft_control_data_reference(const char *operation, const char *payload,
                                         uint32 target, bool *referenced);

#endif
