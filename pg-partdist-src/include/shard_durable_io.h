#ifndef SHARD_DURABLE_IO_H
#define SHARD_DURABLE_IO_H

/* Linux durable storage primitives for acknowledgement paths. Return -1 and
 * leave errno set on failure; they never treat fsync=off as success. */
extern int ShardDurableSyncFd(int fd);
extern int ShardDurableSyncDirectory(const char *path);
extern int ShardDurableRenameSameDirectory(const char *source, const char *target);
extern void ShardDurableIoInit(void);
extern void ShardDurablePinTransaction(void);
extern bool ShardDurableReloadPending(void);

#endif
