/* Small syscall client for hardstate_fault_inject.c self-test, not production. */
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

static int
sync_parent(const char *path)
{
    char parent[4096];
    char *slash;
    int fd, rc = 0;

    if (snprintf(parent, sizeof(parent), "%s", path) >= (int) sizeof(parent))
        return 2;
    slash = strrchr(parent, '/');
    if (!slash)
        return 2;
    if (slash == parent)
        slash[1] = '\0';
    else
        *slash = '\0';
    fd = open(parent, O_RDONLY | O_DIRECTORY);
    if (fd < 0)
        return 1;
    if (fsync(fd) != 0)
        rc = 1;
    if (close(fd) != 0)
        rc = 1;
    return rc;
}

int
main(int argc, char **argv)
{
    char temp[4096];
    const char *mode;
    const char *path;
    char buf[16];
    int fd;
    int rc = 0;

    if (argc != 3)
        return 2;
    mode = argv[1];
    path = argv[2];
    if (strcmp(mode, "rdl_descriptor") == 0 || strcmp(mode, "rdl_prepare") == 0 ||
        strcmp(mode, "rdl_follower_prepare") == 0)
    {
        const char *frame = strcmp(mode, "rdl_prepare") == 0
            ? "RLE1000000000000OP_PARWAL\"rmid\":1,\"info\":1,\"flags\":8,0123456789abcdef0123456789abcdef"
            : "RLE10123456789abcdef0123456789abcdef";
        if (strcmp(mode, "rdl_follower_prepare") == 0)
            frame = "prefix08RLE1000000000000OP_PARWAL\"rmid\":1,\"info\":1,\"flags\":8,0123456789abcdef0123456789abcdef";
        size_t len = strlen(frame);
        fd = open(path, O_WRONLY | O_CREAT, 0600);
        if (fd < 0)
            return 1;
        rc = pwrite(fd, frame, len, 0) != (ssize_t) len ||
             fdatasync(fd) != 0;
        return close(fd) != 0 || rc;
    }
    if (snprintf(temp, sizeof(temp), "%s.tmp.%ld", path, (long) getpid()) >= (int) sizeof(temp))
        return 2;
    if (strcmp(mode, "open_read") == 0 || strcmp(mode, "read") == 0)
    {
        fd = open(path, O_RDONLY);
        if (fd < 0)
            return 1;
        if (strcmp(mode, "read") == 0 && read(fd, buf, sizeof(buf)) < 0)
            rc = 1;
        if (close(fd) != 0)
            rc = 1;
        return rc;
    }
    if (strcmp(mode, "existing_dir_fsync") == 0)
    {
        fd = open(path, O_RDONLY);
        if (fd < 0)
            return 1;
        if (close(fd) != 0)
            return 1;
        return sync_parent(path);
    }

    if (strcmp(mode, "direct_dir_fsync") == 0)
    {
        if (snprintf(temp, sizeof(temp), "%s", path) >= (int) sizeof(temp))
            return 2;
        fd = open(temp, O_WRONLY | O_CREAT | O_EXCL, 0600);
    }
    else
        fd = open(temp, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0)
        return 1;
    if (write(fd, "data", 4) != 4)
        rc = 1;
    if (!rc && strcmp(mode, "fsync") == 0 && fsync(fd) != 0)
        rc = 1;
    if (close(fd) != 0)
        rc = 1;
    if (!rc && (strcmp(mode, "rename") == 0 || strcmp(mode, "dir_fsync") == 0) && rename(temp, path) != 0)
        rc = 1;
    if (!rc && (strcmp(mode, "dir_fsync") == 0 || strcmp(mode, "direct_dir_fsync") == 0))
        rc = sync_parent(path);
    (void) unlink(temp);
    return rc;
}
