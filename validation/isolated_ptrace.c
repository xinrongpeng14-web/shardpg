/* Debugging permission for disposable Linux test backends only. Loaded by
 * the optional test runner, never installed as a PostgreSQL extension. This
 * leaves all database hooks, identities, durability and admission checks on.
 * No host ptrace setting or container capability is changed. */
#define _GNU_SOURCE
#include <pthread.h>
#include <sys/prctl.h>

static void allow_debugger(void)
{
    (void) prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
}

__attribute__((constructor)) static void install_debug_permission(void)
{
    allow_debugger();
    (void) pthread_atfork(0, 0, allow_debugger);
}
