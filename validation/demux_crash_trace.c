/* Disposable-test diagnostics only. Never linked into either extension.
 * Log an inherited backend SIGSEGV stack, then preserve the fatal signal.
 * libgcc is warmed before forking; a second fault uses the default handler.
 * This does not provide database authority or change an operation outcome.
 */
#define _GNU_SOURCE
#include <execinfo.h>
#include <dlfcn.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <ucontext.h>
#include <unistd.h>

static char alternate_stack[64 * 1024];
static uintptr_t executable_base;

static void
trace_hex(const char *label, size_t bytes, uintptr_t value)
{
    char number[sizeof(uintptr_t) * 2];
    size_t i;
    for (i = 0; i < sizeof(number); ++i)
        number[sizeof(number)-1-i] = "0123456789abcdef"[(value >> (4*i)) & 15];
    (void) write(STDERR_FILENO, label, bytes);
    (void) write(STDERR_FILENO, number, sizeof(number));
    (void) write(STDERR_FILENO, "\n", 1);
}

static void
trace_crash(int signal_number, siginfo_t *information, void *context)
{
    void *frames[80];
    char number[32];
    unsigned pid = (unsigned) getpid();
    size_t used = 0, i;
    int count;
    (void) information;
    do { number[used++] = (char) ('0' + pid % 10); pid /= 10; } while (pid);
    for (i = 0; i < used / 2; ++i)
    {
        char value = number[i];
        number[i] = number[used - 1 - i];
        number[used - 1 - i] = value;
    }
    (void) write(STDERR_FILENO, "SHARDPG_TEST_FATAL_STACK pid=", 29);
    (void) write(STDERR_FILENO, number, used);
    (void) write(STDERR_FILENO, "\n", 1);
#if defined(__x86_64__)
    {
        ucontext_t *signal_context = context;
        uintptr_t pc = (uintptr_t) signal_context->uc_mcontext.gregs[REG_RIP];
        uintptr_t sp = (uintptr_t) signal_context->uc_mcontext.gregs[REG_RSP];
        trace_hex("PC=0x", 5, pc);
        /* A NULL indirect call has no unwind metadata. Its return address
         * is still on the original stack; report it relative to the matched
         * executable for offline addr2line. A second fault stays fatal. */
        if (!pc && sp > 4096 && executable_base)
        {
            uintptr_t caller = *(const uintptr_t *) sp;
            trace_hex("NULL_CALL_RETURN_OFFSET=0x", sizeof("NULL_CALL_RETURN_OFFSET=0x")-1,
                      caller-executable_base);
        }
    }
#else
    (void) context;
#endif
    count = backtrace(frames, 80);
    backtrace_symbols_fd(frames, count, STDERR_FILENO);
    (void) kill(getpid(), signal_number);
}

__attribute__((constructor)) static void
install_trace(void)
{
    struct sigaction action = {0};
    stack_t stack = {0};
    void *warmup[8];
    void *timeout = dlsym(RTLD_DEFAULT, "enable_timeout_after");
    Dl_info executable;
    if (timeout && dladdr(timeout, &executable))
        executable_base = (uintptr_t) executable.dli_fbase;
    (void) backtrace(warmup, 8);
    stack.ss_sp = alternate_stack;
    stack.ss_size = sizeof(alternate_stack);
    if (sigaltstack(&stack, NULL) != 0) return;
    action.sa_sigaction = trace_crash;
    action.sa_flags = SA_SIGINFO | SA_RESETHAND | SA_ONSTACK;
    sigemptyset(&action.sa_mask);
    (void) sigaction(SIGSEGV, &action, NULL);
}
