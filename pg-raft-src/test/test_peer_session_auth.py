#!/usr/bin/env python3
"""Exercise the production session predicate; this is not a quorum test."""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / "src/raft_consensus.c").read_text()
def production_function(name):
    start = source.index("static bool\n" + name + "(")
    body = source.index("{", start)
    depth = 1
    end = body + 1
    while depth:
        depth += (source[end] == "{") - (source[end] == "}")
        end += 1
    return source[start:end]

harness = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef uint32_t uint32;
typedef struct { int unused; } RniNodeIdentity;
typedef struct { bool ssl_in_use; const char *user_name; } Port;
static Port port = {true, "node1"}, *MyProcPort = &port;
static struct { const char *authn_id; int auth_method; } MyClientConnectionInfo = {"node1", 1};
static int MyBackendType = 1, B_BACKEND = 1, uaSCRAM = 1, ledger, *control_node_ledger = &ledger;
static int effective_role = 1, session_role_id = 1, probe_present = 1, function_present = 1;
static bool committed_principal = true;
static uint32 probe_version = 1;
static bool probe_result = true;
static bool probe(void) { return probe_result; }
static void *fake_dlsym(void *handle, const char *name) {
    (void) handle;
    if (!strcmp(name, "shardpg_scram_plus_probe_version"))
        return probe_present ? &probe_version : 0;
    if (!strcmp(name, "shardpg_scram_plus_authenticated_v1"))
        return function_present ? (void *)probe : 0;
    return 0;
}
#define dlsym fake_dlsym
#define RTLD_DEFAULT ((void *)0)
#define RNI_AUTH_PRINCIPAL_MAX 63
static int GetUserId(void) { return effective_role; }
static int GetSessionUserId(void) { return session_role_id; }
static const char *GetUserNameFromId(int role, bool missing) { (void) role; (void) missing; return "node1"; }
static int rni_ledger_auth_principal(int *l, const RniNodeIdentity *id, char *out, size_t n) {
    (void)l; (void)id; if (n < 6 || !committed_principal) return 0; memcpy(out, "node1", 6); return 1;
}
''' + production_function("peer_session_matches_committed_identity") + r'''
int main(void) {
    RniNodeIdentity id = {0};
    assert(peer_session_matches_committed_identity(&id));
    probe_present = 0; assert(!peer_session_matches_committed_identity(&id)); probe_present = 1;
    function_present = 0; assert(!peer_session_matches_committed_identity(&id)); function_present = 1;
    probe_version = 2; assert(!peer_session_matches_committed_identity(&id)); probe_version = 1;
    probe_result = false; assert(!peer_session_matches_committed_identity(&id)); probe_result = true;
    port.ssl_in_use = false; assert(!peer_session_matches_committed_identity(&id)); port.ssl_in_use = true;
    MyClientConnectionInfo.auth_method = 2; assert(!peer_session_matches_committed_identity(&id)); MyClientConnectionInfo.auth_method = 1;
    effective_role = 2; assert(!peer_session_matches_committed_identity(&id)); effective_role = 1;
    committed_principal = false; assert(!peer_session_matches_committed_identity(&id)); committed_principal = true;
    MyClientConnectionInfo.authn_id = 0; assert(!peer_session_matches_committed_identity(&id)); MyClientConnectionInfo.authn_id = "node1";
    MyClientConnectionInfo.authn_id = "node2"; assert(!peer_session_matches_committed_identity(&id)); MyClientConnectionInfo.authn_id = "node1";
    port.user_name = "node2"; assert(!peer_session_matches_committed_identity(&id));
    return 0;
}
'''
admission = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef struct { int unused; } RniNodeIdentity;
typedef struct { uint64_t durable_capabilities; } Ledger;
static Ledger ledger, *control_node_ledger = &ledger;
static bool raft_peer_verified = true, control_rli_ready = true;
static int raft_peer_sender = 2, raft_peer_target = 1, pg_raft_node_id = 1, raft_peer_role = 10;
static int control_local_identity_state = 1;
static unsigned char control_node_cert[1] = {42}, raft_peer_node_cert[1] = {42};
static size_t control_node_cert_len = 1, raft_peer_node_cert_len = 1;
static RniNodeIdentity raft_peer_identity;
#define RNI_RETIRED 3
#define RNI_ACTIVE 1
#define RDL_CAP_CONTROL_AUTH 16
static bool superuser(void) { return true; }
static int GetUserId(void) { return 10; }
static bool refresh_control_genesis(void) { return true; }
static bool raft_peer_sender_is_configured(int sender) { return sender == 2; }
static int rni_ledger_state(Ledger *l, const RniNodeIdentity *i) { (void)l; (void)i; return RNI_ACTIVE; }
static bool peer_session_matches_committed_identity(const RniNodeIdentity *i) { (void)i; return true; }
''' + production_function("raft_peer_allowed") + r'''
int main(void) {
    assert(raft_peer_allowed(2)); /* pre-marker compatibility remains */
    ledger.durable_capabilities = RDL_CAP_CONTROL_AUTH;
    assert(!raft_peer_allowed(2)); /* local principal is not a quorum lease */
    assert(!raft_peer_verified && raft_peer_sender == 0 && raft_peer_node_cert_len == 0);
    return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    c = Path(directory) / "session.c"
    exe = Path(directory) / "session"
    c.write_text(harness)
    subprocess.run(["cc", "-std=gnu99", "-Wall", "-Wextra", "-Werror", str(c), "-o", str(exe)], check=True)
    subprocess.run([str(exe)], check=True)
    c.write_text(admission)
    subprocess.run(["cc", "-std=gnu99", "-Wall", "-Wextra", "-Werror", str(c), "-o", str(exe)], check=True)
    subprocess.run([str(exe)], check=True)
print("session predicate: missing/unknown SCRAM-PLUS probe, false proof, role, TLS and identity rejected")
print("AUTH admission refuses an unscoped committed principal; pre-marker behavior preserved")
