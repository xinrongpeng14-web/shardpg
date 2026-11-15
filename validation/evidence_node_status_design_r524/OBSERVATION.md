# OP_NODE_STATUS replay: rejected first candidate

The unmodified `pg_raft_apply_payload_sql_at` builds an `INSERT ... ON CONFLICT`
whose missing `hostname` and `port` defaults are `node<ID>` and `5432`. In a
catching-up node with no `node_map` row, a committed status-only event can
therefore create a fake endpoint. The same code also has no committed identity
or retirement fence, so stale status can affect a retired or reused ID.

The first local candidate is saved in `rejected_candidate.diff`. It split
incomplete-address updates from complete-address upserts and thereby prevented
fake insertion, including an update racing a delete. It still returned success
when no row existed. **It was rejected:** if `down` is applied while the row is
missing, the zero-row update silently loses that committed status. A later
address reconciliation can create an `active` row and never replay the lost
`down`. A malformed status-only event might also be marked applied without
encountering the table's constraints. Passing SQL component tests that check
only absence of a placeholder would not establish correct replay.

Returning failure on a missing row would preserve the cursor and log but can
stop normal catch-up. No validated mechanism has yet been implemented that
both preserves ordering durably and permits catch-up to continue. A possible
design requires a durable pending projection with log index/term and safe
identity binding, atomic transactional application and ordered draining after
real address publication. It must cover extension installation and upgrade,
rollback/restart, node-number reuse, snapshot and journal compaction, and
concurrency between retirement and status replay. These are requirements for
future work, not implemented or validated behavior.

`partdist.raft_node_identity_current` is only a transactional projection, not
the voting/identity authority. `pg_raft_registered_node_identity` rebuilds the
latest committed control RDL identity and obtains the control journal LWLock;
it does not directly supply the identity at an arbitrary earlier log index.
The status path can also be reached from the public no-position entry point.
A safe ordered identity comparison and lock protocol have not been established.
Do not install this candidate, change the live cluster or infer deployment
readiness from its isolated build or component test results.

After the missing-`down` counterexample was identified, the r523 isolated build
was deliberately interrupted while compiling the separate, unrelated
`raft_consensus.c` translation unit to avoid further resource use. The runner
reported build failure; no private test database was started and no component
test ran. The log and result were retained and checksum-verified in
`validation/evidence_node_status_build_r525/`. The candidate SQL component
fixture is retained as `rejected_candidate_component.py` for investigation;
it is not a passing test or proof of correct status replay. The author's
uncommitted change to `raft_apply.c` was reversed after comparing it byte for
byte with the saved candidate diff. No other working-tree edits were reverted.
