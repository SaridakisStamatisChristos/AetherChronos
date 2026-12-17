# Specification reconciliation
Baseline ea2dc06: CI 52 green. New changes require CI.
| Requirement | State |
|---|---|
| Binary journal, checksums, torn-tail recovery | implemented |
| Persistent AVL, page manager, root manifests | implemented |
| Incremental recovery | streaming exact comparison; full traversal remains |
| MVCC, snapshot isolation, write conflict detection | implemented |
| Rollback | dropping uncommitted transaction |
| Bitemporal assertions | implemented; per-key assertion history copied |
| Branches, ancestry, three-way merge | implemented |
| Schema reconciliation | safe compatible union; conflicting IDs rejected |
| SQL lexer/parser, typed rows, historical reads | implemented subset; no general scans or joins |
| CLI, import/export, backup | implemented |
| Compaction | sidecar rebuild and managed selection; journal history retained |
| Crash tests | journal: exhaustive crash-point injection, zero-filled and stale tails, repeated crashes, mid-journal corruption, injected write failure; index sidecar: existing crash matrix |
| Million-record benchmark | journal mode measured, CI run 49909844819 |
| Indexed, concurrent, historical and merge benchmarks | native comparison measured (RELEASE.md); merge-base and reader-latency regression tests; others outstanding |
| Release | outstanding |
