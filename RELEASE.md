# AetherChronos 0.1.0 release candidate

All 24 implementation targets have candidate commits. Release acceptance remains conditional on the integrated release qualification workflow for the exact candidate SHA.

The engine includes persistent binary journaling, immutable snapshots, optional page-backed AVL indexing, snapshot isolation, bitemporal assertions, branch ancestry and three-way merge, native SQL-like execution, transfer and recovery tools.

## Observed baseline evidence

Native comparison run 49925912541 (commit 29d9bbfac9bb2467c6a343d11b157d89b57ca64e): 100,000 inserts, Chronos 12.310617281 s versus SQLite 0.148161702 s; 100,000 lookups, Chronos 7.54584716 s versus SQLite 0.778436720 s. SQLite is faster on this workload. Chronos retains history and a separate index; the workloads do not establish equivalent feature sets. Subsequent fast-path optimization requires remeasurement.

## Acceptance

Linux and Windows debug and release tests, release build, million-record journal benchmark, extended indexed benchmark, historical amplification and native SQLite comparison must all succeed in the same integrated workflow. Inspect evidence before publishing. No performance threshold or production certification is implied by passing the gate.

Known limitations are documented in README.md and docs/ARCHITECTURE.md. No merge or publication is performed by the workflow.
