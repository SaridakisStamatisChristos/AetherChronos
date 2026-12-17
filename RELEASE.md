# AetherChronos 0.2.0

## Changes since 0.1.0

- Crash recovery: zero-filled tails and torn final frames are quarantined to `<journal>.torn-<offset>` and truncated instead of making the database unopenable. Corruption before the final frame still fails. `Database::recovery()` reports what was removed; `Database::open_strict` keeps the old refuse-everything behaviour.
- Frames are validated before they are made durable.
- Merge-base search is linear in history length (previously quadratic: 1.3 s at 8,000 transactions).
- Commit fsync no longer blocks snapshot readers: the journal, index and state have separate locks.
- New journals synchronize their parent directory. Lock poisoning no longer cascades into panics; a writer panic refuses further writes until reopen.
- Unreadable journal tails are classified by a forward scan for later valid frames, so mid-journal corruption is never mistaken for an interrupted write, and partial frames followed by zeros or stale data are recovered.
- Indexed reads no longer wait for page-index writes: the index writer and a read-only handle are separated.
- Exhaustive crash-point fault injection for the journal and an injected write-failure test.
- `lib.rs` split into `tree`, `crc` and `journal` modules.
- Durable commits overwrite pre-allocated journal space, so each sync need not commit a new file size; compact commit frames shrink journals about 3×; the page index is maintained by a background thread and is no longer synced on every commit.
- Code formatted with rustfmt; clippy clean under `-D warnings`; CI lint job added.

## Measured comparison (0.2.0)

All runs are fully durable: SQLite uses `synchronous=FULL`; Chronos syncs its journal on every commit. Workloads: `examples/native_comparison.rs` against `benchmarks/native_sqlite.c` (1,000 rows per transaction, then 100,000 random lookups), and `examples/single_row_commits.rs` against `benchmarks/sqlite_single_row.c` (one row per transaction). SQLite 3.45.1. "Here" is a 2-core Linux container whose ext4 is mounted `nobarrier`, which understates sync cost for both engines; "CI" is GitHub's ubuntu-latest runner via the native comparison workflow.

**One row per transaction (commits per second, median)**

| | Here (5 runs × 10,000) | CI (3 runs × 3,000) |
|---|---|---|
| Chronos, journal only | 24,400 | 6,700 |
| Chronos, indexed | 17,600 | 6,400 |
| SQLite WAL | 15,100 | 3,800 |
| SQLite DELETE | 2,500 | 830 |

**1,000 rows per transaction (seconds, median)**

| Rows | Chronos insert | SQLite insert | Chronos lookup | SQLite lookup |
|---|---|---|---|---|
| 100,000 (here) | 0.042 | 0.089 | 0.037 | 0.250 |
| 1,000,000 (here) | 0.47 | 1.03 | 0.30 | 0.34 |
| 100,000 (CI, one run) | 0.068 | 0.197 | 0.040 | 0.345 |

**Footprint at 1,000,000 rows (here)**

| | Chronos | SQLite |
|---|---|---|
| Disk, journal only | 10 MB | 17 MB |
| Disk, journal and index | 53 MB | 17 MB |
| Peak memory | 270 MB | 13 MB |

Chronos keeps every version of every row in memory and, when indexed, a second on-disk copy; SQLite keeps only current rows and reads through a small page cache. Matching SQLite on memory would need history that is not resident, a different storage design. Small databases occupy at least 1 MiB because the journal reserves space ahead. These are narrow key-value workloads; SQLite is a general SQL engine. Re-run the workflow on your hardware before relying on them.

## 0.1.0 release candidate

All 24 implementation targets have candidate commits. Release acceptance remains conditional on the integrated release qualification workflow for the exact candidate SHA.

The engine includes persistent binary journaling, immutable snapshots, optional page-backed AVL indexing, snapshot isolation, bitemporal assertions, branch ancestry and three-way merge, native SQL-like execution, transfer and recovery tools.

## Observed baseline evidence

Native comparison run 49925912541 (commit 29d9bbfac9bb2467c6a343d11b157d89b57ca64e): 100,000 inserts, Chronos 12.310617281 s versus SQLite 0.148161702 s; 100,000 lookups, Chronos 7.54584716 s versus SQLite 0.778436720 s. SQLite is faster on this workload. Chronos retains history and a separate index; the workloads do not establish equivalent feature sets. Subsequent fast-path optimization requires remeasurement.

## Acceptance

Linux and Windows debug and release tests, release build, million-record journal benchmark, extended indexed benchmark, historical amplification and native SQLite comparison must all succeed in the same integrated workflow. Inspect evidence before publishing. No performance threshold or production certification is implied by passing the gate.

Known limitations are documented in README.md and docs/ARCHITECTURE.md. No merge or publication is performed by the workflow.
