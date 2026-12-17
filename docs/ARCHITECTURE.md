# Architecture and persistence contract

## Authority and transaction publication

The CHRONOS3 journal is authoritative. Each frame has a little-endian 32-bit payload length and CRC32 followed by its payload. Commit frames carry a branch name, parent transaction and namespace-qualified records; merge frames also carry a second parent. Branch creation and managed index selection have separate tags. Append frames can encode a suffix relative to an existing value. Every frame is decoded and validated against current state before it is written, so the journal never holds a durable frame that replay would reject. A frame is synchronized before its state is published.

## Journal layout and commit cost

Commit frames written by 0.2 use tag 5: records are sorted by key, the first key is stored whole and each later one as a varint difference from its predecessor, and each size is a varint whose low bit marks a suffix of the current value. A batch of small rows costs about 10 bytes per row instead of 28. Tags 0 and 4 from earlier versions are still read.

The journal file is grown ahead of use in steps of 1 MiB to 64 MiB (one eighth of its size) by writing zeros and syncing the new size once. A commit then overwrites space that is already allocated, so its single `fdatasync` does not also have to commit a new file size; on ext4 that halves the cost of a small durable commit. Zeros after the last frame are free space: they are never data, are accepted by strict opening, and are not quarantined. `journal_bytes` and backups cover only the frames. A small database therefore occupies at least 1 MiB on disk. Journals written by 0.2 cannot be opened by 0.1.

## Crash recovery

Replay stops at the first byte that does not begin a checksum-valid frame. If everything from there to the end of the file is zero, it is reserved free space and nothing is wrong. Otherwise it is classified as one of two things. It is the residue of an interrupted append (a partial frame, possibly followed by reserved zeros, or stale block contents) when no checksum-valid frame starts anywhere inside it. Otherwise it is corruption: a torn write only ever damages the last append, so a valid frame after the damage proves that earlier, acknowledged data was harmed. The forward scan checksums at most 1 GiB of candidate frames; if that budget is exhausted the bytes are treated as corruption, so an unclassifiable tail is never truncated. A checksum-valid frame that does not decode is always corruption.

On a default open, residue (including any reserved zeros after it) is copied to `<journal>.torn-<offset>`, the copy and its directory are synchronized, and only then is the journal truncated. `Database::recovery()` reports the offset, byte count and quarantine path, and the CLI prints a warning. Corruption always fails to open and changes nothing. `Database::open_strict` refuses any repair.

The contract is checked by `tests/fault_injection.rs`, which cuts a mixed workload's journal at every byte offset, with and without zero-filled tails, across repeated crashes, and requires recovery to yield exactly the last acknowledged state; and by a unit test that injects a write failure and requires the writer to refuse further mutations while publishing nothing.

## Concurrency

The process holds an exclusive OS file lock. Four in-process locks are always taken in the order journal, indexer, index, state. The journal mutex serializes every mutation and is held across write and fsync. The index writer mutex owns the page-index writer. The index view lock guards a read-only page-index handle and the per-version index roots; it is held only to copy them or push new roots, so indexed reads proceed while index pages are written. A commit does not write the index itself: it queues its changes, and a background thread indexes queued versions in commit order, writing a batch of versions with one write. Roots are published only after their pages are written. Reads of a version the index has not reached are served from memory, where every version is resident. `disk_get` and `wait_for_index` wait for the index to catch up. The state lock guards in-memory history and is held only for in-memory work, never across file I/O, so taking a snapshot does not wait for a commit's fsync. Readers hold immutable Arc-backed AVL roots. A failed journal write or a panic while writing refuses further writes until reopen. Transactions use a fixed base snapshot plus pending writes and append buffers. Conflicting writes are rejected; disjoint writes can commit against a newer branch head. This provides snapshot isolation, not predicate locking or serializability.

## Namespaces and history

A 128-bit internal key separates raw, relational and temporal namespaces. Immutable AVL path copying shares unchanged subtrees. Prefix-linked values share append-only history. Transaction IDs are global; branch history follows first-parent ancestry. Merge uses the maximal common ancestor, found in time linear in history length, and rejects ambiguous multiple bases. Relational merges reconcile logical table names and schemas before mapping physical IDs.

## Persistent index

The index is derived, so commits do not sync it. Pages are synced after a rebuild, every 64 MiB written, by `sync_index`, and when the database is dropped. A crash can lose recent index pages in any order; pages are checksummed and carry their own id, so a lost page is detected, the read falls back to memory, and the next open rebuilds missing checkpoints from the journal. `tests/recovery.rs` zeroes ranges of index pages and checks every read against the journal.

The optional CHPAGE01 sidecar uses fixed 4096-byte pages with checksums. Immutable AVL nodes refer to earlier child and value pages. Values use overflow chains and prefix/suffix descriptors. Root manifests associate transaction and parent roots with index roots. The index is derived, not authoritative: journal replay can reconstruct missing checkpoints. A failed sidecar update can disable indexed reads while preserving journal-backed state.

## Transfer and recovery

CHREXP02 snapshot exports contain a record count and checksummed namespace-qualified records. Imports validate bounds and typed content before committing an overlay. Portable journal copies preserve transaction IDs and ancestry but omit selected-index path metadata. Index compaction rebuilds historical roots into a new sidecar. Retention and history pruning are not implemented.

## Operational boundaries

One process owns a journal at a time. CRC32 detects accidental corruption, not malicious tampering. Creating a journal synchronizes its parent directory on Unix; directory durability on other systems depends on the operating system. Full replay verification consumes memory proportional to retained history. Physical power-loss guarantees depend on filesystem and storage behavior.
