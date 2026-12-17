# Architecture and persistence contract

## Authority and transaction publication

The CHRONOS3 journal is authoritative. Each frame has a little-endian 32-bit payload length and CRC32 followed by its payload. Commit frames carry a branch name, parent transaction and namespace-qualified records; merge frames also carry a second parent. Branch creation and managed index selection have separate tags. Append frames can encode a suffix relative to an existing value. Every frame is decoded and validated against current state before it is written, so the journal never holds a durable frame that replay would reject. A frame is synchronized before its state is published.

## Crash recovery

Replay stops at the first byte that does not begin a checksum-valid frame. Everything from there to the end of the file is classified as one of two things. It is the residue of an interrupted append (a partial frame, zero-filled extents, or stale block contents) when it is all zeros or when no checksum-valid frame starts anywhere inside it. Otherwise it is corruption: a torn write only ever damages the last append, so a valid frame after the damage proves that earlier, acknowledged data was harmed. The forward scan checksums at most 1 GiB of candidate frames; if that budget is exhausted the bytes are treated as corruption, so an unclassifiable tail is never truncated. A checksum-valid frame that does not decode is always corruption.

On a default open, residue is copied to `<journal>.torn-<offset>`, the copy and its directory are synchronized, and only then is the journal truncated. `Database::recovery()` reports the offset, byte count and quarantine path, and the CLI prints a warning. Corruption always fails to open and changes nothing. `Database::open_strict` refuses any repair.

The contract is checked by `tests/fault_injection.rs`, which cuts a mixed workload's journal at every byte offset, with and without zero-filled tails, across repeated crashes, and requires recovery to yield exactly the last acknowledged state; and by a unit test that injects a write failure and requires the writer to refuse further mutations while publishing nothing.

## Concurrency

The process holds an exclusive OS file lock. Four in-process locks are always taken in the order journal, indexer, index, state. The journal mutex serializes every mutation and is held across write and fsync. The indexer mutex owns the page-index writer and is only used by mutations. The index lock guards a read-only page-index handle and the per-version index roots; it is held only to copy them or push a new root, so indexed reads proceed while the indexer writes and syncs pages. The state lock guards in-memory history and is held only for in-memory work, never across file I/O, so taking a snapshot does not wait for a commit's fsync. Readers hold immutable Arc-backed AVL roots. A failed journal write or a panic while writing refuses further writes until reopen. Transactions use a fixed base snapshot plus pending writes and append buffers. Conflicting writes are rejected; disjoint writes can commit against a newer branch head. This provides snapshot isolation, not predicate locking or serializability.

## Namespaces and history

A 128-bit internal key separates raw, relational and temporal namespaces. Immutable AVL path copying shares unchanged subtrees. Prefix-linked values share append-only history. Transaction IDs are global; branch history follows first-parent ancestry. Merge uses the maximal common ancestor, found in time linear in history length, and rejects ambiguous multiple bases. Relational merges reconcile logical table names and schemas before mapping physical IDs.

## Persistent index

The optional CHPAGE01 sidecar uses fixed 4096-byte pages with checksums. Immutable AVL nodes refer to earlier child and value pages. Values use overflow chains and prefix/suffix descriptors. Root manifests associate transaction and parent roots with index roots. The index is derived, not authoritative: journal replay can reconstruct missing checkpoints. A failed sidecar update can disable indexed reads while preserving journal-backed state.

## Transfer and recovery

CHREXP02 snapshot exports contain a record count and checksummed namespace-qualified records. Imports validate bounds and typed content before committing an overlay. Portable journal copies preserve transaction IDs and ancestry but omit selected-index path metadata. Index compaction rebuilds historical roots into a new sidecar. Retention and history pruning are not implemented.

## Operational boundaries

One process owns a journal at a time. CRC32 detects accidental corruption, not malicious tampering. Creating a journal synchronizes its parent directory on Unix; directory durability on other systems depends on the operating system. Full replay verification consumes memory proportional to retained history. Physical power-loss guarantees depend on filesystem and storage behavior.
