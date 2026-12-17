# Architecture and persistence contract

## Authority and transaction publication

The CHRONOS3 journal is authoritative. Each frame has a little-endian 32-bit payload length and CRC32 followed by its payload. Commit frames carry a branch name, parent transaction and namespace-qualified records; merge frames also carry a second parent. Branch creation and managed index selection have separate tags. Append frames can encode a suffix relative to an existing value. Every frame is decoded and validated against current state before it is written, so the journal never holds a durable frame that replay would reject. A frame is synchronized before its state is published.

## Crash recovery

Replay distinguishes an unreadable *tail* from corruption. The tail is unreadable when the file ends inside a frame header, a frame's declared length runs past the end of the file, the final frame fails its checksum, or every remaining byte is zero (some filesystems leave zero-filled extents after power loss). On a default open, those bytes are copied to `<journal>.torn-<offset>`, the copy is synchronized, and only then is the journal truncated; `Database::recovery()` reports the offset, byte count and quarantine path, and the CLI prints a warning. Nothing unreadable before the final frame is ever truncated: a checksum failure followed by more data, a non-zero oversized length, or a checksum-valid frame that does not decode always fails to open. `Database::open_strict` refuses any repair and leaves the file untouched.

A length field corrupted into a smaller-but-still-too-large value that points past the end of the file is indistinguishable from a torn write and is quarantined as one; the quarantine file keeps those bytes recoverable.

The process holds an exclusive OS file lock. Three in-process locks are always taken in the order journal, index, state. The journal mutex serializes every mutation and is held across write and fsync. The index lock guards the derived page index. The state lock guards in-memory history and is held only for in-memory work, never across file I/O, so taking a snapshot does not wait for a commit's fsync. Readers hold immutable Arc-backed AVL roots. A failed journal write or a panic while writing refuses further writes until reopen. Transactions use a fixed base snapshot plus pending writes and append buffers. Conflicting writes are rejected; disjoint writes can commit against a newer branch head. This provides snapshot isolation, not predicate locking or serializability.

## Namespaces and history

A 128-bit internal key separates raw, relational and temporal namespaces. Immutable AVL path copying shares unchanged subtrees. Prefix-linked values share append-only history. Transaction IDs are global; branch history follows first-parent ancestry. Merge uses the maximal common ancestor, found in time linear in history length, and rejects ambiguous multiple bases. Relational merges reconcile logical table names and schemas before mapping physical IDs.

## Persistent index

The optional CHPAGE01 sidecar uses fixed 4096-byte pages with checksums. Immutable AVL nodes refer to earlier child and value pages. Values use overflow chains and prefix/suffix descriptors. Root manifests associate transaction and parent roots with index roots. The index is derived, not authoritative: journal replay can reconstruct missing checkpoints. A failed sidecar update can disable indexed reads while preserving journal-backed state.

## Transfer and recovery

CHREXP02 snapshot exports contain a record count and checksummed namespace-qualified records. Imports validate bounds and typed content before committing an overlay. Portable journal copies preserve transaction IDs and ancestry but omit selected-index path metadata. Index compaction rebuilds historical roots into a new sidecar. Retention and history pruning are not implemented.

## Operational boundaries

One process owns a journal at a time. CRC32 detects accidental corruption, not malicious tampering. Creating a journal synchronizes its parent directory on Unix; directory durability on other systems depends on the operating system. Full replay verification consumes memory proportional to retained history. Physical power-loss guarantees depend on filesystem and storage behavior.
