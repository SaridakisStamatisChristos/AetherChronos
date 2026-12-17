# Architecture and persistence contract

## Authority and transaction publication

The CHRONOS3 journal is authoritative. Each frame has a little-endian 32-bit payload length and CRC32 followed by its payload. Commit frames carry a branch name, parent transaction and namespace-qualified records; merge frames also carry a second parent. Branch creation and managed index selection have separate tags. Append frames can encode a suffix relative to an existing value. A complete journal frame is synchronized before its state is published. Incomplete trailing frames are truncated on reopen; complete checksum-invalid frames fail recovery.

The process holds an exclusive OS file lock. A mutex serializes commit publication. Readers hold immutable Arc-backed AVL roots. Transactions use a fixed base snapshot plus pending writes and append buffers. Conflicting writes are rejected; disjoint writes can commit against a newer branch head. This provides snapshot isolation, not predicate locking or serializability.

## Namespaces and history

A 128-bit internal key separates raw, relational and temporal namespaces. Immutable AVL path copying shares unchanged subtrees. Prefix-linked values share append-only history. Transaction IDs are global; branch history follows first-parent ancestry. Merge uses a maximal common ancestor and rejects ambiguous multiple bases. Relational merges reconcile logical table names and schemas before mapping physical IDs.

## Persistent index

The optional CHPAGE01 sidecar uses fixed 4096-byte pages with checksums. Immutable AVL nodes refer to earlier child and value pages. Values use overflow chains and prefix/suffix descriptors. Root manifests associate transaction and parent roots with index roots. The index is derived, not authoritative: journal replay can reconstruct missing checkpoints. A failed sidecar update can disable indexed reads while preserving journal-backed state.

## Transfer and recovery

CHREXP02 snapshot exports contain a record count and checksummed namespace-qualified records. Imports validate bounds and typed content before committing an overlay. Portable journal copies preserve transaction IDs and ancestry but omit selected-index path metadata. Index compaction rebuilds historical roots into a new sidecar. Retention and history pruning are not implemented.

## Operational boundaries

One process owns a journal at a time. CRC32 detects accidental corruption, not malicious tampering. Directory durability differs by operating system. Full replay verification consumes memory proportional to retained history. Physical power-loss guarantees depend on filesystem and storage behavior.
