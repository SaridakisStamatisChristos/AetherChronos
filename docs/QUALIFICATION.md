# Qualification protocol

Run cargo test --all-targets and cargo test --release --all-targets. The Chronos verification workflow covers Linux and Windows. Tests include snapshot reference models, branch merges, schema remapping, temporal assertions, transfer validation, torn journal and index writes, concurrency and CLI integration.

Benchmark workflows:
- Chronos benchmark: million-record journal workload and Python SQLite baseline (not a native comparison).
- Extended Chronos benchmark: persistent index, concurrency, branch and recovery workload.
- Historical storage benchmark: temporal append amplification and historical reads.
- Native SQLite comparison: native prepared statements versus persistent Chronos reads, matching batch size and deterministic key sequence.

Record exact commit, runner, compiler, workload, elapsed time, memory and storage artifacts. Do not compare journal-only results with persistent index results without labeling the distinction. Do not report unexecuted tests as passed. Release qualification requires green mandatory checks and inspection of benchmark artifacts; this document does not assert that the current candidate has passed.
