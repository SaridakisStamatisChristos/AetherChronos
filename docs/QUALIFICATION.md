# Qualification protocol

Run cargo test --all-targets and cargo test --release --all-targets. The Chronos verification workflow covers Linux and Windows. Tests include snapshot reference models, branch merges, schema remapping, temporal assertions, transfer validation, torn journal and index writes, concurrency and CLI integration.

Benchmark workflows:
- Chronos benchmark: million-record journal workload and Python SQLite baseline (not a native comparison).
- Extended Chronos benchmark: persistent index, concurrency, branch and recovery workload.
- Historical storage benchmark: temporal append amplification and historical reads.
- Native SQLite comparison: native prepared statements versus persistent Chronos reads, matching batch size and deterministic key sequence.

Record exact commit, runner, compiler, workload, elapsed time, memory and storage artifacts. Do not compare journal-only results with persistent index results without labeling the distinction. Do not report unexecuted tests as passed. Release qualification requires green mandatory checks and inspection of benchmark artifacts; this document does not assert that the current candidate has passed.

## Campaign F

Run the following on Linux with the SQLite development library or on Windows
x64 with the system winsqlite3 DLL. Use stable Rust, Git and Python 3.10+.
The standalone benchmark manifest keeps SQLite out of the engine.

```sh
cargo test --all-targets
cargo test --release --all-targets
cargo build --release --examples
cargo build --offline --release --manifest-path qualification/Cargo.toml
python qualification/run.py
```

The workflow runs both platforms independently. Check the SHA in environment.json
against the candidate. A green run means the correctness checks and measurements
completed. Inspect summary.json for missed engineering goals before qualifying a
release. Never combine times from different runners. Raw samples are in
samples.json and extended.json. A failed run may have partial artifacts.

Each of four trials alternates engine order and uses a fresh directory, 100,000
sequential keys starting at zero, eight-byte little-endian values and 100,000
deterministic pseudorandom point probes. Both engines materialize owned values
and validate them. Batch sizes are 1,000 and 10,000. Setup and statement
preparation precede timing. Chronos uses durable journal commits and persistent
checkpoints and retains every version. SQLite uses native prepared statements,
DELETE rollback journaling and FULL synchronization, retaining current state.
Both commit each batch durably. Their sync counts and retained data differ.
The Chronos driver requires disk_get and fails if the index becomes disabled.

Reopen time includes opening the store through the first verified lookup in
a new process after a clean close. OS caches remain warm. A full key sweep
follows outside the timer. Peak resident memory covers the whole process,
including verification. Storage amplification divides retained file lengths
by logical key plus value bytes. It does not measure physical device writes.
The separate extended example uses the original 10,000 initial rows, 400
concurrent commits and a branch merge. Temporal and million-row journal-only
measurements are separate from SQLite comparisons.

The 1,000-row batch medians and original extended example determine the five
historical goal flags. Historical ratios use the fixed reference figures
14.690 seconds, 6.170 seconds and 110,411,776 bytes. They are indicative across
hardware. Use paired measurements for same-runner SQLite comparisons.

The integration tests exercise seeded three-way merges against an ordered map,
conflict atomicity, concurrent snapshots, every final-frame cut, checksum
corruption, interrupted index publication and rebuilding from independently
encoded CHRONOS3 fixtures using the 7177f2b layout. These byte cuts simulate
interrupted writes without claiming physical power-loss testing.
