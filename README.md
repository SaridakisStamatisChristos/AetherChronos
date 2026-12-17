# AetherChronos

An experimental embedded temporal database engine written in dependency-free Rust. It combines an append-only binary journal, immutable AVL snapshots, optional persistent page index, branchable transaction history and a native SQL-like interface.

## Build and run

Use stable Rust 1.89 or newer (OS file locking requires a recent compiler).

```sh
cargo build --release
cargo test --all-targets
cargo run --release -- chronos.db chronos.pages
```

The optional index is derived from the journal. Without an explicit index path, the CLI opens the journal and any persistently selected managed index.

## Example

```sql
CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
INSERT INTO users VALUES (1, 'Alice');
BEGIN TRANSACTION;
UPDATE users SET name = 'Bob' WHERE id = 1;
SELECT * FROM users WHERE id = 1;
COMMIT;
SELECT * FROM users AS OF TRANSACTION 2;
CREATE BRANCH experiment FROM TRANSACTION 2;
CHECKOUT experiment;
UPDATE users SET name = 'Carol' WHERE id = 1;
CHECKOUT main;
DIFF ALL 2 3;
```

Raw key-value commands: PUT, GET, GET AS OF TRANSACTION, SELECT HISTORY, SELECT HISTORY RANGE, DIFF and DIFF ALL. Branch commands: CREATE BRANCH, CHECKOUT, MERGE. SQL merge rejects conflicts; the embedded API also exposes Ours and Theirs policies.

Valid-time example:

```sql
ASSERT VALID 7 FROM 0 UNTIL 100 'original';
ASSERT VALID 7 FROM 20 UNTIL 30 'correction';
SELECT VALID 7 AT 25;
SELECT INTERVALS 7 FROM 0 UNTIL 100;
```

Intervals are half-open; later assertions override earlier ones. NULL is a temporal tombstone.

## Embedded API

```rust
use aetherchronos::Database;
fn main() -> std::io::Result<()> {
    let db = Database::open("example.db")?;
    let mut tx = db.begin();
    tx.put(7, b"hello".to_vec());
    let id = db.commit(tx)?;
    assert_eq!(db.snapshot(id).unwrap().get(7).unwrap().as_ref(), b"hello");
    Ok(())
}
```

## Administration

Use .help, .info, .branches, .verify, .backup PATH, .restore PATH, .compact PATH, .export TRANSACTION PATH and .import BRANCH PATH. Pass --strict for nonzero exit on script errors. Snapshot imports overlay the destination branch; they are not whole-database replacements. Portable restore removes machine-specific index selection metadata.

## Design and limitations

See [architecture](docs/ARCHITECTURE.md) and [qualification](docs/QUALIFICATION.md). This is a release candidate, not a certified production database. Journals written by 0.2 cannot be opened by 0.1. SQL is a deliberately limited dialect; no joins, secondary indexes, general predicates or relational deletion. Relational primary keys are unsigned 32-bit values represented by SQL INT. Snapshot isolation is not serializability. Historical snapshots remain resident in memory. Journal compaction preserves history rather than pruning it. Performance is measured only for the narrow workloads in RELEASE.md; no general superiority is claimed. Historical snapshots stay in memory, so memory use grows with history.
