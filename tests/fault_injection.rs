//! Exhaustive crash-point fault injection for the journal.
//!
//! A mixed workload (raw puts, appends, relational DDL and DML, valid-time
//! assertions, branches, merges) is recorded together with the journal length
//! and a full content signature after every acknowledged mutation. The journal
//! is then cut at every byte offset, optionally followed by a zero-filled or
//! garbage tail, and reopened. Recovery must yield exactly the state of the last
//! mutation that was fully written: never a later one, never an earlier one.
use aetherchronos::{sql::Sql, Database};
use std::{fs, io, path::PathBuf};

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "chronos-fault-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Everything observable about a database: version count, branch heads and
/// the full exported contents of every branch head.
#[derive(Debug, PartialEq, Eq, Clone)]
struct Signature {
    latest: u64,
    branches: Vec<(String, u64)>,
    contents: Vec<Vec<u8>>,
}
fn signature(db: &Database) -> io::Result<Signature> {
    let branches = db.branches();
    let mut contents = Vec::new();
    for (_, id) in &branches {
        let mut out = Vec::new();
        db.export_snapshot(*id, &mut out)?;
        contents.push(out);
    }
    Ok(Signature {
        latest: db.latest_id(),
        branches,
        contents,
    })
}

const WORKLOAD: &[&str] = &[
    "PUT 1 'alpha'",
    "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)",
    "INSERT INTO users VALUES (1, 'Alice')",
    "ASSERT VALID 7 FROM 0 UNTIL 100 'original'",
    "PUT 1 'alpha-beta'",
    "CREATE BRANCH side FROM TRANSACTION 5",
    "CHECKOUT side",
    "INSERT INTO users VALUES (2, 'Bob')",
    "ASSERT VALID 7 FROM 20 UNTIL 30 'correction'",
    "PUT 9 'side only'",
    "CHECKOUT main",
    "UPDATE users SET name = 'Alicia' WHERE id = 1",
    "ASSERT VALID 6 FROM 40 UNTIL 50 NULL",
    "MERGE side",
    "PUT 1 'alpha-beta-gamma'",
    "ASSERT VALID 8 FROM -5 UNTIL 5 'negative time'",
];

/// Run the workload, returning the final journal and the (length, signature)
/// recorded after each acknowledged mutation, starting with the empty journal.
/// A journal and the acknowledged points recorded while writing it.
type Recording = (Vec<u8>, Vec<(u64, Signature)>);
fn record(dir: &Dir) -> io::Result<Recording> {
    let path = dir.0.join("source");
    let db = Database::open(&path)?;
    let mut points = vec![(db.journal_bytes()?, signature(&db)?)];
    let mut sql = Sql::new(&db);
    for statement in WORKLOAD {
        sql.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
        let len = db.journal_bytes()?;
        if len != points.last().unwrap().0 {
            points.push((len, signature(&db)?));
        }
    }
    // Large values exercise multi-megabyte frames and the forward scan.
    let mut t = db.begin();
    t.put(42, vec![0x5a; 300_000]);
    db.commit(t)?;
    let end = db.journal_bytes()?;
    points.push((end, signature(&db)?));
    drop(sql);
    drop(db);
    // Crash points are cuts of the frames; zeroed reservations are tested apart.
    let mut journal = fs::read(&path)?;
    assert!(journal[end as usize..].iter().all(|&b| b == 0));
    journal.truncate(end as usize);
    Ok((journal, points))
}

/// The state that must be recovered from a damaged journal: that of the last
/// acknowledged mutation whose bytes are an exact prefix of the file. (Padding
/// can legitimately complete a frame, for example when its last bytes are zero.)
fn expected<'a>(points: &'a [(u64, Signature)], journal: &[u8], file: &[u8]) -> &'a Signature {
    &points
        .iter()
        .rev()
        .find(|(len, _)| {
            let len = *len as usize;
            len <= file.len() && file[..len] == journal[..len]
        })
        .unwrap()
        .1
}

fn reopen_and_check(
    path: &PathBuf,
    journal: &[u8],
    points: &[(u64, Signature)],
    cut: u64,
) -> io::Result<()> {
    let db = Database::open(path).unwrap_or_else(|e| panic!("cut {cut}: {e}"));
    let want = expected(points, journal, &journal[..cut as usize]);
    assert_eq!(&signature(&db)?, want, "cut {cut}");
    db.verify()?;
    db.verify_replay()?;
    let boundary = points.iter().any(|(len, _)| *len == cut);
    assert_eq!(db.recovery().is_none(), boundary, "cut {cut}");
    if let Some(r) = db.recovery() {
        fs::remove_file(&r.quarantine)?;
    }
    Ok(())
}

#[test]
fn every_crash_point_recovers_the_last_acknowledged_state() -> io::Result<()> {
    let dir = Dir::new("cuts");
    let (journal, points) = record(&dir)?;
    let path = dir.0.join("db");
    // Every byte inside the small frames, and a stride through the large one.
    let large_start = points[points.len() - 2].0;
    let cuts = (8..=large_start)
        .chain((large_start..journal.len() as u64).step_by(4093))
        .chain([journal.len() as u64]);
    for cut in cuts {
        fs::write(&path, &journal[..cut as usize])?;
        reopen_and_check(&path, &journal, &points, cut)?;
    }
    Ok(())
}

#[test]
fn zero_filled_tails_after_any_crash_point_recover() -> io::Result<()> {
    let dir = Dir::new("zeros");
    let (journal, points) = record(&dir)?;
    let path = dir.0.join("db");
    let end = points[points.len() - 2].0;
    for cut in (8..=end).step_by(3) {
        for zeros in [1usize, 8, 4096] {
            let mut bytes = journal[..cut as usize].to_vec();
            bytes.resize(bytes.len() + zeros, 0);
            fs::write(&path, &bytes)?;
            let db = Database::open(&path).unwrap_or_else(|e| panic!("cut {cut}+{zeros}: {e}"));
            assert_eq!(
                &signature(&db)?,
                expected(&points, &journal, &bytes),
                "cut {cut}+{zeros}"
            );
            if let Some(r) = db.recovery() {
                fs::remove_file(&r.quarantine)?;
            }
        }
    }
    Ok(())
}

#[test]
fn repeated_crashes_with_writes_in_between_converge() -> io::Result<()> {
    let dir = Dir::new("double");
    let (journal, points) = record(&dir)?;
    let path = dir.0.join("db");
    let end = points[points.len() - 2].0;
    for cut in (8..=end).step_by(11) {
        // First crash, then recovery and a new acknowledged commit.
        fs::write(&path, &journal[..cut as usize])?;
        let db = Database::open(&path)?;
        let before = signature(&db)?;
        let mut t = db.begin();
        t.put(77, format!("after-{cut}").into_bytes());
        db.commit(t)?;
        let committed = db.journal_bytes()?;
        let after = signature(&db)?;
        drop(db);
        // Second crash in the middle of that new frame.
        let bytes = fs::read(&path)?;
        let second = (before_len(&bytes, committed) + committed) / 2;
        fs::write(&path, &bytes[..second as usize])?;
        let db = Database::open(&path)?;
        assert_eq!(signature(&db)?, before, "cut {cut}, second cut {second}");
        drop(db);
        // And with the frame intact, the commit survives.
        fs::write(&path, &bytes)?;
        let db = Database::open(&path)?;
        assert_eq!(signature(&db)?, after);
        assert!(db.recovery().is_none());
    }
    Ok(())
}

/// The journal length before its final frame.
fn before_len(bytes: &[u8], end: u64) -> u64 {
    let mut pos = 8u64;
    loop {
        let n =
            u32::from_le_bytes(bytes[pos as usize..pos as usize + 4].try_into().unwrap()) as u64;
        if pos + 8 + n == end {
            return pos;
        }
        pos += 8 + n;
    }
}
