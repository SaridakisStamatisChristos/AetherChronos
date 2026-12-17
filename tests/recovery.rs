//! Regression tests for crash recovery, merge-base cost and reader latency.
use aetherchronos::{Database, Resolution};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "chronos-recovery-{name}-{}-{}",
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

/// Create a journal with three committed keys, trim the reserved free space
/// (the layout of a compacted or 0.1.0 journal) and return its length.
fn three_commits(path: &PathBuf) -> io::Result<u64> {
    let db = Database::open(path)?;
    for i in 0..3 {
        let mut t = db.begin();
        t.put(i, format!("value-{i}").into_bytes());
        db.commit(t)?;
    }
    let len = db.journal_bytes()?;
    drop(db);
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(len)?;
    Ok(len)
}

fn assert_intact(db: &Database) {
    assert_eq!(db.latest_id(), 3);
    for i in 0..3 {
        assert_eq!(
            db.current().get(i).unwrap().as_ref(),
            format!("value-{i}").as_bytes()
        );
    }
    db.verify().unwrap();
    db.verify_replay().unwrap();
}

#[test]
fn zero_filled_tail_is_free_space() -> io::Result<()> {
    for zeros in [1usize, 7, 8, 9, 4096, 70_000] {
        let dir = Dir::new("zeros");
        let path = dir.0.join("db");
        let len = three_commits(&path)?;
        fs::OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(&vec![0; zeros])?;
        // Zeros after the last frame carry no data: they are reserved space,
        // not damage, so nothing is quarantined and strict opening accepts them.
        drop(Database::open_strict(&path)?);
        let db = Database::open(&path)?;
        assert_intact(&db);
        assert!(db.recovery().is_none());
        assert_eq!(db.journal_bytes()?, len);
        // New commits go into the zeroed space and the journal reopens cleanly.
        let mut t = db.begin();
        t.put(9, b"after".to_vec());
        db.commit(t)?;
        drop(db);
        let db = Database::open(&path)?;
        assert!(db.recovery().is_none());
        assert_eq!(db.current().get(9).unwrap().as_ref(), b"after");
    }
    Ok(())
}

#[test]
fn torn_final_frame_contents_are_recovered() -> io::Result<()> {
    let dir = Dir::new("torn");
    let path = dir.0.join("db");
    let len = three_commits(&path)?;
    let mut t = Database::open(&path)?;
    let mut tx = t.begin();
    tx.put(5, vec![7; 600]);
    t.commit(tx)?;
    let end = t.journal_bytes()? as usize;
    drop(t);
    // Simulate a lost sector inside the reserved space: the frame has its full
    // length but stale contents, followed by the remaining zeroed reservation.
    let mut bytes = fs::read(&path)?;
    assert!(bytes.len() > end, "the journal reserves space ahead");
    bytes[end - 300..end].fill(0xAA);
    fs::write(&path, &bytes)?;
    assert!(Database::open_strict(&path).is_err());
    t = Database::open(&path)?;
    assert_intact(&t);
    assert_eq!(t.recovery().unwrap().offset, len);
    assert!(t.current().get(5).is_none());
    Ok(())
}

#[test]
fn stale_data_after_the_last_frame_is_quarantined() -> io::Result<()> {
    let dir = Dir::new("garbage");
    let path = dir.0.join("db");
    let len = three_commits(&path)?;
    // Some filesystems expose stale block contents after an interrupted append.
    let mut f = fs::OpenOptions::new().append(true).open(&path)?;
    f.write_all(&[0xff; 64])?;
    drop(f);
    let before = fs::read(&path)?;
    assert!(Database::open_strict(&path).is_err());
    assert_eq!(fs::read(&path)?, before);
    let db = Database::open(&path)?;
    assert_intact(&db);
    let r = db.recovery().unwrap();
    assert_eq!((r.offset, r.bytes), (len, 64));
    assert_eq!(fs::read(&r.quarantine)?, vec![0xff; 64]);
    Ok(())
}

#[test]
fn merge_base_search_scales_linearly() -> io::Result<()> {
    let dir = Dir::new("merge");
    let path = dir.0.join("db");
    let db = Database::open(&path)?;
    let n = 20_000;
    for i in 0..n {
        let mut t = db.begin();
        t.put(i % 64, vec![1]);
        db.commit(t)?;
    }
    db.create_branch("side", n)?;
    let mut t = db.begin_branch("side")?;
    t.put(1 << 40, vec![2]);
    db.commit(t)?;
    let start = Instant::now();
    db.merge("side", "main", Resolution::Reject)?;
    // The quadratic search took minutes at this size; linear takes milliseconds.
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(db.current().get(1 << 40).unwrap().as_ref(), &[2]);
    Ok(())
}

#[test]
fn criss_cross_merges_are_still_rejected() -> io::Result<()> {
    let dir = Dir::new("criss");
    let path = dir.0.join("db");
    let db = Database::open(&path)?;
    let mut t = db.begin();
    t.put(1, b"base".to_vec());
    db.commit(t)?;
    db.create_branch("b", 1)?;
    for (branch, key) in [("main", 2), ("b", 3)] {
        let mut t = db.begin_branch(branch)?;
        t.put(key, b"x".to_vec());
        db.commit(t)?;
    }
    // Merge each way from the same pair of heads: two maximal common ancestors.
    let heads: Vec<_> = db.branches();
    db.create_branch("m1", heads.iter().find(|h| h.0 == "main").unwrap().1)?;
    db.merge("b", "m1", Resolution::Reject)?;
    db.merge("main", "b", Resolution::Reject)?;
    assert!(db.merge("b", "m1", Resolution::Reject).is_err());
    Ok(())
}

#[test]
fn readers_do_not_wait_for_commit_fsync() -> io::Result<()> {
    let dir = Dir::new("readers");
    let path = dir.0.join("db");
    let db = Arc::new(Database::open(&path)?);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                let mut t = db.begin();
                t.put(i, vec![0; 64]);
                db.commit(t).unwrap();
                i += 1;
            }
        })
    };
    let mut samples: Vec<Duration> = (0..5000)
        .map(|_| {
            let start = Instant::now();
            let _ = db.current();
            start.elapsed()
        })
        .collect();
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    samples.sort();
    // Generous bound for shared CI machines; fsync-bound waits are tens of ms.
    let p99 = samples[samples.len() * 99 / 100];
    assert!(
        p99 < Duration::from_millis(5),
        "p99 snapshot latency {p99:?}"
    );
    Ok(())
}

#[test]
fn mid_journal_length_corruption_is_never_mistaken_for_a_torn_tail() -> io::Result<()> {
    let dir = Dir::new("midlen");
    let path = dir.0.join("db");
    three_commits(&path)?;
    let original = fs::read(&path)?;
    // Corrupt the first frame's length so it points past the end of the file.
    // Without a forward scan this looks exactly like an interrupted append.
    for n in [original.len() as u32, 1 << 20, 64 << 20] {
        let mut bytes = original.clone();
        bytes[8..12].copy_from_slice(&n.to_le_bytes());
        fs::write(&path, &bytes)?;
        assert!(
            matches!(Database::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData),
            "length {n} must be reported as corruption"
        );
        assert_eq!(fs::read(&path)?, bytes, "nothing may be truncated");
    }
    // Corrupting the second of three frames is caught the same way.
    let second = 8 + 8 + u32::from_le_bytes(original[8..12].try_into().unwrap()) as usize;
    let mut bytes = original.clone();
    bytes[second..second + 4].copy_from_slice(&(1u32 << 20).to_le_bytes());
    fs::write(&path, &bytes)?;
    assert!(Database::open(&path).is_err());
    assert_eq!(fs::read(&path)?, bytes);
    Ok(())
}

#[test]
fn indexed_reads_are_correct_and_unblocked_during_checkpoints() -> io::Result<()> {
    let dir = Dir::new("indexed-readers");
    let db = Arc::new(Database::open_indexed(
        dir.0.join("db"),
        dir.0.join("pages"),
    )?);
    let mut t = db.begin();
    for k in 0..256u64 {
        t.put(k, k.to_le_bytes().repeat(64));
    }
    db.commit(t)?;
    let stop = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writer = {
        let (db, stop, commits) = (db.clone(), stop.clone(), commits.clone());
        std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let mut t = db.begin();
                // Large values force multi-page index writes and fsyncs.
                t.put(1_000_000 + i, vec![(i % 251) as u8; 20_000]);
                db.commit(t).unwrap();
                i += 1;
                commits.store(i, Ordering::Relaxed);
            }
        })
    };
    // Keep reading until the writer has made real progress: fsync speed varies
    // by orders of magnitude between machines, so a fixed read count does not
    // guarantee overlap with index checkpoints.
    let started = Instant::now();
    let mut samples = Vec::new();
    let mut round = 0u64;
    while round < 3000 || commits.load(Ordering::Relaxed) < 20 {
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "writer stalled at {} commits",
            commits.load(Ordering::Relaxed)
        );
        let id = db.latest_id();
        let k = round % 256;
        let start = Instant::now();
        let v = db.read_at(id, k)?;
        samples.push(start.elapsed());
        assert_eq!(v, Some(k.to_le_bytes().repeat(64)));
        if id > 1 {
            let newest = db
                .read_at(id, 1_000_000 + id - 2)?
                .expect("committed value");
            assert_eq!(newest, vec![((id - 2) % 251) as u8; 20_000]);
        }
        round += 1;
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    assert!(db.index_enabled(), "index stayed healthy");
    samples.sort();
    let p99 = samples[samples.len() * 99 / 100];
    assert!(
        p99 < Duration::from_millis(5),
        "p99 indexed read latency {p99:?}"
    );
    Ok(())
}

#[test]
fn torn_append_into_reserved_space_is_quarantined() -> io::Result<()> {
    let dir = Dir::new("reserved");
    let path = dir.0.join("db");
    let db = Database::open(&path)?;
    let mut t = db.begin();
    t.put(1, b"kept".to_vec());
    db.commit(t)?;
    let kept = db.journal_bytes()?;
    let mut t = db.begin();
    t.put(2, vec![9; 5000]);
    db.commit(t)?;
    let end = db.journal_bytes()?;
    drop(db);
    // Keep only the first half of the second frame, as if the write tore; the
    // rest of the reservation stays zero.
    let mut bytes = fs::read(&path)?;
    let mid = ((kept + end) / 2) as usize;
    bytes[mid..end as usize].fill(0);
    fs::write(&path, &bytes)?;
    assert!(Database::open_strict(&path).is_err());
    let db = Database::open(&path)?;
    let r = db.recovery().cloned().expect("torn frame quarantined");
    assert_eq!(r.offset, kept);
    assert_eq!(db.latest_id(), 1);
    assert!(db.current().get(2).is_none());
    assert_eq!(db.journal_bytes()?, kept);
    // The journal keeps working after the repair.
    let mut t = db.begin();
    t.put(3, b"after".to_vec());
    db.commit(t)?;
    drop(db);
    let db = Database::open(&path)?;
    assert!(db.recovery().is_none());
    assert_eq!(db.current().get(3).unwrap().as_ref(), b"after");
    Ok(())
}

#[test]
fn lost_unsynced_index_pages_never_produce_wrong_reads() -> io::Result<()> {
    // With deferred index syncing, a crash can lose any subset of recent index
    // pages, including earlier pages while later ones survive. Simulate that
    // by zeroing page ranges, then check every read against the journal.
    let dir = Dir::new("index-loss");
    let (path, pages) = (dir.0.join("db"), dir.0.join("pages"));
    {
        let db = Database::open_indexed(&path, &pages)?;
        for i in 0..60u64 {
            let mut t = db.begin();
            t.put(
                i % 17,
                vec![(i % 251) as u8; 300 + (i as usize * 97) % 9000],
            );
            t.put(1000 + i, i.to_le_bytes().to_vec());
            db.commit(t)?;
        }
    }
    let original = fs::read(&pages)?;
    let page = 4096usize;
    let count = original.len() / page;
    for (from, to) in [
        (count / 2, count / 2 + 3),
        (count - 6, count - 3),
        (1, 4),
        (count / 3, count),
    ] {
        let mut damaged = original.clone();
        damaged[from * page..to * page].fill(0);
        fs::write(&pages, &damaged)?;
        let db = Database::open_indexed(&path, &pages)?;
        for id in [1, 20, 45, db.latest_id()] {
            let snap = db.snapshot(id).unwrap();
            for k in (0..17).chain(1000..1060) {
                let want = snap.get(k).map(|v| v.to_vec());
                assert_eq!(
                    db.read_at(id, k)?,
                    want,
                    "pages {from}..{to}, version {id}, key {k}"
                );
            }
        }
    }
    Ok(())
}
