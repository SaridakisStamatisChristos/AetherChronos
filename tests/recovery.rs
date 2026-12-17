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

/// Create a journal with three committed keys and return its length.
fn three_commits(path: &PathBuf) -> io::Result<u64> {
    let db = Database::open(path)?;
    for i in 0..3 {
        let mut t = db.begin();
        t.put(i, format!("value-{i}").into_bytes());
        db.commit(t)?;
    }
    drop(db);
    Ok(fs::metadata(path)?.len())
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
fn zero_filled_tail_is_recovered() -> io::Result<()> {
    for zeros in [1usize, 7, 8, 9, 4096, 70_000] {
        let dir = Dir::new("zeros");
        let path = dir.0.join("db");
        let len = three_commits(&path)?;
        fs::OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(&vec![0; zeros])?;
        let db = Database::open(&path)?;
        assert_intact(&db);
        let r = db.recovery().expect("tail was repaired");
        assert_eq!((r.offset, r.bytes), (len, zeros as u64));
        assert_eq!(fs::read(&r.quarantine)?, vec![0; zeros]);
        // The repaired journal accepts new commits and reopens cleanly.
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
    drop(t);
    // Simulate a lost sector: the frame has its full length but stale contents.
    let mut bytes = fs::read(&path)?;
    let end = bytes.len();
    bytes[end - 300..].fill(0xAA);
    fs::write(&path, &bytes)?;
    assert!(Database::open_strict(&path).is_err());
    t = Database::open(&path)?;
    assert_intact(&t);
    assert_eq!(t.recovery().unwrap().offset, len);
    assert!(t.current().get(5).is_none());
    Ok(())
}

#[test]
fn garbage_after_valid_frames_is_corruption() -> io::Result<()> {
    let dir = Dir::new("garbage");
    let path = dir.0.join("db");
    three_commits(&path)?;
    // A length field that is too large and is followed by non-zero bytes is not
    // a recognisable torn write, so the journal must not be truncated.
    let mut f = fs::OpenOptions::new().append(true).open(&path)?;
    f.write_all(&[0xff; 64])?;
    drop(f);
    let before = fs::read(&path)?;
    assert!(matches!(Database::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    assert_eq!(fs::read(&path)?, before);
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
