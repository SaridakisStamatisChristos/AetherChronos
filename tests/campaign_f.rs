use aetherchronos::{Database, Resolution};
use std::{collections::BTreeMap, fs, io, path::PathBuf, sync::Barrier};

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "chronos-f-{name}-{}-{}",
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

type Model = BTreeMap<u64, Vec<u8>>;

fn check(db: &Database, id: u64, model: &Model) -> io::Result<()> {
    let rows = db.snapshot(id).unwrap().range(0, u64::MAX);
    assert_eq!(rows.len(), model.len());
    for ((k, v), (&key, value)) in rows.iter().zip(model) {
        assert_eq!(*k, key);
        assert_eq!(v.as_ref(), value.as_slice());
        assert_eq!(db.disk_get(id, key)?.as_ref(), Some(value));
    }
    assert_eq!(db.disk_get(id, 99)?, None);
    Ok(())
}

#[test]
fn differential_forks_conflicts_and_replay() -> io::Result<()> {
    let dir = Dir::new("forks");
    let journal = dir.0.join("db");
    let index = dir.0.join("index");
    let db = Database::open_indexed(&journal, &index)?;
    let mut seed = 0xace5_d00d_u64;
    let mut random = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed >> 32
    };
    let mut versions = vec![(0, Model::new())];
    let mut main = Model::new();
    for round in 0..24u8 {
        let name = format!("side{round}");
        let base = main.clone();
        db.create_branch(&name, db.latest_id())?;
        let mut side = base.clone();
        let shared = random() % 16;
        for (lane, branch, map) in [(0u8, "main", &mut main), (1, name.as_str(), &mut side)] {
            let mut tx = db.begin_branch(branch)?;
            for i in 0..6 {
                let key = if i == 0 { shared } else { random() % 16 };
                let size = [2, 7, 8, 255, 4097][random() as usize % 5];
                let mut value = vec![round; size];
                value[0] = lane;
                tx.put(key, value.clone());
                map.insert(key, value);
            }
            versions.push((db.commit(tx)?, (*map).clone()));
        }
        let before = db.journal_bytes()?;
        assert!(db.merge(&name, "main", Resolution::Reject).is_err());
        assert_eq!(before, db.journal_bytes()?);
        let theirs = random() & 1 == 1;
        for (&key, value) in &side {
            if base.get(&key) != Some(value) && (theirs || main.get(&key) == base.get(&key)) {
                main.insert(key, value.clone());
            }
        }
        let id = db.merge(
            &name,
            "main",
            if theirs {
                Resolution::Theirs
            } else {
                Resolution::Ours
            },
        )?;
        check(&db, id, &main)?;
        versions.push((id, main.clone()));
    }
    drop(db);
    let db = Database::open_indexed(journal, index)?;
    db.verify_replay()?;
    for (id, model) in versions {
        check(&db, id, &model)?;
    }
    Ok(())
}

#[test]
fn readers_pin_versions_while_writers_publish() -> io::Result<()> {
    let dir = Dir::new("race");
    let db = Database::open_indexed(dir.0.join("db"), dir.0.join("index"))?;
    let barrier = Barrier::new(6);
    std::thread::scope(|scope| {
        for lane in 0..6u64 {
            let (db, barrier) = (&db, &barrier);
            scope.spawn(move || {
                barrier.wait();
                for i in 0..32u64 {
                    if lane < 2 {
                        let mut tx = db.begin();
                        let k = lane * 100 + i;
                        tx.put(k, k.to_le_bytes().to_vec());
                        db.commit(tx).unwrap();
                    } else {
                        let id = db.latest_id();
                        let snap = db.snapshot(id).unwrap();
                        let rows = snap.range(0, 200);
                        assert_eq!(rows.len() as u64, id);
                        for (k, v) in rows {
                            assert_eq!(v.as_ref(), &k.to_le_bytes());
                            assert_eq!(db.disk_get(id, k).unwrap().unwrap(), k.to_le_bytes());
                        }
                    }
                }
            });
        }
    });
    assert_eq!(db.latest_id(), 64);
    db.verify_replay()
}

// CHRONOS3 tag-4 frames encoded independently using the 7177f2b format and IEEE CRC32.
const FIRST: &[u8] = &[
    37, 0, 0, 0, 64, 131, 215, 150, 4, 4, 109, 97, 105, 110, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1, 2, 3,
];
const SECOND: &[u8] = &[
    37, 0, 0, 0, 50, 203, 208, 161, 4, 4, 109, 97, 105, 110, 1, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 4, 5, 6,
];

#[test]
fn legacy_journal_rebuild_and_every_last_frame_cut() -> io::Result<()> {
    let dir = Dir::new("cut");
    let path = dir.0.join("db");
    let prefix = [b"CHRONOS3".as_slice(), FIRST].concat();
    for cut in 0..=SECOND.len() {
        fs::write(&path, [prefix.as_slice(), &SECOND[..cut]].concat())?;
        let db = Database::open(&path)?;
        let complete = cut == SECOND.len();
        assert_eq!(db.latest_id(), if complete { 2 } else { 1 });
        assert_eq!(
            db.journal_bytes()?,
            (prefix.len() + if complete { cut } else { 0 }) as u64
        );
        assert_eq!(db.read_at(1, 7)?, Some(vec![1, 2, 3]));
    }
    let before = fs::read(&path)?;
    let db = Database::open(&path)?;
    db.rebuild_index_to(dir.0.join("new.pages"))?;
    drop(db);
    let db = Database::open_managed(&path)?;
    assert_eq!(db.disk_get(1, 7)?, Some(vec![1, 2, 3]));
    assert_eq!(db.disk_get(2, 7)?, Some(vec![4, 5, 6]));
    db.verify_replay()?;
    // Windows enforces the journal lock across handles in the same process.
    drop(db);
    assert!(fs::read(&path)?.starts_with(&before));
    Ok(())
}

#[test]
fn corrupt_final_frames_are_quarantined_never_silently_dropped() -> io::Result<()> {
    let dir = Dir::new("crc");
    let path = dir.0.join("db");
    for i in 4..SECOND.len() {
        let mut bad = SECOND.to_vec();
        bad[i] ^= 0x80;
        let bytes = [b"CHRONOS3".as_slice(), FIRST, &bad].concat();
        fs::write(&path, &bytes)?;
        // Strict opening refuses and leaves every byte in place.
        assert!(
            matches!(Database::open_strict(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(fs::read(&path)?, bytes);
        // Recovering opening keeps the valid prefix and preserves the rest.
        let db = Database::open(&path)?;
        let r = db.recovery().cloned().expect("recovery is reported");
        assert_eq!(r.offset, (8 + FIRST.len()) as u64);
        assert_eq!(r.bytes, bad.len() as u64);
        assert_eq!(fs::read(&r.quarantine)?, bad);
        drop(db);
        assert_eq!(fs::read(&path)?, [b"CHRONOS3".as_slice(), FIRST].concat());
        fs::remove_file(&r.quarantine)?;
    }
    Ok(())
}

#[test]
fn corrupt_frames_before_the_tail_always_fail() -> io::Result<()> {
    let dir = Dir::new("crc-mid");
    let path = dir.0.join("db");
    for i in 4..FIRST.len() {
        let mut bad = FIRST.to_vec();
        bad[i] ^= 0x80;
        let bytes = [b"CHRONOS3".as_slice(), &bad, SECOND].concat();
        fs::write(&path, &bytes)?;
        assert!(matches!(Database::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        assert_eq!(fs::read(&path)?, bytes);
    }
    Ok(())
}

#[test]
fn recover_incomplete_index_after_durable_commit() -> io::Result<()> {
    let dir = Dir::new("index-cut");
    let path = dir.0.join("db");
    let idx = dir.0.join("pages");
    let db = Database::open_indexed(&path, &idx)?;
    let mut tx = db.begin();
    tx.put(7, vec![1; 9000]);
    db.commit(tx)?;
    let start = fs::metadata(&idx)?.len() as usize;
    let mut tx = db.begin();
    tx.put(7, vec![2; 9000]);
    db.commit(tx)?;
    assert!(db.index_enabled());
    drop(db);
    let bytes = fs::read(&idx)?;
    let journal = fs::read(&path)?;
    assert!(bytes.len() > start);
    for cut in (start..bytes.len()).step_by(4096) {
        for end in [cut, cut + 1, cut + 4095] {
            fs::write(&idx, &bytes[..end])?;
            let db = Database::open_indexed(&path, &idx)?;
            assert_eq!(db.disk_get(1, 7)?, Some(vec![1; 9000]));
            assert_eq!(db.disk_get(2, 7)?, Some(vec![2; 9000]));
            drop(db);
            assert_eq!(fs::read(&path)?, journal);
        }
    }
    Ok(())
}
