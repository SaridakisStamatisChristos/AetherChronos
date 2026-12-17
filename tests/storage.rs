use aetherchronos::Database;
use std::{
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
                "chronos-{}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
#[test]
fn history_and_reopen() {
    let p = Temp::new();
    {
        let d = Database::open(&p.0).unwrap();
        for i in 1..=100 {
            let mut t = d.begin();
            t.put(1, vec![i]);
            assert_eq!(d.commit(t).unwrap(), i as u64);
        }
        assert_eq!(&*d.snapshot(42).unwrap().get(1).unwrap(), &[42]);
    }
    let d = Database::open(&p.0).unwrap();
    assert_eq!(&*d.snapshot(42).unwrap().get(1).unwrap(), &[42]);
    assert_eq!(&*d.current().get(1).unwrap(), &[100]);
}
#[test]
fn conflicts_and_disjoint_writes() {
    let p = Temp::new();
    let d = Database::open(&p.0).unwrap();
    let (mut a, mut b, mut c) = (d.begin(), d.begin(), d.begin());
    a.put(1, vec![1]);
    b.put(1, vec![2]);
    c.put(2, vec![3]);
    d.commit(a).unwrap();
    assert!(d.commit(b).is_err());
    d.commit(c).unwrap();
    assert_eq!(&*d.current().get(2).unwrap(), &[3]);
}
#[test]
fn concurrent_writers() {
    let p = Temp::new();
    let d = Database::open(&p.0).unwrap();
    std::thread::scope(|s| {
        for i in 0..8 {
            let d = &d;
            s.spawn(move || {
                let mut t = d.begin();
                t.put(i, vec![i as u8]);
                d.commit(t).unwrap();
            });
        }
    });
    for i in 0..8 {
        assert_eq!(&*d.current().get(i).unwrap(), &[i as u8]);
    }
}
#[test]
fn torn_tail() {
    let p = Temp::new();
    {
        let d = Database::open(&p.0).unwrap();
        let mut t = d.begin();
        t.put(1, vec![7]);
        d.commit(t).unwrap();
        // Drop the reserved free space: frames end at the end of the file.
        let len = d.journal_bytes().unwrap();
        drop(d);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&p.0)
            .unwrap()
            .set_len(len)
            .unwrap();
    }
    let len = std::fs::metadata(&p.0).unwrap().len();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&p.0)
        .unwrap()
        .write_all(&[1, 2, 3])
        .unwrap();
    let d = Database::open(&p.0).unwrap();
    assert_eq!(d.current().id, 1);
    assert_eq!(std::fs::metadata(&p.0).unwrap().len(), len);
}
#[test]
fn checksum_rejects_corruption() {
    let p = Temp::new();
    {
        let d = Database::open(&p.0).unwrap();
        let mut t = d.begin();
        t.put(1, vec![7]);
        d.commit(t).unwrap();
        // Drop the reserved free space: frames end at the end of the file.
        let len = d.journal_bytes().unwrap();
        drop(d);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&p.0)
            .unwrap()
            .set_len(len)
            .unwrap();
    }
    let mut b = std::fs::read(&p.0).unwrap();
    *b.last_mut().unwrap() ^= 1;
    std::fs::write(&p.0, &b).unwrap();
    // Strict opening rejects the checksum failure and changes nothing.
    assert!(Database::open_strict(&p.0).is_err());
    assert_eq!(std::fs::read(&p.0).unwrap(), b);
    // Default opening quarantines the unverifiable final frame.
    let d = Database::open(&p.0).unwrap();
    let r = d.recovery().cloned().unwrap();
    assert_eq!(d.latest_id(), 0);
    assert_eq!(std::fs::read(&r.quarantine).unwrap(), b[8..]);
    drop(d);
    std::fs::remove_file(r.quarantine).unwrap();
}
#[test]
fn randomized_reference() {
    let p = Temp::new();
    let d = Database::open(&p.0).unwrap();
    let mut model = std::collections::BTreeMap::new();
    let mut seed = 42u64;
    for i in 0..200 {
        let mut t = d.begin();
        for _ in 0..20 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let k = (seed >> 32) % 100;
            let v = vec![i as u8];
            t.put(k, v.clone());
            model.insert(k, v);
        }
        d.commit(t).unwrap();
        let s = d.current();
        for (k, v) in &model {
            assert_eq!(&*s.get(*k).unwrap(), v.as_slice());
        }
    }
}
