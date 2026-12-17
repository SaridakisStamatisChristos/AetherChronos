use aetherchronos::Database;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Barrier,
};
#[test]
fn concurrent_snapshot_and_conflict_stress() {
    let p = std::env::temp_dir().join(format!(
        "chronos-stress-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db = Database::open(&p).unwrap();
    let mut init = db.begin();
    init.put(0, 0u64.to_le_bytes().to_vec());
    db.commit(init).unwrap();
    let frozen = db.current();
    let barrier = Barrier::new(8);
    let done = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for worker in 0..6u64 {
            let db = &db;
            let barrier = &barrier;
            let done = &done;
            scope.spawn(move || {
                barrier.wait();
                for i in 1..=64u64 {
                    let key = 1 + worker * 2;
                    loop {
                        let mut tx = db.begin();
                        let old =
                            u64::from_le_bytes(tx.get(0).unwrap().as_ref().try_into().unwrap());
                        tx.put(0, (old + 1).to_le_bytes().to_vec());
                        tx.put(key, i.to_le_bytes().to_vec());
                        tx.put(key + 1, i.to_le_bytes().to_vec());
                        match db.commit(tx) {
                            Ok(_) => break,
                            Err(e) if e.to_string() == "write conflict" => std::thread::yield_now(),
                            Err(e) => panic!("{e}"),
                        }
                    }
                }
                done.fetch_add(1, Ordering::Release);
            });
        }
        for _ in 0..2 {
            let db = &db;
            let barrier = &barrier;
            let done = &done;
            let frozen = &frozen;
            scope.spawn(move || {
                barrier.wait();
                while done.load(Ordering::Acquire) < 6 {
                    let snap = db.current();
                    for worker in 0..6 {
                        let k = 1 + worker * 2;
                        assert_eq!(snap.get(k), snap.get(k + 1));
                    }
                    assert_eq!(frozen.get(0).unwrap().as_ref(), &0u64.to_le_bytes());
                    std::thread::yield_now();
                }
            });
        }
    });
    assert_eq!(db.latest_id(), 385);
    assert_eq!(db.current().get(0).unwrap().as_ref(), &384u64.to_le_bytes());
    for k in 1..=12 {
        assert_eq!(db.current().get(k).unwrap().as_ref(), &64u64.to_le_bytes());
    }
    db.verify().unwrap();
    db.verify_replay().unwrap();
    drop(db);
    let db = Database::open(&p).unwrap();
    assert_eq!(db.latest_id(), 385);
    assert_eq!(db.current().get(0).unwrap().as_ref(), &384u64.to_le_bytes());
    drop(db);
    std::fs::remove_file(p).unwrap();
}
