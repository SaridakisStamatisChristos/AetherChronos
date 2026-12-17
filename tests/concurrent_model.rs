use aetherchronos::Database;
#[test]
fn concurrent_model() {
    let p = std::env::temp_dir().join(format!(
        "chronos-concurrent-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(0, vec![0]);
        d.commit(t).unwrap();
        let barrier = std::sync::Barrier::new(8);
        let successes = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|s| {
            for i in 0..8u64 {
                let d = &d;
                let b = &barrier;
                let successes = &successes;
                s.spawn(move || {
                    let mut t = d.begin();
                    t.put(0, vec![i as u8 + 1]);
                    b.wait();
                    if d.commit(t).is_ok() {
                        successes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    for j in 0..100 {
                        let mut t = d.begin();
                        t.put(1 + i * 100 + j, vec![i as u8]);
                        d.commit(t).unwrap();
                        assert_eq!(d.snapshot(1).unwrap().get(0).unwrap().as_ref(), &[0]);
                    }
                });
            }
        });
        assert_eq!(successes.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(d.latest_id(), 802);
        d.verify().unwrap();
    }
    let d = Database::open(&p).unwrap();
    assert_eq!(d.current().range(1, 800).len(), 800);
    drop(d);
    std::fs::remove_file(p).unwrap();
}
