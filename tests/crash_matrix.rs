use aetherchronos::Database;
#[test]
fn every_torn_boundary() {
    let p = std::env::temp_dir().join(format!(
        "chronos-crash-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("copy");
    let start;
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(1, vec![1]);
        d.commit(t).unwrap();
        start = std::fs::metadata(&p).unwrap().len() as usize;
        let mut t = d.begin();
        t.put(1, vec![2; 128]);
        t.put(2, vec![3; 64]);
        d.commit(t).unwrap();
    }
    let bytes = std::fs::read(&p).unwrap();
    for end in start..=bytes.len() {
        std::fs::write(&q, &bytes[..end]).unwrap();
        let d = Database::open(&q).unwrap();
        if end == bytes.len() {
            assert_eq!(d.latest_id(), 2);
            assert_eq!(d.current().get(2).unwrap().len(), 64);
        } else {
            assert_eq!(d.latest_id(), 1);
            assert_eq!(d.current().get(1).unwrap().as_ref(), &[1]);
            assert!(d.current().get(2).is_none());
        }
        drop(d);
    }
    for x in [p, q] {
        std::fs::remove_file(x).unwrap();
    }
}
