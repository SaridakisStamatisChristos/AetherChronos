use aetherchronos::Database;
#[test]
fn compact_and_recover() {
    let p = std::env::temp_dir().join(format!(
        "chronos-compact-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("pages");
    let c = p.with_extension("compact");
    {
        let d = Database::open_indexed(&p, &q).unwrap();
        for i in 1..=12u64 {
            let mut t = d.begin();
            t.put(1, i.to_le_bytes().to_vec());
            d.commit(t).unwrap();
        }
        d.create_branch("old", 3).unwrap();
        let mut t = d.begin_branch("old").unwrap();
        t.put(2, b"branch".to_vec());
        d.commit(t).unwrap();
        d.compact_index_to(&c).unwrap();
        assert!(d.compact_index_to(&c).is_err());
    }
    {
        let d = Database::open_indexed(&p, &c).unwrap();
        for i in 1..=12u64 {
            assert_eq!(d.disk_get(i, 1).unwrap(), Some(i.to_le_bytes().to_vec()));
        }
        assert_eq!(d.disk_get(13, 2).unwrap(), Some(b"branch".to_vec()));
        assert_eq!(
            d.disk_get(13, 1).unwrap(),
            Some(3u64.to_le_bytes().to_vec())
        );
    }
    let f = std::fs::OpenOptions::new().write(true).open(&c).unwrap();
    let n = f.metadata().unwrap().len();
    f.set_len(n - 4096).unwrap();
    drop(f);
    {
        let d = Database::open_indexed(&p, &c).unwrap();
        assert_eq!(d.disk_get(13, 2).unwrap(), Some(b"branch".to_vec()));
    }
    for x in [p, q, c] {
        std::fs::remove_file(x).unwrap();
    }
}
