use aetherchronos::Database;
#[test]
fn managed() {
    let p = std::env::temp_dir().join(format!(
        "chronos-managed-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let a = p.with_extension("pages");
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(1, vec![42]);
        d.commit(t).unwrap();
        d.compact_index_to(&a).unwrap();
        d.select_index(&a).unwrap();
        assert!(d.index_enabled());
        assert_eq!(d.latest_id(), 1);
    }
    {
        let d = Database::open_managed(&p).unwrap();
        assert!(d.index_enabled());
        assert_eq!(d.disk_get(1, 1).unwrap(), Some(vec![42]));
        assert_eq!(d.latest_id(), 1);
    }
    for x in [p, a] {
        std::fs::remove_file(x).unwrap();
    }
}
