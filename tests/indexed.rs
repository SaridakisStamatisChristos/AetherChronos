use aetherchronos::Database;
#[test]
fn indexed_history() {
    let p = std::env::temp_dir().join(format!(
        "chronos-indexed-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("pages");
    {
        let d = Database::open_indexed(&p, &q).unwrap();
        let mut t = d.begin();
        t.put(1, b"a".to_vec());
        let a = d.commit(t).unwrap();
        d.create_branch("b", a).unwrap();
        let mut t = d.begin_branch("b").unwrap();
        t.put(1, b"b".to_vec());
        let b = d.commit(t).unwrap();
        assert_eq!(d.disk_get(a, 1).unwrap(), Some(b"a".to_vec()));
        assert_eq!(d.disk_get(b, 1).unwrap(), Some(b"b".to_vec()));
    }
    let before = std::fs::metadata(&q).unwrap().len();
    {
        let d = Database::open_indexed(&p, &q).unwrap();
        assert_eq!(d.disk_get(1, 1).unwrap(), Some(b"a".to_vec()));
        assert_eq!(d.disk_get(2, 1).unwrap(), Some(b"b".to_vec()));
    }
    assert_eq!(std::fs::metadata(&q).unwrap().len(), before);
    std::fs::remove_file(p).unwrap();
    std::fs::remove_file(q).unwrap();
}
