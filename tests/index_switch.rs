use aetherchronos::Database;
#[test]
fn switch() {
    let p = std::env::temp_dir().join(format!(
        "chronos-switch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let a = p.with_extension("a");
    let b = p.with_extension("b");
    {
        let d = Database::open_indexed(&p, &a).unwrap();
        let mut t = d.begin();
        t.put(1, vec![1]);
        d.commit(t).unwrap();
        d.compact_index_to(&b).unwrap();
        let mut t = d.begin();
        t.put(1, vec![2]);
        d.commit(t).unwrap();
        d.switch_index(&b).unwrap();
        assert_eq!(d.disk_get(1, 1).unwrap(), Some(vec![1]));
        assert_eq!(d.disk_get(2, 1).unwrap(), Some(vec![2]));
        let mut t = d.begin();
        t.put(2, vec![3]);
        d.commit(t).unwrap();
        assert_eq!(d.disk_get(3, 2).unwrap(), Some(vec![3]));
    }
    {
        let d = Database::open_indexed(&p, &b).unwrap();
        assert_eq!(d.disk_get(3, 2).unwrap(), Some(vec![3]));
    }
    for x in [p, a, b] {
        std::fs::remove_file(x).unwrap();
    }
}
