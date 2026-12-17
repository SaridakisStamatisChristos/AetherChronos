use aetherchronos::Database;
#[test]
fn transfer() {
    let p = std::env::temp_dir().join(format!(
        "chronos-transfer-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(7, b"abc".to_vec());
        let id = d.commit(t).unwrap();
        let mut b = Vec::new();
        d.export_snapshot(id, &mut b).unwrap();
        d.create_branch("import", 0).unwrap();
        let i = d.import_snapshot("import", b.as_slice()).unwrap();
        assert_eq!(d.read_at(i, 7).unwrap(), Some(b"abc".to_vec()));
        let n = b.len();
        b[n - 1] ^= 1;
        let before = d.latest_id();
        assert!(d.import_snapshot("import", b.as_slice()).is_err());
        assert_eq!(d.latest_id(), before);
    }
    std::fs::remove_file(p).unwrap();
}
