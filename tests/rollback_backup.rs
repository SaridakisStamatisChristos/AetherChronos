use aetherchronos::Database;
#[test]
fn rollback_and_restore() {
    let p = std::env::temp_dir().join(format!(
        "chronos-restore-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("backup");
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(1, vec![1]);
        d.commit(t).unwrap();
        let mut t = d.begin();
        t.put(1, vec![2]);
        t.rollback();
        assert_eq!(d.current().get(1).unwrap().as_ref(), &[1]);
        d.create_branch("side", 1).unwrap();
        let mut t = d.begin_branch("side").unwrap();
        t.put(2, vec![3]);
        d.commit(t).unwrap();
        let mut f = std::fs::File::create(&q).unwrap();
        d.backup_journal(&mut f).unwrap();
        f.sync_all().unwrap();
    }
    {
        let d = Database::open(&q).unwrap();
        assert_eq!(d.latest_id(), 2);
        assert!(d.current().get(2).is_none());
        assert_eq!(
            d.branch_snapshot("side").unwrap().get(2).unwrap().as_ref(),
            &[3]
        );
    }
    for x in [p, q] {
        std::fs::remove_file(x).unwrap();
    }
}
