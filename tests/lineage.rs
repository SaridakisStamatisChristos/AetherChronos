use aetherchronos::{
    query::{Output, Session},
    Database,
};
#[test]
fn history_is_branch_local() {
    let p = std::env::temp_dir().join(format!(
        "chronos-lineage-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut s = Session::new(&d);
        s.execute("PUT 1 'base'").unwrap();
        s.execute("CREATE BRANCH side FROM TRANSACTION 1").unwrap();
        s.execute("PUT 1 'main'").unwrap();
        s.execute("CHECKOUT side").unwrap();
        s.execute("PUT 1 'side'").unwrap();
        assert_eq!(
            s.execute("SELECT HISTORY 1").unwrap(),
            Output::History(vec![
                (1, Some(b"base".to_vec())),
                (3, Some(b"side".to_vec()))
            ])
        );
    }
    std::fs::remove_file(p).unwrap();
}
