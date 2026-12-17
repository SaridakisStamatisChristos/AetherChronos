use aetherchronos::{
    sql::{ResultSet, Sql},
    Database,
};
#[test]
fn bitemporal() {
    let p = std::env::temp_dir().join(format!(
        "chronos-bitemporal-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut s = Sql::new(&d);
        s.execute("ASSERT VALID 7 FROM 0 UNTIL 100 'old'").unwrap();
        s.execute("ASSERT VALID 7 FROM 20 UNTIL 40 'new'").unwrap();
        assert!(
            matches!(s.execute("SELECT VALID 7 AT 30").unwrap(),ResultSet::Temporal(Some(v)) if v==b"new")
        );
        assert!(
            matches!(s.execute("SELECT VALID 7 AT 30 AS OF TRANSACTION 1").unwrap(),ResultSet::Temporal(Some(v)) if v==b"old")
        );
        s.execute("ASSERT VALID 7 FROM 25 UNTIL 35 NULL").unwrap();
        assert!(matches!(
            s.execute("SELECT VALID 7 AT 30").unwrap(),
            ResultSet::Temporal(None)
        ));
        assert!(
            matches!(s.execute("SELECT TEMPORAL HISTORY 7 FROM 0 UNTIL 3").unwrap(),ResultSet::TemporalHistory(v) if v.len()==3)
        );
        assert!(s.execute("ASSERT VALID 7 FROM 10 UNTIL 10 'bad'").is_err());
    }
    std::fs::remove_file(p).unwrap();
}
