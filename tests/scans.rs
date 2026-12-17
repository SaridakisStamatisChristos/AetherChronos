use aetherchronos::{
    relational::Value,
    sql::{ResultSet, Sql},
    Database,
};
#[test]
fn scans() {
    let p = std::env::temp_dir().join(format!(
        "chronos-scan-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut s = Sql::new(&d);
        s.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
            .unwrap();
        s.execute("INSERT INTO t VALUES (9, 'nine')").unwrap();
        s.execute("INSERT INTO t VALUES (2, 'two')").unwrap();
        assert!(
            matches!(s.execute("SELECT * FROM t").unwrap(),ResultSet::Rows(v) if v.len()==2&&v[0][0]==Value::Int(2))
        );
        assert!(
            matches!(s.execute("SELECT * FROM t AS OF TRANSACTION 2").unwrap(),ResultSet::Rows(v) if v.len()==1&&v[0][0]==Value::Int(9))
        );
    }
    std::fs::remove_file(p).unwrap();
}
