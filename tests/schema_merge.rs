use aetherchronos::{
    relational::Value,
    sql::{ResultSet, Sql},
    Database, Resolution,
};
#[test]
fn divergent() {
    let p = std::env::temp_dir().join(format!(
        "chronos-schema-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        d.create_branch("side", 0).unwrap();
        let mut s = Sql::new(&d);
        s.execute("CREATE TABLE a (id INT PRIMARY KEY, name TEXT)")
            .unwrap();
        s.execute("INSERT INTO a VALUES (1, 'a')").unwrap();
        s.execute("CHECKOUT side").unwrap();
        s.execute("CREATE TABLE b (id INT PRIMARY KEY, name TEXT)")
            .unwrap();
        s.execute("INSERT INTO b VALUES (1, 'b')").unwrap();
        d.merge("side", "main", Resolution::Reject).unwrap();
        s.execute("CHECKOUT main").unwrap();
        assert!(
            matches!(s.execute("SELECT * FROM a").unwrap(),ResultSet::Rows(v) if v[0][1]==Value::Text("a".into()))
        );
        assert!(
            matches!(s.execute("SELECT * FROM b").unwrap(),ResultSet::Rows(v) if v[0][1]==Value::Text("b".into()))
        );
    }
    std::fs::remove_file(p).unwrap();
}
