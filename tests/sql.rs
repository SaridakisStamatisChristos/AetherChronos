use aetherchronos::{
    relational::Value,
    sql::{ResultSet, Sql},
    Database,
};
struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
                "chronos-sql-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
fn row(s: &mut Sql<'_>, q: &str, name: &str) {
    match s.execute(q).unwrap() {
        ResultSet::Row(Some(v)) => assert_eq!(v, vec![Value::Int(1), Value::Text(name.into())]),
        x => panic!("unexpected {x:?}"),
    }
}
#[test]
fn sql_lifecycle() {
    let p = Temp::new();
    {
        let d = Database::open(&p.0).unwrap();
        assert!(Database::open(&p.0).is_err());
        let mut s = Sql::new(&d);
        s.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT);")
            .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'Alice');").unwrap();
        assert!(s
            .execute("INSERT INTO users VALUES (1, 'duplicate')")
            .is_err());
        assert!(s.execute("INSERT INTO users VALUES (2, 123)").is_err());
        s.execute("UPDATE users SET name = 'Bob' WHERE id = 1")
            .unwrap();
        row(&mut s, "SELECT * FROM users WHERE id = 1", "Bob");
        row(
            &mut s,
            "SELECT * FROM users AS OF TRANSACTION 2 WHERE id = 1",
            "Alice",
        );
        s.execute("CREATE BRANCH experiment FROM TRANSACTION 2")
            .unwrap();
        s.execute("CHECKOUT experiment").unwrap();
        s.execute("UPDATE users SET name = 'Charlie' WHERE id = 1")
            .unwrap();
        row(&mut s, "SELECT * FROM users WHERE id = 1", "Charlie");
        s.execute("CHECKOUT main").unwrap();
        assert!(s.execute("MERGE experiment").is_err());
        row(&mut s, "SELECT * FROM users WHERE id = 1", "Bob");
    }
    let d = Database::open(&p.0).unwrap();
    let mut s = Sql::new(&d);
    row(&mut s, "SELECT * FROM users WHERE id = 1", "Bob");
    s.execute("CHECKOUT experiment").unwrap();
    row(&mut s, "SELECT * FROM users WHERE id = 1", "Charlie");
}
