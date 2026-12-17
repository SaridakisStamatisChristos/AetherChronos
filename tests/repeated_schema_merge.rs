use aetherchronos::{
    relational::{self, Type, Value},
    Database, Resolution,
};
#[test]
fn repeated_remapped_merge() {
    let p = std::env::temp_dir().join(format!(
        "chronos-remap-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db = Database::open(&p).unwrap();
    db.create_branch("b", 0).unwrap();
    for (branch, name) in [("main", "a"), ("b", "b")] {
        let mut tx = db.begin_branch(branch).unwrap();
        relational::create_table(
            &mut tx,
            name,
            vec![("id".into(), Type::Int), ("v".into(), Type::Text)],
        )
        .unwrap();
        relational::insert(&mut tx, name, vec![Value::Int(1), Value::Text(name.into())]).unwrap();
        db.commit(tx).unwrap();
    }
    db.merge("b", "main", Resolution::Reject).unwrap();
    let mut tx = db.begin_branch("b").unwrap();
    relational::update(&mut tx, "b", 1, "v", Value::Text("next".into())).unwrap();
    db.commit(tx).unwrap();
    db.merge("b", "main", Resolution::Reject).unwrap();
    assert_eq!(
        relational::select(&db.current(), "b", 1).unwrap().unwrap()[1],
        Value::Text("next".into())
    );
    assert_eq!(
        relational::select(&db.current(), "a", 1).unwrap().unwrap()[1],
        Value::Text("a".into())
    );
    let mut tx = db.begin();
    relational::update(&mut tx, "b", 1, "v", Value::Text("ours".into())).unwrap();
    db.commit(tx).unwrap();
    let mut tx = db.begin_branch("b").unwrap();
    relational::update(&mut tx, "b", 1, "v", Value::Text("theirs".into())).unwrap();
    db.commit(tx).unwrap();
    assert!(db.merge("b", "main", Resolution::Reject).is_err());
    db.merge("b", "main", Resolution::Theirs).unwrap();
    drop(db);
    let db = Database::open(&p).unwrap();
    assert_eq!(
        relational::select(&db.current(), "b", 1).unwrap().unwrap()[1],
        Value::Text("theirs".into())
    );
    drop(db);
    std::fs::remove_file(p).unwrap();
}
