use aetherchronos::{Database, Resolution};
#[test]
fn branch_merge_reopen() {
    let p = std::env::temp_dir().join(format!(
        "chronos-branch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let d = Database::open(&p).unwrap();
    let mut t = d.begin();
    t.put(1, vec![1]);
    let base = d.commit(t).unwrap();
    d.create_branch("experiment", base).unwrap();
    let mut t = d.begin_branch("experiment").unwrap();
    t.put(1, vec![2]);
    t.put(2, vec![3]);
    d.commit(t).unwrap();
    let mut t = d.begin();
    t.put(1, vec![4]);
    d.commit(t).unwrap();
    assert!(d.merge("experiment", "main", Resolution::Reject).is_err());
    assert!(d.current().get(2).is_none());
    let id = d.merge("experiment", "main", Resolution::Theirs).unwrap();
    assert_eq!(&*d.current().get(1).unwrap(), &[2]);
    assert_eq!(d.diff(base, id).unwrap().len(), 2);
    drop(d);
    let d = Database::open(&p).unwrap();
    assert_eq!(d.current().id, id);
    assert_eq!(
        &*d.branch_snapshot("experiment").unwrap().get(2).unwrap(),
        &[3]
    );
    drop(d);
    std::fs::remove_file(p).unwrap();
}
