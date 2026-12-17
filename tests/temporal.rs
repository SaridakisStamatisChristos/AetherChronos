use aetherchronos::{temporal::*, Database};
#[test]
fn retroactive() {
    let p = std::env::temp_dir().join(format!(
        "chronos-temporal-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let d = Database::open(&p).unwrap();
    let mut t = d.begin();
    assert_valid(
        &mut t,
        1,
        Assertion {
            from: 0,
            until: 100,
            value: Some(vec![1]),
        },
    )
    .unwrap();
    d.commit(t).unwrap();
    let mut t = d.begin();
    assert_valid(
        &mut t,
        1,
        Assertion {
            from: 20,
            until: 40,
            value: Some(vec![2]),
        },
    )
    .unwrap();
    d.commit(t).unwrap();
    assert_eq!(
        valid_at(&d.snapshot(1).unwrap(), 1, 30).unwrap(),
        Some(vec![1])
    );
    assert_eq!(valid_at(&d.current(), 1, 30).unwrap(), Some(vec![2]));
    assert_eq!(valid_at(&d.current(), 1, 40).unwrap(), Some(vec![1]));
    let mut t = d.begin();
    assert_valid(
        &mut t,
        1,
        Assertion {
            from: 25,
            until: 35,
            value: None,
        },
    )
    .unwrap();
    d.commit(t).unwrap();
    assert_eq!(valid_at(&d.current(), 1, 30).unwrap(), None);
    assert_eq!(history(&d, 1, 0, 3).unwrap().len(), 3);
    drop(d);
    let d = Database::open(&p).unwrap();
    assert_eq!(valid_at(&d.current(), 1, 30).unwrap(), None);
    drop(d);
    std::fs::remove_file(p).unwrap();
}
