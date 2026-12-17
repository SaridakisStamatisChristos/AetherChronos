use aetherchronos::{
    temporal::{self, Assertion},
    Database, Resolution,
};
#[test]
fn branch_append_merge_crash_boundaries() {
    let p = std::env::temp_dir().join(format!(
        "chronos-branch-crash-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("copy");
    let mut boundaries = Vec::new();
    {
        let db = Database::open(&p).unwrap();
        let mut t = db.begin();
        t.put(1, b"base".to_vec());
        temporal::assert_valid(
            &mut t,
            7,
            Assertion {
                from: 0,
                until: 10,
                value: Some(b"old".to_vec()),
            },
        )
        .unwrap();
        db.commit(t).unwrap();
        boundaries.push(std::fs::metadata(&p).unwrap().len() as usize);
        db.create_branch("b", 1).unwrap();
        boundaries.push(std::fs::metadata(&p).unwrap().len() as usize);
        let mut t = db.begin_branch("b").unwrap();
        t.put(2, b"branch".to_vec());
        temporal::assert_valid(
            &mut t,
            7,
            Assertion {
                from: 2,
                until: 4,
                value: Some(b"new".to_vec()),
            },
        )
        .unwrap();
        db.commit(t).unwrap();
        boundaries.push(std::fs::metadata(&p).unwrap().len() as usize);
        db.merge("b", "main", Resolution::Reject).unwrap();
        boundaries.push(std::fs::metadata(&p).unwrap().len() as usize);
    }
    let bytes = std::fs::read(&p).unwrap();
    for end in boundaries[0]..=bytes.len() {
        std::fs::write(&q, &bytes[..end]).unwrap();
        let db = Database::open(&q).unwrap();
        let stage = boundaries.iter().rposition(|&n| n <= end).unwrap();
        assert_eq!(
            db.latest_id(),
            match stage {
                0 | 1 => 1,
                2 => 2,
                _ => 3,
            }
        );
        assert_eq!(db.branch_snapshot("b").is_some(), stage >= 1);
        assert_eq!(db.current().get(2).is_some(), stage >= 3);
        if stage >= 1 {
            let b = db.branch_snapshot("b").unwrap();
            assert_eq!(b.get(2).is_some(), stage >= 2);
            assert_eq!(
                temporal::valid_at(&b, 7, 3).unwrap(),
                Some(if stage >= 2 {
                    b"new".to_vec()
                } else {
                    b"old".to_vec()
                })
            );
        }
        db.verify_replay().unwrap();
        let mut tx = db.begin();
        tx.put(99, b"recovered".to_vec());
        db.commit(tx).unwrap();
        drop(db);
        let db = Database::open(&q).unwrap();
        assert_eq!(db.current().get(99).unwrap().as_ref(), b"recovered");
        drop(db);
    }
    std::fs::remove_file(p).unwrap();
    std::fs::remove_file(q).unwrap();
}
