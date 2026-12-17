use aetherchronos::Database;
#[test]
fn recover_index_at_page_and_partial_page_boundaries() {
    let p = std::env::temp_dir().join(format!(
        "chronos-index-crash-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let index = p.with_extension("pages");
    let copy = p.with_extension("copy");
    let before;
    {
        let db = Database::open_indexed(&p, &index).unwrap();
        let mut t = db.begin();
        t.put(1, vec![1; 8192]);
        db.commit(t).unwrap();
        before = std::fs::metadata(&index).unwrap().len() as usize;
        let mut t = db.begin();
        t.put(1, vec![2; 8192]);
        t.put(2, b"new".to_vec());
        db.commit(t).unwrap();
    }
    let bytes = std::fs::read(&index).unwrap();
    let mut cuts = vec![before, bytes.len()];
    for offset in (before..bytes.len()).step_by(4096) {
        for delta in [0, 1, 7, 15, 16, 2048, 4095] {
            if offset + delta < bytes.len() {
                cuts.push(offset + delta);
            }
        }
    }
    cuts.sort_unstable();
    cuts.dedup();
    for end in cuts {
        std::fs::write(&copy, &bytes[..end]).unwrap();
        {
            let db = Database::open_indexed(&p, &copy).unwrap();
            assert_eq!(db.disk_get(1, 1).unwrap(), Some(vec![1; 8192]));
            assert_eq!(db.disk_get(2, 1).unwrap(), Some(vec![2; 8192]));
            assert_eq!(db.disk_get(2, 2).unwrap(), Some(b"new".to_vec()));
            assert_eq!(db.disk_get(1, 2).unwrap(), None);
            db.verify_replay().unwrap();
        }
        let repaired = std::fs::metadata(&copy).unwrap().len();
        {
            let db = Database::open_indexed(&p, &copy).unwrap();
            assert_eq!(db.disk_get(2, 2).unwrap(), Some(b"new".to_vec()));
        }
        assert_eq!(std::fs::metadata(&copy).unwrap().len(), repaired);
    }
    for path in [p, index, copy] {
        std::fs::remove_file(path).unwrap();
    }
}
