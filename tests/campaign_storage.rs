use aetherchronos::{Database, Resolution};
#[test]
fn compact_and_recover() {
    let dir = std::env::temp_dir().join(format!(
        "chronos-storage-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let p = dir.join("db");
    let idx = dir.join("index");
    let compact = dir.join("compact");
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        t.put(9, vec![42]);
        d.commit(t).unwrap();
        d.create_branch("other", 1).unwrap();
        let mut t = d.begin_branch("other").unwrap();
        t.put(10, vec![43]);
        d.commit(t).unwrap();
        d.merge("other", "main", Resolution::Reject).unwrap();
        d.rebuild_index_to(&idx).unwrap();
        d.compact_journal_to(&compact).unwrap();
        assert!(d.compact_journal_to(&compact).is_err());
        let copy = Database::open_managed(&compact).unwrap();
        assert!(!copy.index_enabled());
        assert_eq!(copy.branches(), d.branches());
        for i in 0..=d.latest_id() {
            assert_eq!(
                copy.snapshot(i).unwrap().range(0, u64::MAX),
                d.snapshot(i).unwrap().range(0, u64::MAX)
            );
        }
        assert!(copy.journal_bytes().unwrap() < d.journal_bytes().unwrap());
    }
    let mut bytes = std::fs::read(&idx).unwrap();
    bytes[0] ^= 255;
    std::fs::write(&idx, &bytes).unwrap();
    {
        let d = Database::open_managed(&p).unwrap();
        assert!(d.index_enabled());
        assert_eq!(d.disk_get(1, 9).unwrap(), Some(vec![42]));
    }
    assert_eq!(std::fs::read(&idx).unwrap(), bytes);
    {
        let d = Database::open_managed(&p).unwrap();
        assert_eq!(d.disk_get(3, 10).unwrap(), Some(vec![43]));
    }
    std::fs::remove_dir_all(dir).unwrap();
}
