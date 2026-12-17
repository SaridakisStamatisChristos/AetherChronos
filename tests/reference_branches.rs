use aetherchronos::{Database, Resolution};
use std::collections::BTreeMap;
#[test]
fn reference() {
    let p = std::env::temp_dir().join(format!(
        "chronos-model-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut model = BTreeMap::new();
    let mut rng = 7u64;
    let mut next = || {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        rng
    };
    {
        let d = Database::open(&p).unwrap();
        for round in 0..40 {
            let base = d.current();
            let branch = format!("b{round}");
            d.create_branch(&branch, base.id).unwrap();
            let mut a = d.begin();
            let mut b = d.begin_branch(&branch).unwrap();
            let mut expected = model.clone();
            for _ in 0..30 {
                let k = next() % 100;
                let v = next().to_le_bytes().to_vec();
                a.put(k, v.clone());
                expected.insert(k, v);
            }
            for _ in 0..30 {
                let k = 100 + next() % 100;
                let v = next().to_le_bytes().to_vec();
                b.put(k, v.clone());
                expected.insert(k, v);
            }
            d.commit(a).unwrap();
            d.commit(b).unwrap();
            let id = d.merge(&branch, "main", Resolution::Reject).unwrap();
            let snap = d.snapshot(id).unwrap();
            for k in 0..200 {
                assert_eq!(snap.get(k).as_deref(), expected.get(&k).map(Vec::as_slice));
            }
            let actual = d.diff(base.id, id).unwrap();
            let count = expected
                .iter()
                .filter(|(k, v)| model.get(k) != Some(*v))
                .count();
            assert_eq!(actual.len(), count);
            model = expected;
        }
    }
    {
        let d = Database::open(&p).unwrap();
        for (k, v) in model {
            assert_eq!(d.current().get(k).as_deref(), Some(v.as_slice()));
        }
    }
    std::fs::remove_file(p).unwrap();
}
