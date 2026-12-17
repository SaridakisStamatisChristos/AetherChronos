use aetherchronos::{
    temporal::{self, Assertion},
    Database,
};
#[test]
fn intervals() {
    let p = std::env::temp_dir().join(format!(
        "chronos-interval-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let d = Database::open(&p).unwrap();
        let mut t = d.begin();
        for i in 0..100i64 {
            let from = (i * 17) % 90;
            temporal::assert_valid(
                &mut t,
                7,
                Assertion {
                    from,
                    until: from + 10,
                    value: if i % 3 == 0 {
                        None
                    } else {
                        Some(vec![i as u8])
                    },
                },
            )
            .unwrap();
        }
        d.commit(t).unwrap();
        let s = d.current();
        let a = temporal::effective_intervals(&s, 7, 0, 100).unwrap();
        for i in 0..100 {
            assert_eq!(
                a.iter()
                    .find(|x| x.from <= i && i < x.until)
                    .and_then(|x| x.value.clone()),
                temporal::valid_at(&s, 7, i).unwrap()
            );
        }
        assert!(a.windows(2).all(|x| x[0].until <= x[1].from));
    }
    std::fs::remove_file(p).unwrap();
}
