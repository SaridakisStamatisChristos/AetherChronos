use aetherchronos::{
    temporal::{self, Assertion},
    Database,
};
use std::time::Instant;
fn main() -> std::io::Result<()> {
    let p = std::env::args().nth(1).expect("fresh journal path");
    let n: u64 = std::env::args()
        .nth(2)
        .unwrap_or("1000".into())
        .parse()
        .expect("count");
    assert!(n > 0 && n <= 100000);
    let idx = format!("{p}.pages");
    drop(
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&p)?,
    );
    let db = Database::open_indexed(&p, &idx)?;
    let start = Instant::now();
    for i in 0..n {
        let mut tx = db.begin();
        temporal::assert_valid(
            &mut tx,
            7,
            Assertion {
                from: 0,
                until: 10,
                value: Some(i.to_le_bytes().to_vec()),
            },
        )?;
        db.commit(tx)?;
    }
    println!("assertions={n}");
    println!("append_seconds={}", start.elapsed().as_secs_f64());
    let logical = n * 29;
    println!("logical_assertion_bytes={logical}");
    let journal = db.journal_bytes()?;
    let pages = std::fs::metadata(&idx)?.len();
    println!("journal_bytes={journal}");
    println!("index_bytes={pages}");
    println!("journal_amplification={}", journal as f64 / logical as f64);
    println!(
        "total_amplification={}",
        (journal + pages) as f64 / logical as f64
    );
    let start = Instant::now();
    let mut seed = 42u64;
    for _ in 0..1000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = 1 + seed % n;
        let s = db.snapshot(id).unwrap();
        assert_eq!(
            temporal::valid_at(&s, 7, 5)?,
            Some((id - 1).to_le_bytes().to_vec())
        );
    }
    println!(
        "historical_1000_reads_seconds={}",
        start.elapsed().as_secs_f64()
    );
    drop(db);
    let start = Instant::now();
    let db = Database::open_indexed(&p, &idx)?;
    println!("reopen_seconds={}", start.elapsed().as_secs_f64());
    assert_eq!(
        temporal::valid_at(&db.current(), 7, 5)?,
        Some((n - 1).to_le_bytes().to_vec())
    );
    db.verify_replay()?;
    Ok(())
}
