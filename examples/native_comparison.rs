use aetherchronos::Database;
use std::time::Instant;
fn main() -> std::io::Result<()> {
    let p = std::env::args().nth(1).unwrap();
    let n: u64 = std::env::args().nth(2).unwrap().parse().unwrap();
    assert!(n > 0);
    drop(
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&p)?,
    );
    let db = Database::open_indexed(&p, format!("{p}.pages"))?;
    let t = Instant::now();
    for base in (0..n).step_by(1000) {
        let mut tx = db.begin();
        for k in base..n.min(base + 1000) {
            tx.put(k, k.to_le_bytes().to_vec());
        }
        db.commit(tx)?;
    }
    println!("insert_seconds={}", t.elapsed().as_secs_f64());
    assert!(db.index_enabled());
    let id = db.latest_id();
    let mut seed = 42u64;
    let t = Instant::now();
    for _ in 0..100000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let k = seed % n;
        assert_eq!(db.disk_get(id, k)?, Some(k.to_le_bytes().to_vec()));
    }
    println!("lookup_seconds={}", t.elapsed().as_secs_f64());
    Ok(())
}
