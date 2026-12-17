use aetherchronos::Database;
use std::time::Instant;
fn main() -> std::io::Result<()> {
    let mut a = std::env::args().skip(1);
    let p = a.next().expect("database path");
    let n: u64 = a
        .next()
        .unwrap_or("1000000".into())
        .parse()
        .expect("record count");
    assert!(n > 0);
    let reservation = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&p)?;
    drop(reservation);
    let d = Database::open(&p)?;
    let start = Instant::now();
    for base in (0..n).step_by(1000) {
        let mut t = d.begin();
        for k in base..n.min(base + 1000) {
            t.put(k, k.to_le_bytes().to_vec());
        }
        d.commit(t)?;
    }
    println!("insert_seconds={}", start.elapsed().as_secs_f64());
    let s = d.current();
    let start = Instant::now();
    let mut x = 1u64;
    for _ in 0..n.min(100000) {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        let k = x % n;
        assert_eq!(s.get(k).unwrap().as_ref(), &k.to_le_bytes());
    }
    println!("lookup_seconds={}", start.elapsed().as_secs_f64());
    println!("journal_bytes={}", std::fs::metadata(&p)?.len());
    drop(d);
    let start = Instant::now();
    let d = Database::open(&p)?;
    assert_eq!(
        d.current().get(n - 1).unwrap().as_ref(),
        &(n - 1).to_le_bytes()
    );
    println!("recovery_seconds={}", start.elapsed().as_secs_f64());
    Ok(())
}
