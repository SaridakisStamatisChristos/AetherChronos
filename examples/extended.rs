use aetherchronos::{Database, Resolution};
use std::{sync::Arc, time::Instant};
fn main() -> std::io::Result<()> {
    let p = std::env::args().nth(1).expect("fresh database path");
    let n: u64 = std::env::args()
        .nth(2)
        .unwrap_or("10000".into())
        .parse()
        .unwrap();
    assert!(n > 0);
    let idx = format!("{p}.pages");
    let _reservation = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&p)?;
    drop(_reservation);
    let d = Arc::new(Database::open_indexed(&p, &idx)?);
    let start = Instant::now();
    for base in (0..n).step_by(1000) {
        let mut t = d.begin();
        for k in base..n.min(base + 1000) {
            t.put(k, k.to_le_bytes().to_vec());
        }
        d.commit(t)?;
    }
    println!("indexed_insert_seconds={}", start.elapsed().as_secs_f64());
    let id = d.latest_id();
    let start = Instant::now();
    for k in 0..n.min(10000) {
        assert_eq!(d.read_at(id, k)?.unwrap(), k.to_le_bytes());
    }
    println!("indexed_lookup_seconds={}", start.elapsed().as_secs_f64());
    let start = Instant::now();
    d.create_branch("side", id)?;
    println!("branch_seconds={}", start.elapsed().as_secs_f64());
    let start = Instant::now();
    std::thread::scope(|s| {
        for worker in 0..4u64 {
            let d = d.clone();
            s.spawn(move || {
                for k in 0..100 {
                    assert!(d.snapshot(id).unwrap().get(k % n).is_some());
                    let mut t = d.begin();
                    t.put(n + worker * 100 + k, vec![1]);
                    d.commit(t).unwrap();
                }
            });
        }
    });
    println!("concurrent_seconds={}", start.elapsed().as_secs_f64());
    let mut t = d.begin_branch("side")?;
    t.put(n + 401, vec![2]);
    d.commit(t)?;
    let start = Instant::now();
    d.merge("side", "main", Resolution::Reject)?;
    println!("merge_seconds={}", start.elapsed().as_secs_f64());
    assert!(d.current().get(n + 401).is_some());
    println!("journal_bytes={}", d.journal_bytes()?);
    println!("index_bytes={}", std::fs::metadata(&idx)?.len());
    drop(d);
    let start = Instant::now();
    let d = Database::open_indexed(&p, &idx)?;
    assert!(d.current().get(n + 401).is_some());
    println!("indexed_recovery_seconds={}", start.elapsed().as_secs_f64());
    Ok(())
}
