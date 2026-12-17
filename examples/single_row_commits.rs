//! One row per durable transaction: the fsync-bound case.
//!
//! Usage: single_row_commits DATABASE COUNT journal|indexed
use aetherchronos::Database;
use std::time::{Duration, Instant};

fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().expect("DATABASE");
    let n: u64 = args.next().expect("COUNT").parse().expect("COUNT");
    let mode = args.next().unwrap_or_else(|| "journal".into());
    let db = match mode.as_str() {
        "journal" => Database::open(&path)?,
        "indexed" => Database::open_indexed(&path, format!("{path}.pages"))?,
        _ => panic!("mode must be journal or indexed"),
    };
    let mut latencies = Vec::with_capacity(n as usize);
    let start = Instant::now();
    for k in 0..n {
        let t = Instant::now();
        let mut tx = db.begin();
        tx.put(k, k.to_le_bytes().to_vec());
        db.commit(tx)?;
        latencies.push(t.elapsed());
    }
    let total = start.elapsed();
    assert_eq!(db.latest_id(), n);
    report(total, n, &mut latencies);
    Ok(())
}

fn report(total: Duration, n: u64, latencies: &mut [Duration]) {
    latencies.sort();
    let pct = |p: usize| latencies[(latencies.len() * p / 100).min(latencies.len() - 1)];
    println!("total_seconds={:.6}", total.as_secs_f64());
    println!("commits_per_second={:.0}", n as f64 / total.as_secs_f64());
    println!("p50_us={:.1}", pct(50).as_secs_f64() * 1e6);
    println!("p99_us={:.1}", pct(99).as_secs_f64() * 1e6);
}
