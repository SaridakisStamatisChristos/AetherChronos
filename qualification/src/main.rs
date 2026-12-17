mod sqlite;
use aetherchronos::Database;
use sqlite::Db;
use std::{fs, time::Instant};

#[cfg(target_os = "linux")]
fn peak() -> usize {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|x| x.starts_with("VmHWM:")).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<usize>()
        .unwrap()
        * 1024
}
#[cfg(windows)]
fn peak() -> usize {
    #[repr(C)]
    struct Counters {
        size: u32,
        faults: u32,
        peak: usize,
        rest: [usize; 7],
    }
    #[link(name = "psapi")]
    extern "system" {
        fn GetProcessMemoryInfo(process: isize, stats: *mut Counters, size: u32) -> i32;
    }
    let size = std::mem::size_of::<Counters>() as u32;
    let mut stats = Counters {
        size,
        faults: 0,
        peak: 0,
        rest: [0; 7],
    };
    unsafe {
        assert_ne!(GetProcessMemoryInfo(-1, &mut stats, size), 0);
    }
    stats.peak
}

fn lookups(n: u64, mut get: impl FnMut(u64) -> Vec<u8>) {
    let start = Instant::now();
    let mut state = 0xc0ffee_u64;
    let mut digest = 0u64;
    for _ in 0..n {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let k = (state >> 16) % n;
        let v = get(k);
        assert_eq!(v, k.to_le_bytes());
        digest = digest.rotate_left(7) ^ u64::from_le_bytes(v.try_into().unwrap());
    }
    println!("lookup_ns={}", start.elapsed().as_nanos());
    println!("digest={digest}");
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let engine = args[1].as_str();
    let path = args[2].as_str();
    let n: u64 = args[3].parse().unwrap();
    let batch: usize = args[4].parse().unwrap();
    let recover = match args[5].as_str() {
        "recover" => true,
        "write" => false,
        _ => panic!(),
    };
    let index = format!("{path}.pages");
    assert!(n > 0 && batch > 0);
    assert_eq!(std::path::Path::new(path).exists(), recover);
    assert_eq!(
        std::path::Path::new(&index).exists(),
        recover && engine == "chronos"
    );
    println!("sqlite_version={}", Db::version());
    let start = Instant::now();
    match engine {
        "temporal" => {
            assert!(!recover);
            use aetherchronos::temporal::{assert_valid, Assertion};
            let db = Database::open_indexed(path, &index).unwrap();
            let start = Instant::now();
            for k in 0..n {
                let mut tx = db.begin();
                assert_valid(
                    &mut tx,
                    1,
                    Assertion {
                        from: k as i64,
                        until: n as i64,
                        value: Some(k.to_le_bytes().to_vec()),
                    },
                )
                .unwrap();
                db.commit(tx).unwrap();
            }
            println!("append_ns={}", start.elapsed().as_nanos());
            let start = Instant::now();
            for k in 0..n {
                assert_eq!(
                    db.valid_at(k + 1, 1, n as i64 - 1).unwrap().unwrap(),
                    k.to_le_bytes()
                );
            }
            println!("history_ns={}", start.elapsed().as_nanos());
            assert!(db.index_enabled());
            println!("index_bytes={}", fs::metadata(index).unwrap().len());
        }
        "chronos" => {
            let db = Database::open_indexed(path, &index).unwrap();
            if recover {
                assert_eq!(
                    db.disk_get(db.latest_id(), n - 1).unwrap().unwrap(),
                    (n - 1).to_le_bytes()
                );
                println!("recovery_ns={}", start.elapsed().as_nanos());
                for k in 0..n {
                    assert_eq!(
                        db.disk_get(db.latest_id(), k).unwrap().unwrap(),
                        k.to_le_bytes()
                    );
                }
            } else {
                let start = Instant::now();
                for base in (0..n).step_by(batch) {
                    let mut tx = db.begin();
                    for k in base..n.min(base + batch as u64) {
                        tx.put(k, k.to_le_bytes().to_vec());
                    }
                    db.commit(tx).unwrap();
                    assert!(db.index_enabled());
                }
                println!("insert_ns={}", start.elapsed().as_nanos());
                let id = db.latest_id();
                lookups(n, |k| db.disk_get(id, k).unwrap().unwrap());
            }
            assert_eq!(db.latest_id(), n.div_ceil(batch as u64));
            println!("journal_bytes={}", db.journal_bytes().unwrap());
            println!("index_bytes={}", fs::metadata(index).unwrap().len());
        }
        "sqlite" => {
            let db = Db::open(path);
            if recover {
                let mut stmt = db.prepare("SELECT v FROM kv WHERE k=?1");
                assert_eq!(stmt.get(n - 1), (n - 1).to_le_bytes());
                println!("recovery_ns={}", start.elapsed().as_nanos());
                for k in 0..n {
                    assert_eq!(stmt.get(k), k.to_le_bytes());
                }
            } else {
                db.prepare("CREATE TABLE kv(k INTEGER PRIMARY KEY, v BLOB NOT NULL)")
                    .run();
                let mut begin = db.prepare("BEGIN");
                let mut insert = db.prepare("INSERT INTO kv VALUES(?1,?2)");
                let mut commit = db.prepare("COMMIT");
                let start = Instant::now();
                for base in (0..n).step_by(batch) {
                    begin.run();
                    for k in base..n.min(base + batch as u64) {
                        insert.insert(k);
                    }
                    commit.run();
                }
                println!("insert_ns={}", start.elapsed().as_nanos());
                let mut stmt = db.prepare("SELECT v FROM kv WHERE k=?1");
                lookups(n, |k| stmt.get(k));
            }
        }
        _ => panic!("unknown engine"),
    }
    println!("peak_bytes={}", peak());
    println!("db_bytes={}", fs::metadata(path).unwrap().len());
}
