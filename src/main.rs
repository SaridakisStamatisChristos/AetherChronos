use aetherchronos::{sql::Sql, Database};
use std::io::{self, BufRead, Write};
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid command arguments")
}
fn create_output(
    path: &str,
    f: impl FnOnce(&mut std::fs::File) -> io::Result<()>,
) -> io::Result<()> {
    if path.is_empty() {
        return Err(bad());
    }
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    let result = f(&mut out).and_then(|_| out.sync_all());
    drop(out);
    if result.is_err() {
        let _ = std::fs::remove_file(path);
    }
    result
}
fn command(db: &Database, sql: &mut Sql<'_>, line: &str, out: &mut impl Write) -> io::Result<()> {
    if line == ".help" {
        writeln!(out,".help .quit .verify .info .branches\n.backup PATH | .restore PATH | .compact PATH\n.export TRANSACTION PATH | .import BRANCH PATH\nSQL: BEGIN / COMMIT / ROLLBACK; GET / PUT; SELECT; CREATE BRANCH; CHECKOUT; MERGE; DIFF")?;
    } else if line == ".verify" {
        db.verify()?;
        db.verify_replay()?;
        writeln!(out, "integrity verified")?;
    } else if line == ".info" {
        writeln!(
            out,
            "transactions={} journal_bytes={} indexed={}",
            db.latest_id(),
            db.journal_bytes()?,
            db.index_enabled()
        )?;
    } else if line == ".branches" {
        for (name, id) in db.branches() {
            writeln!(out, "{name} {id}")?;
        }
    } else if let Some(p) = line.strip_prefix(".compact ") {
        db.compact_index_to(p.trim())?;
        db.select_index(p.trim())?;
        writeln!(out, "index selected")?;
    } else if let Some(p) = line.strip_prefix(".backup ") {
        create_output(p.trim(), |f| db.backup_journal(f).map(|_| ()))?;
        writeln!(out, "backup complete")?;
    } else if let Some(p) = line.strip_prefix(".restore ") {
        db.restore_to(p.trim())?;
        writeln!(out, "portable copy complete")?;
    } else if let Some(p) = line.strip_prefix(".export ") {
        let (id, path) = p.trim().split_once(char::is_whitespace).ok_or_else(bad)?;
        let id = id.parse().map_err(|_| bad())?;
        create_output(path.trim(), |f| db.export_snapshot(id, f))?;
        writeln!(out, "snapshot exported")?;
    } else if let Some(p) = line.strip_prefix(".import ") {
        let (branch, path) = p.trim().split_once(char::is_whitespace).ok_or_else(bad)?;
        let id = db.import_snapshot(branch, std::fs::File::open(path.trim())?)?;
        writeln!(out, "Commit({id})")?;
    } else {
        writeln!(out, "{:?}", sql.execute(line)?)?;
    }
    Ok(())
}
fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: aetherchronos DATABASE [INDEX] [--strict]",
        )
    })?;
    let mut index = None;
    let mut strict = false;
    for arg in args {
        if arg == "--strict" {
            strict = true
        } else if index.is_none() {
            index = Some(arg)
        } else {
            return Err(bad());
        }
    }
    let db = if let Some(index) = index {
        Database::open_indexed(path, index)?
    } else {
        Database::open_managed(path)?
    };
    if let Some(r) = db.recovery() {
        eprintln!(
            "warning: recovered from an interrupted write: removed {} unreadable bytes at offset {}; preserved in {}",
            r.bytes,
            r.offset,
            r.quarantine.display()
        );
    }
    let mut sql = Sql::new(&db);
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line?;
        let line = line.trim();
        if line == ".quit" {
            break;
        }
        if line.is_empty() {
            continue;
        }
        if let Err(e) = command(&db, &mut sql, line, &mut stdout) {
            if strict {
                return Err(e);
            }
            eprintln!("error: {e}");
        }
        stdout.flush()?;
    }
    Ok(())
}
