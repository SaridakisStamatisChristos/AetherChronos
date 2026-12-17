use crate::{
    query::{Output, Session},
    relational::{self, Type, Value},
    Database,
};
use std::io;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid SQL syntax")
}
#[derive(Clone, Debug, PartialEq)]
enum T {
    Word(String),
    Text(String),
    P(char),
}
fn lex(s: &str) -> io::Result<Vec<T>> {
    let mut c = s.chars().peekable();
    let mut t = Vec::new();
    while let Some(x) = c.next() {
        if x.is_whitespace() {
            continue;
        }
        if x == ';' {
            if c.any(|x| !x.is_whitespace()) {
                return Err(bad());
            }
            break;
        }
        if "(),=*".contains(x) {
            t.push(T::P(x));
            continue;
        }
        if x == '\'' {
            let mut v = String::new();
            loop {
                match c.next() {
                    Some('\'') => {
                        if c.peek() == Some(&'\'') {
                            c.next();
                            v.push('\'')
                        } else {
                            break;
                        }
                    }
                    Some(x) => v.push(x),
                    None => return Err(bad()),
                }
            }
            t.push(T::Text(v));
            continue;
        }
        let mut w = String::from(x);
        while c
            .peek()
            .is_some_and(|x| !x.is_whitespace() && !"(),=*;'".contains(*x))
        {
            w.push(c.next().unwrap());
        }
        t.push(T::Word(w));
    }
    Ok(t)
}
struct P {
    t: Vec<T>,
    i: usize,
}
impl P {
    fn next(&mut self) -> io::Result<T> {
        let t = self.t.get(self.i).cloned().ok_or_else(bad)?;
        self.i += 1;
        Ok(t)
    }
    fn word(&mut self) -> io::Result<String> {
        match self.next()? {
            T::Word(w) => Ok(w),
            _ => Err(bad()),
        }
    }
    fn kw(&mut self, k: &str) -> io::Result<()> {
        if self.word()?.eq_ignore_ascii_case(k) {
            Ok(())
        } else {
            Err(bad())
        }
    }
    fn p(&mut self, c: char) -> io::Result<()> {
        if self.next()? == T::P(c) {
            Ok(())
        } else {
            Err(bad())
        }
    }
    fn eat(&mut self, c: char) -> bool {
        if self.t.get(self.i) == Some(&T::P(c)) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn end(&self) -> io::Result<()> {
        if self.i == self.t.len() {
            Ok(())
        } else {
            Err(bad())
        }
    }
    fn value(&mut self) -> io::Result<Value> {
        match self.next()? {
            T::Text(s) => Ok(Value::Text(s)),
            T::Word(w) => Ok(Value::Int(w.parse().map_err(|_| bad())?)),
            _ => Err(bad()),
        }
    }
    fn id(&mut self) -> io::Result<i64> {
        match self.value()? {
            Value::Int(i) => Ok(i),
            _ => Err(bad()),
        }
    }
}
#[derive(Debug)]
pub enum ResultSet {
    HistoricalRange(Vec<crate::HistoricalChange>),
    NamespaceDiff(Vec<crate::NamespaceChange>),
    Command(Output),
    Commit(u64),
    Row(Option<Vec<Value>>),
    Rows(Vec<Vec<Value>>),
    Temporal(Option<Vec<u8>>),
    Intervals(Vec<crate::temporal::Assertion>),
    TemporalHistory(Vec<(u64, Vec<crate::temporal::Assertion>)>),
}
pub struct Sql<'a> {
    db: &'a Database,
    branch: String,
    commands: Session<'a>,
    active: Option<crate::Transaction>,
}
impl<'a> Sql<'a> {
    pub fn new(db: &'a Database) -> Self {
        Self {
            db,
            branch: "main".into(),
            commands: Session::new(db),
            active: None,
        }
    }
    fn write(
        &mut self,
        f: impl FnOnce(&mut crate::Transaction) -> io::Result<()>,
    ) -> io::Result<ResultSet> {
        if let Some(tx) = self.active.as_mut() {
            f(tx)?;
            Ok(ResultSet::Command(Output::Done))
        } else {
            let mut tx = self.db.begin_branch(&self.branch)?;
            f(&mut tx)?;
            Ok(ResultSet::Commit(self.db.commit(tx)?))
        }
    }
    pub fn execute(&mut self, s: &str) -> io::Result<ResultSet> {
        let mut p = P { t: lex(s)?, i: 0 };
        let first = p.word()?.to_ascii_uppercase();
        let second = match p.t.get(1) {
            Some(T::Word(w)) => w.to_ascii_uppercase(),
            _ => String::new(),
        };
        match (first.as_str(), second.as_str()) {
            ("BEGIN", _) => {
                if p.i < p.t.len() {
                    p.kw("TRANSACTION")?;
                }
                p.end()?;
                if self.active.is_some() {
                    return Err(bad());
                }
                self.active = Some(self.db.begin_branch(&self.branch)?);
                Ok(ResultSet::Command(Output::Done))
            }
            ("COMMIT", _) => {
                p.end()?;
                let tx = self.active.take().ok_or_else(bad)?;
                Ok(ResultSet::Commit(self.db.commit(tx)?))
            }
            ("ROLLBACK", _) => {
                p.end()?;
                self.active.take().ok_or_else(bad)?.rollback();
                Ok(ResultSet::Command(Output::Done))
            }
            ("SELECT", "HISTORY") if matches!(p.t.get(2),Some(T::Word(w)) if w.eq_ignore_ascii_case("RANGE")) =>
            {
                p.kw("HISTORY")?;
                p.kw("RANGE")?;
                let lo = p.word()?.parse().map_err(|_| bad())?;
                p.kw("TO")?;
                let hi = p.word()?.parse().map_err(|_| bad())?;
                p.kw("FROM")?;
                p.kw("TRANSACTION")?;
                let from = p.word()?.parse().map_err(|_| bad())?;
                p.kw("UNTIL")?;
                let until = p.word()?.parse().map_err(|_| bad())?;
                p.end()?;
                Ok(ResultSet::HistoricalRange(self.db.history_range(
                    &self.branch,
                    lo,
                    hi,
                    from,
                    until,
                )?))
            }
            ("DIFF", "ALL") => {
                p.kw("ALL")?;
                let a = p.word()?.parse().map_err(|_| bad())?;
                let b = p.word()?.parse().map_err(|_| bad())?;
                p.end()?;
                Ok(ResultSet::NamespaceDiff(self.db.diff_all(a, b)?))
            }
            ("ASSERT", "VALID") => {
                p.kw("VALID")?;
                let key = p.word()?.parse().map_err(|_| bad())?;
                p.kw("FROM")?;
                let from = p.id()?;
                p.kw("UNTIL")?;
                let until = p.id()?;
                let value = match p.next()? {
                    T::Text(s) => Some(s.into_bytes()),
                    T::Word(w) if w.eq_ignore_ascii_case("NULL") => None,
                    _ => return Err(bad()),
                };
                p.end()?;
                self.write(|tx| {
                    crate::temporal::assert_valid(
                        tx,
                        key,
                        crate::temporal::Assertion { from, until, value },
                    )
                })
            }
            ("SELECT", "INTERVALS") => {
                p.kw("INTERVALS")?;
                let key = p.word()?.parse().map_err(|_| bad())?;
                p.kw("FROM")?;
                let from = p.id()?;
                p.kw("UNTIL")?;
                let until = p.id()?;
                if p.i == p.t.len() {
                    if let Some(tx) = self.active.as_ref() {
                        return Ok(ResultSet::Intervals(
                            crate::temporal::transaction_intervals(tx, key, from, until)?,
                        ));
                    }
                }
                let snap = if p.i < p.t.len() {
                    p.kw("AS")?;
                    p.kw("OF")?;
                    p.kw("TRANSACTION")?;
                    self.db
                        .snapshot(p.word()?.parse().map_err(|_| bad())?)
                        .ok_or_else(bad)?
                } else {
                    self.db.branch_snapshot(&self.branch).ok_or_else(bad)?
                };
                p.end()?;
                Ok(ResultSet::Intervals(crate::temporal::effective_intervals(
                    &snap, key, from, until,
                )?))
            }
            ("SELECT", "VALID") => {
                p.kw("VALID")?;
                let key = p.word()?.parse().map_err(|_| bad())?;
                p.kw("AT")?;
                let time = p.id()?;
                if p.i == p.t.len() {
                    if let Some(tx) = self.active.as_ref() {
                        return Ok(ResultSet::Temporal(crate::temporal::transaction_valid_at(
                            tx, key, time,
                        )?));
                    }
                }
                let snap = if p.i < p.t.len() {
                    p.kw("AS")?;
                    p.kw("OF")?;
                    p.kw("TRANSACTION")?;
                    self.db
                        .snapshot(p.word()?.parse().map_err(|_| bad())?)
                        .ok_or_else(bad)?
                } else {
                    self.db.branch_snapshot(&self.branch).ok_or_else(bad)?
                };
                p.end()?;
                Ok(ResultSet::Temporal(crate::temporal::valid_at(
                    &snap, key, time,
                )?))
            }
            ("SELECT", "TEMPORAL") => {
                p.kw("TEMPORAL")?;
                p.kw("HISTORY")?;
                let key = p.word()?.parse().map_err(|_| bad())?;
                p.kw("FROM")?;
                let from = p.word()?.parse().map_err(|_| bad())?;
                p.kw("UNTIL")?;
                let until = p.word()?.parse().map_err(|_| bad())?;
                p.end()?;
                Ok(ResultSet::TemporalHistory(crate::temporal::branch_history(
                    self.db,
                    &self.branch,
                    key,
                    from,
                    until,
                )?))
            }
            ("CREATE", "TABLE") => {
                p.kw("TABLE")?;
                let name = p.word()?;
                p.p('(')?;
                let mut cols = Vec::new();
                loop {
                    let n = p.word()?;
                    let ty = match p.word()?.to_ascii_uppercase().as_str() {
                        "INT" => Type::Int,
                        "TEXT" => Type::Text,
                        _ => return Err(bad()),
                    };
                    if cols.is_empty() {
                        p.kw("PRIMARY")?;
                        p.kw("KEY")?;
                    }
                    cols.push((n, ty));
                    if !p.eat(',') {
                        break;
                    }
                }
                p.p(')')?;
                p.end()?;
                self.write(|tx| relational::create_table(tx, &name, cols))
            }
            ("INSERT", "INTO") => {
                p.kw("INTO")?;
                let name = p.word()?;
                p.kw("VALUES")?;
                p.p('(')?;
                let mut row = vec![p.value()?];
                while p.eat(',') {
                    row.push(p.value()?)
                }
                p.p(')')?;
                p.end()?;
                self.write(|tx| relational::insert(tx, &name, row))
            }
            ("UPDATE", _) => {
                let name = p.word()?;
                p.kw("SET")?;
                let col = p.word()?;
                p.p('=')?;
                let v = p.value()?;
                p.kw("WHERE")?;
                let pk = p.word()?;
                p.p('=')?;
                let id = p.id()?;
                p.end()?;
                self.write(|tx| {
                    let schema = relational::transaction_tables(tx)?;
                    if !schema
                        .iter()
                        .any(|t| t.name == name && t.columns[0].0 == pk)
                    {
                        return Err(bad());
                    }
                    relational::update(tx, &name, id, &col, v)
                })
            }
            ("SELECT", _) if p.t.get(1) == Some(&T::P('*')) => {
                p.p('*')?;
                p.kw("FROM")?;
                let name = p.word()?;
                let mut snap = self.db.branch_snapshot(&self.branch).ok_or_else(bad)?;
                let historical =
                    matches!(p.t.get(p.i),Some(T::Word(w)) if w.eq_ignore_ascii_case("AS"));
                if matches!(p.t.get(p.i),Some(T::Word(w)) if w.eq_ignore_ascii_case("AS")) {
                    p.kw("AS")?;
                    p.kw("OF")?;
                    p.kw("TRANSACTION")?;
                    snap = self
                        .db
                        .snapshot(p.word()?.parse().map_err(|_| bad())?)
                        .ok_or_else(bad)?;
                }
                if p.i == p.t.len() {
                    if !historical {
                        if let Some(tx) = self.active.as_ref() {
                            return Ok(ResultSet::Rows(relational::transaction_scan(tx, &name)?));
                        }
                    }
                    return Ok(ResultSet::Rows(relational::scan(&snap, &name)?));
                }
                p.kw("WHERE")?;
                let pk = p.word()?;
                p.p('=')?;
                let id = p.id()?;
                p.end()?;
                if !historical {
                    if let Some(tx) = self.active.as_ref() {
                        if !relational::transaction_tables(tx)?
                            .iter()
                            .any(|t| t.name == name && t.columns[0].0 == pk)
                        {
                            return Err(bad());
                        }
                        return Ok(ResultSet::Row(relational::transaction_select(
                            tx, &name, id,
                        )?));
                    }
                }
                if !relational::tables(&snap)?
                    .iter()
                    .any(|t| t.name == name && t.columns[0].0 == pk)
                {
                    return Err(bad());
                }
                Ok(ResultSet::Row(relational::select_at(
                    self.db, &snap, &name, id,
                )?))
            }
            _ => {
                let command = crate::query::parse(s)?;
                if self.active.is_some() {
                    match command {
                        crate::query::Command::Put(k, v) => {
                            return self.write(|tx| {
                                tx.put(k, v.into_bytes());
                                Ok(())
                            })
                        }
                        crate::query::Command::Get(k, None) => {
                            return Ok(ResultSet::Command(Output::Value(
                                self.active.as_ref().unwrap().get(k).map(|v| v.to_vec()),
                            )))
                        }
                        crate::query::Command::Get(_, Some(_))
                        | crate::query::Command::Diff(_, _)
                        | crate::query::Command::History(_) => {}
                        _ => return Err(io::Error::other("branch operation during transaction")),
                    }
                }
                let out = self.commands.execute(s)?;
                if let crate::query::Command::Checkout(b) = command {
                    self.branch = b;
                }
                Ok(ResultSet::Command(out))
            }
        }
    }
}

#[cfg(test)]
mod historical_sql_tests {
    use super::*;
    #[test]
    fn historical_range_and_typed_diff() {
        let p = std::env::temp_dir().join(format!(
            "chronos-hsql-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut sql = Sql::new(&db);
        sql.execute("PUT 7 'old'").unwrap();
        sql.execute("ASSERT VALID 7 FROM 0 UNTIL 10 'valid'")
            .unwrap();
        sql.execute("CREATE BRANCH b FROM TRANSACTION 2").unwrap();
        sql.execute("CHECKOUT b").unwrap();
        sql.execute("PUT 7 'branch'").unwrap();
        sql.execute("CHECKOUT main").unwrap();
        sql.execute("PUT 7 'main'").unwrap();
        match sql
            .execute("SELECT HISTORY RANGE 7 TO 7 FROM TRANSACTION 2 UNTIL 4;")
            .unwrap()
        {
            ResultSet::HistoricalRange(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].transaction, 4);
                assert_eq!(v[0].after.as_deref(), Some(b"main".as_slice()));
            }
            _ => panic!("wrong result"),
        }
        match sql.execute("DIFF ALL 0 2").unwrap() {
            ResultSet::NamespaceDiff(v) => assert_eq!(v.len(), 2),
            _ => panic!("wrong result"),
        }
        assert!(sql
            .execute("SELECT HISTORY RANGE 9 TO 7 FROM TRANSACTION 0 UNTIL 4")
            .is_err());
        assert!(sql.execute("DIFF ALL 0 2 extra").is_err());
        drop(sql);
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod sql_transaction_tests {
    use super::*;
    #[test]
    fn explicit_transaction_atomicity() {
        let p = std::env::temp_dir().join(format!(
            "chronos-sqltx-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut a = Sql::new(&db);
        let mut b = Sql::new(&db);
        a.execute("BEGIN").unwrap();
        a.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        a.execute("INSERT INTO t VALUES (1,'x')").unwrap();
        a.execute("UPDATE t SET v = 'y' WHERE id = 1").unwrap();
        assert!(
            matches!(a.execute("SELECT * FROM t WHERE id = 1").unwrap(),ResultSet::Row(Some(v)) if v[1]==Value::Text("y".into()))
        );
        assert!(b.execute("SELECT * FROM t WHERE id = 1").is_err());
        a.execute("COMMIT").unwrap();
        assert_eq!(db.latest_id(), 1);
        a.execute("BEGIN TRANSACTION").unwrap();
        a.execute("PUT 7 'temporary'").unwrap();
        assert!(
            matches!(a.execute("GET 7").unwrap(),ResultSet::Command(Output::Value(Some(v))) if v==b"temporary")
        );
        a.execute("ROLLBACK").unwrap();
        assert!(db.current().get(7).is_none());
        drop(a);
        drop(b);
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod transaction_scan_tests {
    use super::*;
    #[test]
    fn scans_and_valid_time_use_transaction_snapshot() {
        let p = std::env::temp_dir().join(format!(
            "chronos-txscan-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut a = Sql::new(&db);
        let mut b = Sql::new(&db);
        a.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        a.execute("INSERT INTO t VALUES (1,'old')").unwrap();
        a.execute("ASSERT VALID 7 FROM 0 UNTIL 10 'old'").unwrap();
        a.execute("BEGIN").unwrap();
        b.execute("INSERT INTO t VALUES (2,'external')").unwrap();
        a.execute("UPDATE t SET v = 'local' WHERE id = 1").unwrap();
        a.execute("INSERT INTO t VALUES (3,'local')").unwrap();
        a.execute("ASSERT VALID 7 FROM 2 UNTIL 4 'new'").unwrap();
        assert!(
            matches!(a.execute("SELECT * FROM t").unwrap(),ResultSet::Rows(v) if v.len()==2&&v[0][1]==Value::Text("local".into())&&v[1][0]==Value::Int(3))
        );
        assert!(
            matches!(a.execute("SELECT VALID 7 AT 3").unwrap(),ResultSet::Temporal(Some(v)) if v==b"new")
        );
        assert!(
            matches!(a.execute("SELECT INTERVALS 7 FROM 0 UNTIL 10").unwrap(),ResultSet::Intervals(v) if v.len()==3)
        );
        assert!(
            matches!(b.execute("SELECT VALID 7 AT 3").unwrap(),ResultSet::Temporal(Some(v)) if v==b"old")
        );
        a.execute("ROLLBACK").unwrap();
        assert!(
            matches!(a.execute("SELECT * FROM t").unwrap(),ResultSet::Rows(v) if v.len()==2&&v[1][0]==Value::Int(2))
        );
        drop(a);
        drop(b);
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}
