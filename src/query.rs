use crate::{Database, Resolution};
use std::io;
fn err() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid ChronosQL command")
}
#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Put(u64, String),
    Get(u64, Option<u64>),
    History(u64),
    Branch(String, u64),
    Checkout(String),
    Merge(String),
    Diff(u64, u64),
}
#[derive(Debug, PartialEq, Eq)]
enum Token {
    Word(String),
    Literal(String),
}
fn lex(s: &str) -> io::Result<Vec<Token>> {
    let mut chars = s.chars().peekable();
    let mut out = Vec::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        if c == ';' {
            if chars.any(|x| !x.is_whitespace()) {
                return Err(err());
            }
            break;
        }
        if c == '\'' {
            let mut v = String::new();
            loop {
                match chars.next() {
                    Some('\'') => {
                        if chars.peek() == Some(&'\'') {
                            chars.next();
                            v.push('\'');
                        } else {
                            break;
                        }
                    }
                    Some(x) => v.push(x),
                    None => return Err(err()),
                }
            }
            out.push(Token::Literal(v));
        } else {
            let mut v = String::from(c);
            while chars
                .peek()
                .is_some_and(|x| !x.is_whitespace() && *x != ';' && *x != '\'')
            {
                v.push(chars.next().unwrap());
            }
            out.push(Token::Word(v));
        }
    }
    Ok(out)
}
pub fn parse(s: &str) -> io::Result<Command> {
    let t = lex(s)?;
    let w = |i: usize| match t.get(i) {
        Some(Token::Word(v)) => Ok(v.as_str()),
        _ => Err(err()),
    };
    let is = |i: usize, k: &str| w(i).is_ok_and(|v| v.eq_ignore_ascii_case(k));
    let n = |i: usize| w(i)?.parse::<u64>().map_err(|_| err());
    match t.len() {
        3 if is(0, "PUT") => match &t[2] {
            Token::Literal(v) => Ok(Command::Put(n(1)?, v.clone())),
            _ => Err(err()),
        },
        2 if is(0, "GET") => Ok(Command::Get(n(1)?, None)),
        6 if is(0, "GET") && is(2, "AS") && is(3, "OF") && is(4, "TRANSACTION") => {
            Ok(Command::Get(n(1)?, Some(n(5)?)))
        }
        3 if is(0, "SELECT") && is(1, "HISTORY") => Ok(Command::History(n(2)?)),
        6 if is(0, "CREATE") && is(1, "BRANCH") && is(3, "FROM") && is(4, "TRANSACTION") => {
            Ok(Command::Branch(w(2)?.into(), n(5)?))
        }
        2 if is(0, "CHECKOUT") => Ok(Command::Checkout(w(1)?.into())),
        2 if is(0, "MERGE") => Ok(Command::Merge(w(1)?.into())),
        3 if is(0, "DIFF") => Ok(Command::Diff(n(1)?, n(2)?)),
        _ => Err(err()),
    }
}
/// A changed key with its value before and after.
pub type Change = (u64, Option<Vec<u8>>, Option<Vec<u8>>);
#[derive(Debug, PartialEq, Eq)]
pub enum Output {
    Done,
    Commit(u64),
    Value(Option<Vec<u8>>),
    Changes(Vec<Change>),
    History(Vec<(u64, Option<Vec<u8>>)>),
}
pub struct Session<'a> {
    db: &'a Database,
    branch: String,
}
impl<'a> Session<'a> {
    pub fn new(db: &'a Database) -> Self {
        Self {
            db,
            branch: "main".into(),
        }
    }
    pub fn execute(&mut self, sql: &str) -> io::Result<Output> {
        let bytes = |v: Option<std::sync::Arc<[u8]>>| v.map(|x| x.to_vec());
        match parse(sql)? {
            Command::Put(k, v) => {
                let mut t = self.db.begin_branch(&self.branch)?;
                t.put(k, v.into_bytes());
                Ok(Output::Commit(self.db.commit(t)?))
            }
            Command::Get(k, id) => {
                let s = match id {
                    Some(i) => self.db.snapshot(i),
                    None => self.db.branch_snapshot(&self.branch),
                }
                .ok_or_else(err)?;
                Ok(Output::Value(self.db.read_at(s.id, k)?))
            }
            Command::Branch(b, id) => {
                self.db.create_branch(&b, id)?;
                Ok(Output::Done)
            }
            Command::Checkout(b) => {
                self.db.branch_snapshot(&b).ok_or_else(err)?;
                self.branch = b;
                Ok(Output::Done)
            }
            Command::Merge(b) => Ok(Output::Commit(self.db.merge(
                &b,
                &self.branch,
                Resolution::Reject,
            )?)),
            Command::Diff(a, b) => Ok(Output::Changes(
                self.db
                    .diff(a, b)?
                    .into_iter()
                    .map(|(k, x, y)| (k, bytes(x), bytes(y)))
                    .collect(),
            )),
            Command::History(k) => {
                let mut out = Vec::new();
                let mut last = None;
                for id in self.db.lineage(&self.branch)? {
                    let v = bytes(self.db.snapshot(id).ok_or_else(err)?.get(k));
                    if v != last {
                        out.push((id, v.clone()));
                        last = v;
                    }
                }
                Ok(Output::History(out))
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn syntax() {
        assert_eq!(
            parse("PUT 7 'it''s fine';").unwrap(),
            Command::Put(7, "it's fine".into())
        );
        assert_eq!(
            parse("GET 7 AS OF TRANSACTION 42").unwrap(),
            Command::Get(7, Some(42))
        );
        assert!(parse("PUT 1 'unterminated").is_err());
        assert!(parse("GET 1; GET 2").is_err());
    }
}
