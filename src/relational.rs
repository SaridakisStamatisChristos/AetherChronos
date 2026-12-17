use crate::{Database, Snapshot, Transaction};
use std::io;
/// A merged catalog and the relational rows to write with it.
pub(crate) type MergedRows = (Vec<u8>, Vec<(u64, Vec<u8>)>);
const CATALOG: u64 = u64::MAX;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid relational operation")
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Type {
    Int,
    Text,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Text(String),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub id: u32,
    pub name: String,
    pub columns: Vec<(String, Type)>,
}
fn take<'a>(b: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    if n > b.len() {
        return Err(bad());
    }
    let (x, y) = b.split_at(n);
    *b = y;
    Ok(x)
}
fn number(b: &mut &[u8]) -> io::Result<u32> {
    Ok(u32::from_le_bytes(take(b, 4)?.try_into().unwrap()))
}
fn string(b: &mut &[u8]) -> io::Result<String> {
    let n = number(b)? as usize;
    String::from_utf8(take(b, n)?.to_vec()).map_err(|_| bad())
}
fn write_string(b: &mut Vec<u8>, s: &str) -> io::Result<()> {
    b.extend(u32::try_from(s.len()).map_err(|_| bad())?.to_le_bytes());
    b.extend(s.as_bytes());
    Ok(())
}
fn catalog(mut b: &[u8]) -> io::Result<Vec<Table>> {
    let mut out = Vec::new();
    while !b.is_empty() {
        let id = number(&mut b)?;
        let name = string(&mut b)?;
        let n = number(&mut b)?;
        let mut columns = Vec::new();
        for _ in 0..n {
            let name = string(&mut b)?;
            let ty = match take(&mut b, 1)?[0] {
                0 => Type::Int,
                1 => Type::Text,
                _ => return Err(bad()),
            };
            columns.push((name, ty));
        }
        out.push(Table { id, name, columns });
    }
    Ok(out)
}
fn table(b: Option<std::sync::Arc<[u8]>>, name: &str) -> io::Result<Table> {
    catalog(b.as_deref().unwrap_or(&[]))?
        .into_iter()
        .find(|t| t.name == name)
        .ok_or_else(bad)
}
fn key(t: &Table, id: i64) -> io::Result<u64> {
    let id = u32::try_from(id).map_err(|_| bad())?;
    Ok((u64::from(t.id) << 32) | u64::from(id))
}
fn encode(t: &Table, row: &[Value]) -> io::Result<Vec<u8>> {
    if row.len() != t.columns.len() {
        return Err(bad());
    }
    let mut b = Vec::new();
    for ((_, ty), v) in t.columns.iter().zip(row) {
        match (ty, v) {
            (Type::Int, Value::Int(i)) => b.extend(i.to_le_bytes()),
            (Type::Text, Value::Text(s)) => write_string(&mut b, s)?,
            _ => return Err(bad()),
        }
    }
    Ok(b)
}
fn decode(t: &Table, mut b: &[u8]) -> io::Result<Vec<Value>> {
    let mut row = Vec::new();
    for (_, ty) in &t.columns {
        row.push(match ty {
            Type::Int => Value::Int(i64::from_le_bytes(take(&mut b, 8)?.try_into().unwrap())),
            Type::Text => Value::Text(string(&mut b)?),
        });
    }
    if !b.is_empty() {
        return Err(bad());
    }
    Ok(row)
}
pub fn create_table(
    tx: &mut Transaction,
    name: &str,
    columns: Vec<(String, Type)>,
) -> io::Result<()> {
    if name.is_empty() || columns.first().map(|x| &x.1) != Some(&Type::Int) {
        return Err(bad());
    }
    let mut seen = std::collections::BTreeSet::new();
    if columns.iter().any(|(n, _)| n.is_empty() || !seen.insert(n)) {
        return Err(bad());
    }
    let mut b = tx
        .get_ns(crate::REL | CATALOG as u128)
        .map_or_else(Vec::new, |v| v.to_vec());
    let tables = catalog(&b)?;
    if tables.iter().any(|t| t.name == name) {
        return Err(bad());
    }
    let id = u32::try_from(tables.len() + 1).map_err(|_| bad())?;
    if id == u32::MAX {
        return Err(bad());
    }
    b.extend(id.to_le_bytes());
    write_string(&mut b, name)?;
    b.extend(
        u32::try_from(columns.len())
            .map_err(|_| bad())?
            .to_le_bytes(),
    );
    for (n, t) in columns {
        write_string(&mut b, &n)?;
        b.push(if t == Type::Int { 0 } else { 1 });
    }
    tx.put_ns(crate::REL | CATALOG as u128, b);
    Ok(())
}
pub fn insert(tx: &mut Transaction, name: &str, row: Vec<Value>) -> io::Result<()> {
    let t = table(tx.get_ns(crate::REL | CATALOG as u128), name)?;
    let id = match row.first() {
        Some(Value::Int(i)) => *i,
        _ => return Err(bad()),
    };
    let k = key(&t, id)?;
    if tx.get_ns(crate::REL | k as u128).is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "duplicate primary key",
        ));
    }
    tx.put_ns(crate::REL | k as u128, encode(&t, &row)?);
    Ok(())
}
pub fn update(
    tx: &mut Transaction,
    name: &str,
    id: i64,
    column: &str,
    value: Value,
) -> io::Result<()> {
    let t = table(tx.get_ns(crate::REL | CATALOG as u128), name)?;
    let k = key(&t, id)?;
    let mut row = decode(&t, &tx.get_ns(crate::REL | k as u128).ok_or_else(bad)?)?;
    let i = t
        .columns
        .iter()
        .position(|(n, _)| n == column)
        .ok_or_else(bad)?;
    if i == 0 {
        return Err(bad());
    }
    row[i] = value;
    tx.put_ns(crate::REL | k as u128, encode(&t, &row)?);
    Ok(())
}
pub fn select(s: &Snapshot, name: &str, id: i64) -> io::Result<Option<Vec<Value>>> {
    let t = table(s.get_ns(crate::REL | CATALOG as u128), name)?;
    s.get_ns(crate::REL | key(&t, id)? as u128)
        .map(|v| decode(&t, &v))
        .transpose()
}
pub fn tables(s: &Snapshot) -> io::Result<Vec<Table>> {
    catalog(
        s.get_ns(crate::REL | CATALOG as u128)
            .as_deref()
            .unwrap_or(&[]),
    )
}
pub struct Relational<'a> {
    db: &'a Database,
}
impl<'a> Relational<'a> {
    pub fn new(db: &'a Database) -> Self {
        Self { db }
    }
    pub fn transaction(
        &self,
        branch: &str,
        f: impl FnOnce(&mut Transaction) -> io::Result<()>,
    ) -> io::Result<u64> {
        let mut tx = self.db.begin_branch(branch)?;
        f(&mut tx)?;
        self.db.commit(tx)
    }
}

pub fn select_at(
    db: &Database,
    s: &Snapshot,
    name: &str,
    id: i64,
) -> io::Result<Option<Vec<Value>>> {
    let t = table(s.get_ns(crate::REL | CATALOG as u128), name)?;
    db.read_ns(s.id, crate::REL | key(&t, id)? as u128)?
        .map(|v| decode(&t, &v))
        .transpose()
}

pub fn scan(s: &Snapshot, name: &str) -> io::Result<Vec<Vec<Value>>> {
    let t = table(s.get_ns(crate::REL | CATALOG as u128), name)?;
    let lo = u64::from(t.id) << 32;
    s.range_ns(crate::REL, lo, lo | u64::from(u32::MAX))
        .into_iter()
        .map(|(_, v)| decode(&t, &v))
        .collect()
}

// Logical table identity is its name and schema, not its branch-local ID.
pub(crate) fn merge_schema_rows(
    base: &Snapshot,
    ours: &Snapshot,
    theirs: &Snapshot,
    resolution: crate::Resolution,
) -> io::Result<MergedRows> {
    use std::collections::{BTreeMap, BTreeSet};
    let original = tables(base)?;
    let mut target = tables(ours)?;
    let source = tables(theirs)?;
    for t in &original {
        for side in [&target, &source] {
            if !side
                .iter()
                .any(|x| x.name == t.name && x.columns == t.columns)
            {
                return Err(bad());
            }
        }
    }
    let mut rows = Vec::new();
    fn records(s: &Snapshot, t: Option<&Table>) -> io::Result<BTreeMap<u32, Vec<u8>>> {
        let mut out = BTreeMap::new();
        if let Some(t) = t {
            let lo = u64::from(t.id) << 32;
            for (k, v) in s.range_ns(crate::REL, lo, lo | u64::from(u32::MAX)) {
                let row = decode(t, &v)?;
                if row.first() != Some(&Value::Int((k as u32) as i64)) {
                    return Err(bad());
                }
                out.insert(k as u32, v.to_vec());
            }
        }
        Ok(out)
    }
    for t in &source {
        let existing = target.iter().find(|x| x.name == t.name).cloned();
        let id = if let Some(x) = &existing {
            if x.columns != t.columns {
                return Err(io::Error::other("incompatible schema definitions"));
            }
            x.id
        } else {
            let id = target
                .iter()
                .map(|x| x.id)
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .filter(|x| *x < u32::MAX)
                .ok_or_else(bad)?;
            let mut new = t.clone();
            new.id = id;
            target.push(new);
            id
        };
        let a = records(base, original.iter().find(|x| x.name == t.name))?;
        let b = records(ours, existing.as_ref())?;
        let c = records(theirs, Some(t))?;
        let keys: BTreeSet<_> = a.keys().chain(b.keys()).chain(c.keys()).copied().collect();
        for pk in keys {
            let (x, y, z) = (a.get(&pk), b.get(&pk), c.get(&pk));
            if y == z || z == x {
                continue;
            }
            if y != x {
                match resolution {
                    crate::Resolution::Reject => {
                        return Err(io::Error::other(format!(
                            "merge conflict in {} at {}",
                            t.name, pk
                        )))
                    }
                    crate::Resolution::Ours => continue,
                    crate::Resolution::Theirs => {}
                }
            }
            let v = z.ok_or_else(bad)?;
            rows.push(((u64::from(id) << 32) | u64::from(pk), v.clone()));
        }
    }
    let mut out = Vec::new();
    target.sort_by_key(|t| t.id);
    for t in target {
        out.extend(t.id.to_le_bytes());
        write_string(&mut out, &t.name)?;
        out.extend(
            u32::try_from(t.columns.len())
                .map_err(|_| bad())?
                .to_le_bytes(),
        );
        for (n, ty) in t.columns {
            write_string(&mut out, &n)?;
            out.push(if ty == Type::Int { 0 } else { 1 });
        }
    }
    Ok((out, rows))
}

pub(crate) fn transaction_tables(tx: &Transaction) -> io::Result<Vec<Table>> {
    catalog(
        tx.get_ns(crate::REL | CATALOG as u128)
            .as_deref()
            .unwrap_or(&[]),
    )
}
pub(crate) fn transaction_select(
    tx: &Transaction,
    name: &str,
    id: i64,
) -> io::Result<Option<Vec<Value>>> {
    let t = table(tx.get_ns(crate::REL | CATALOG as u128), name)?;
    tx.get_ns(crate::REL | key(&t, id)? as u128)
        .map(|v| decode(&t, &v))
        .transpose()
}

pub(crate) fn transaction_scan(tx: &Transaction, name: &str) -> io::Result<Vec<Vec<Value>>> {
    let t = table(tx.get_ns(crate::REL | CATALOG as u128), name)?;
    let lo = u64::from(t.id) << 32;
    tx.range_ns(crate::REL, lo, lo | u64::from(u32::MAX))
        .into_iter()
        .map(|(_, v)| decode(&t, &v))
        .collect()
}

pub(crate) fn validate_transaction(tx: &Transaction) -> io::Result<()> {
    let tables = transaction_tables(tx)?;
    let mut ids = std::collections::BTreeMap::new();
    let mut names = std::collections::BTreeSet::new();
    for (i, t) in tables.iter().enumerate() {
        let mut cols = std::collections::BTreeSet::new();
        if t.id as usize != i + 1
            || t.id == u32::MAX
            || t.name.is_empty()
            || !names.insert(&t.name)
            || t.columns.first().map(|x| &x.1) != Some(&Type::Int)
            || t.columns
                .iter()
                .any(|(n, _)| n.is_empty() || !cols.insert(n))
        {
            return Err(bad());
        }
        ids.insert(t.id, t);
    }
    for (k, v) in tx.range_ns(crate::REL, 0, u64::MAX - 1) {
        let t = ids.get(&((k >> 32) as u32)).ok_or_else(bad)?;
        let row = decode(t, &v)?;
        if row.first() != Some(&Value::Int((k as u32) as i64)) {
            return Err(bad());
        }
    }
    Ok(())
}
