use crate::{Database, Snapshot, Transaction};
use std::io;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assertion {
    pub from: i64,
    pub until: i64,
    pub value: Option<Vec<u8>>,
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid temporal assertion")
}
fn scan<'a>(mut b: &'a [u8], mut visit: impl FnMut(i64, i64, Option<&'a [u8]>)) -> io::Result<()> {
    while !b.is_empty() {
        if b.len() < 21 {
            return Err(invalid());
        }
        let from = i64::from_le_bytes(b[..8].try_into().unwrap());
        let until = i64::from_le_bytes(b[8..16].try_into().unwrap());
        let tag = b[16];
        let n = u32::from_le_bytes(b[17..21].try_into().unwrap()) as usize;
        b = &b[21..];
        if from >= until || n > b.len() || tag > 1 || (tag == 0 && n != 0) {
            return Err(invalid());
        }
        visit(from, until, if tag == 1 { Some(&b[..n]) } else { None });
        b = &b[n..];
    }
    Ok(())
}
fn decode(b: &[u8]) -> io::Result<Vec<Assertion>> {
    let mut out = Vec::new();
    scan(b, |from, until, value| {
        out.push(Assertion {
            from,
            until,
            value: value.map(|v| v.to_vec()),
        })
    })?;
    Ok(out)
}
pub fn assert_valid(tx: &mut Transaction, key: u64, a: Assertion) -> io::Result<()> {
    if a.from >= a.until {
        return Err(invalid());
    }
    let v = a.value.as_deref().unwrap_or(&[]);
    let n = u32::try_from(v.len()).map_err(|_| invalid())?;
    let mut b = Vec::new();
    b.try_reserve_exact(21usize.checked_add(v.len()).ok_or_else(invalid)?)
        .map_err(|_| io::Error::other("temporal assertion allocation failed"))?;
    b.extend(a.from.to_le_bytes());
    b.extend(a.until.to_le_bytes());
    b.push(u8::from(a.value.is_some()));
    b.extend(n.to_le_bytes());
    b.extend(v);
    tx.append_ns(crate::TEMP | key as u128, &b)
}
pub fn assertions(s: &Snapshot, key: u64) -> io::Result<Vec<Assertion>> {
    match s.get_ns(crate::TEMP | key as u128) {
        Some(b) => decode(&b),
        None => Ok(Vec::new()),
    }
}
pub fn valid_at(s: &Snapshot, key: u64, time: i64) -> io::Result<Option<Vec<u8>>> {
    {
        let raw = crate::get(&s.root, crate::TEMP | key as u128);
        let mut p = raw.as_deref();
        let mut result = None;
        let mut found = false;
        while let Some(chunk) = p {
            let bounds = chunk.temporal_bounds.get_or_init(|| {
                let mut bounds: Option<(i64, i64)> = None;
                scan(&chunk.suffix, |l, r, _| {
                    bounds = Some(bounds.map_or((l, r), |(a, b)| (a.min(l), b.max(r))));
                })
                .ok()?;
                bounds
            });
            if bounds.is_some_and(|(l, r)| time < l || time >= r) {
                p = chunk.prefix.as_deref();
                continue;
            }
            let mut local = None;
            let mut matched = false;
            scan(&chunk.suffix, |from, until, value| {
                if from <= time && time < until {
                    matched = true;
                    local = value;
                }
            })?;
            if matched && !found {
                result = local.map(|v| v.to_vec());
                found = true;
            }
            p = chunk.prefix.as_deref();
        }
        Ok(result)
    }
}
pub(crate) fn transaction_valid_at(
    tx: &Transaction,
    key: u64,
    time: i64,
) -> io::Result<Option<Vec<u8>>> {
    valid_raw(tx.get_ns(crate::TEMP | key as u128), time)
}
fn valid_raw(raw: Option<std::sync::Arc<[u8]>>, time: i64) -> io::Result<Option<Vec<u8>>> {
    if let Some(b) = raw {
        let mut result = None;
        scan(&b, |from, until, value| {
            if from <= time && time < until {
                result = value;
            }
        })?;
        Ok(result.map(|v| v.to_vec()))
    } else {
        Ok(None)
    }
}
pub fn history(
    db: &Database,
    key: u64,
    from: u64,
    until: u64,
) -> io::Result<Vec<(u64, Vec<Assertion>)>> {
    if from > until || until > db.latest_id() {
        return Err(invalid());
    }
    let mut previous = if from == 0 {
        None
    } else {
        crate::get(
            &db.snapshot(from - 1).ok_or_else(invalid)?.root,
            crate::TEMP | key as u128,
        )
    };
    if let Some(b) = &previous {
        scan(&b.bytes(), |_, _, _| {})?;
    }
    let mut out = Vec::new();
    for id in from..=until {
        let raw = crate::get(
            &db.snapshot(id).ok_or_else(invalid)?.root,
            crate::TEMP | key as u128,
        );
        if raw == previous {
            continue;
        }
        let a = match &raw {
            Some(b) => decode(&b.bytes())?,
            None => Vec::new(),
        };
        if !(a.is_empty() && previous.as_ref().is_none_or(|b| b.len == 0)) {
            out.push((id, a));
        }
        previous = raw;
    }
    Ok(out)
}

pub fn branch_history(
    db: &Database,
    branch: &str,
    key: u64,
    from: u64,
    until: u64,
) -> io::Result<Vec<(u64, Vec<Assertion>)>> {
    if from > until || until > db.latest_id() {
        return Err(invalid());
    }
    let mut previous_raw: Option<std::sync::Arc<crate::StoredValue>> = None;
    let mut out = Vec::new();
    for id in db.lineage(branch)? {
        if id > until {
            break;
        }
        let snap = db.snapshot(id).ok_or_else(invalid)?;
        let raw = crate::get(&snap.root, crate::TEMP | key as u128);
        if raw == previous_raw {
            continue;
        }
        let a = match &raw {
            Some(v) => decode(&v.bytes())?,
            None => Vec::new(),
        };
        if id >= from && !(a.is_empty() && previous_raw.as_ref().is_none_or(|b| b.len == 0)) {
            out.push((id, a));
        }
        previous_raw = raw;
    }
    Ok(out)
}

/// Return disjoint effective intervals, applying later assertions first.
/// The result preserves tombstones and excludes unasserted gaps.
pub fn effective_intervals(
    s: &Snapshot,
    key: u64,
    from: i64,
    until: i64,
) -> io::Result<Vec<Assertion>> {
    effective_raw(s.get_ns(crate::TEMP | key as u128), from, until)
}
pub(crate) fn transaction_intervals(
    tx: &Transaction,
    key: u64,
    from: i64,
    until: i64,
) -> io::Result<Vec<Assertion>> {
    effective_raw(tx.get_ns(crate::TEMP | key as u128), from, until)
}
fn effective_raw(
    raw: Option<std::sync::Arc<[u8]>>,
    from: i64,
    until: i64,
) -> io::Result<Vec<Assertion>> {
    if from >= until {
        return Err(invalid());
    }
    let mut a = Vec::new();
    if let Some(b) = &raw {
        scan(b, |l, r, value| {
            if l < until && from < r {
                a.push((l, r, value));
            }
        })?;
    }
    let mut events = std::collections::BTreeMap::<i64, Vec<(bool, usize)>>::new();
    for (i, x) in a.iter().enumerate() {
        let l = x.0.max(from);
        let r = x.1.min(until);
        if l < r {
            events.entry(l).or_default().push((true, i));
            events.entry(r).or_default().push((false, i));
        }
    }
    let mut active = std::collections::BTreeSet::<usize>::new();
    let mut previous = from;
    let mut out: Vec<Assertion> = Vec::new();
    for (t, changes) in events {
        if previous < t {
            if let Some(&i) = active.last() {
                let x: &(i64, i64, Option<&[u8]>) = &a[i];
                if let Some(last) = out.last_mut() {
                    if last.until == previous && last.value.as_deref() == x.2 {
                        last.until = t;
                    } else {
                        out.push(Assertion {
                            from: previous,
                            until: t,
                            value: x.2.map(|v| v.to_vec()),
                        });
                    }
                } else {
                    out.push(Assertion {
                        from: previous,
                        until: t,
                        value: x.2.map(|v| v.to_vec()),
                    });
                }
            }
        }
        for (add, i) in changes {
            if add {
                active.insert(i);
            } else {
                active.remove(&i);
            }
        }
        previous = t;
    }
    Ok(out)
}

pub(crate) fn validate_bytes(b: &[u8]) -> io::Result<()> {
    scan(b, |_, _, _| {})
}

pub(crate) fn chunk_bounds(b: &[u8]) -> io::Result<Option<(i64, i64)>> {
    let mut bounds: Option<(i64, i64)> = None;
    scan(b, |l, r, _| {
        bounds = Some(bounds.map_or((l, r), |(a, z)| (a.min(l), z.max(r))))
    })?;
    Ok(bounds)
}
pub(crate) fn valid_bytes(b: &[u8], time: i64) -> io::Result<Option<Vec<u8>>> {
    let mut result = None;
    scan(b, |l, r, v| {
        if l <= time && time < r {
            result = v.map(|x| x.to_vec());
        }
    })?;
    Ok(result)
}

pub(crate) fn match_bytes(b: &[u8], time: i64) -> io::Result<(bool, Option<Vec<u8>>)> {
    let mut matched = false;
    let mut result = None;
    scan(b, |l, r, v| {
        if l <= time && time < r {
            matched = true;
            result = v.map(|x| x.to_vec());
        }
    })?;
    Ok((matched, result))
}

#[cfg(test)]
mod scan_tests {
    use super::*;
    #[test]
    fn rejects_truncated_history() {
        assert!(scan(&[0; 20], |_, _, _| {}).is_err());
    }
    #[test]
    fn empty_history_is_valid() {
        assert!(scan(&[], |_, _, _| panic!("unexpected assertion")).is_ok());
    }
}
