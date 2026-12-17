//! Persistent AVL trees with structural sharing and prefix-linked values.
use super::*;

pub(crate) type Link = Option<Arc<Node>>;
#[derive(Debug)]
pub(crate) struct StoredValue {
    pub(crate) prefix: Option<Arc<StoredValue>>,
    pub(crate) suffix: Arc<[u8]>,
    pub(crate) len: usize,
    pub(crate) temporal_bounds: std::sync::OnceLock<Option<(i64, i64)>>,
}
impl StoredValue {
    pub(crate) fn full(v: Arc<[u8]>) -> Arc<Self> {
        Arc::new(Self {
            len: v.len(),
            prefix: None,
            suffix: v,
            temporal_bounds: Default::default(),
        })
    }
    pub(crate) fn bytes(&self) -> Arc<[u8]> {
        if self.prefix.is_none() {
            return self.suffix.clone();
        }
        let mut parts = vec![self.suffix.as_ref()];
        let mut p = self.prefix.as_deref();
        while let Some(x) = p {
            parts.push(&x.suffix);
            p = x.prefix.as_deref();
        }
        let mut out = Vec::with_capacity(self.len);
        for x in parts.into_iter().rev() {
            out.extend_from_slice(x);
        }
        out.into()
    }
}
// Release uniquely owned prefix chains iteratively to avoid stack overflow.
impl Drop for StoredValue {
    fn drop(&mut self) {
        let mut next = self.prefix.take();
        while let Some(prefix) = next {
            match Arc::try_unwrap(prefix) {
                Ok(mut value) => next = value.prefix.take(),
                Err(shared) => {
                    drop(shared);
                    break;
                }
            }
        }
    }
}
impl PartialEq for StoredValue {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other) || (self.len == other.len && self.bytes() == other.bytes())
    }
}
impl Eq for StoredValue {}
#[derive(Debug)]
pub(crate) struct Node {
    pub(crate) key: u128,
    pub(crate) value: Arc<StoredValue>,
    pub(crate) left: Link,
    pub(crate) right: Link,
    pub(crate) height: i32,
}
pub(crate) fn h(n: &Link) -> i32 {
    n.as_ref().map_or(0, |n| n.height)
}
pub(crate) fn node(k: u128, v: Arc<StoredValue>, l: Link, r: Link) -> Arc<Node> {
    Arc::new(Node {
        key: k,
        value: v,
        height: 1 + h(&l).max(h(&r)),
        left: l,
        right: r,
    })
}
pub(crate) fn left(n: Arc<Node>) -> Arc<Node> {
    let r = n.right.as_ref().unwrap();
    node(
        r.key,
        r.value.clone(),
        Some(node(n.key, n.value.clone(), n.left.clone(), r.left.clone())),
        r.right.clone(),
    )
}
pub(crate) fn right(n: Arc<Node>) -> Arc<Node> {
    let l = n.left.as_ref().unwrap();
    node(
        l.key,
        l.value.clone(),
        l.left.clone(),
        Some(node(
            n.key,
            n.value.clone(),
            l.right.clone(),
            n.right.clone(),
        )),
    )
}
pub(crate) fn put(t: &Link, k: u128, v: Arc<StoredValue>) -> Link {
    let Some(n) = t else {
        return Some(node(k, v, None, None));
    };
    let x = match k.cmp(&n.key) {
        std::cmp::Ordering::Less => {
            node(n.key, n.value.clone(), put(&n.left, k, v), n.right.clone())
        }
        std::cmp::Ordering::Greater => {
            node(n.key, n.value.clone(), n.left.clone(), put(&n.right, k, v))
        }
        _ => node(k, v, n.left.clone(), n.right.clone()),
    };
    balance(x)
}
pub(crate) fn balance(mut x: Arc<Node>) -> Link {
    if h(&x.left) - h(&x.right) > 1 {
        let l = x.left.as_ref().unwrap();
        if h(&l.right) > h(&l.left) {
            x = node(
                x.key,
                x.value.clone(),
                Some(left(l.clone())),
                x.right.clone(),
            );
        }
        x = right(x);
    } else if h(&x.right) - h(&x.left) > 1 {
        let r = x.right.as_ref().unwrap();
        if h(&r.left) > h(&r.right) {
            x = node(
                x.key,
                x.value.clone(),
                x.left.clone(),
                Some(right(r.clone())),
            );
        }
        x = left(x);
    }
    Some(x)
}
// Join ordered AVL trees around a pivot. Descending only the taller
// spine keeps rotations local and preserves untouched snapshot subtrees.
pub(crate) fn join_avl(l: Link, k: u128, v: Arc<StoredValue>, r: Link) -> Link {
    if h(&l) > h(&r) + 1 {
        let n = l.unwrap();
        let child = join_avl(n.right.clone(), k, v, r);
        return balance(node(n.key, n.value.clone(), n.left.clone(), child));
    }
    if h(&r) > h(&l) + 1 {
        let n = r.unwrap();
        let child = join_avl(l, k, v, n.left.clone());
        return balance(node(n.key, n.value.clone(), child, n.right.clone()));
    }
    Some(node(k, v, l, r))
}

pub(crate) fn apply_sorted(tree: &Link, rows: &[(u128, Arc<StoredValue>)]) -> Link {
    if rows.is_empty() {
        return tree.clone();
    }
    if rows.len() == 1 {
        return put(tree, rows[0].0, rows[0].1.clone());
    }
    if let Some(n) = tree {
        let i = rows.partition_point(|x| x.0 < n.key);
        let replace = rows.get(i).is_some_and(|x| x.0 == n.key);
        let value = if replace {
            rows[i].1.clone()
        } else {
            n.value.clone()
        };
        let l = apply_sorted(&n.left, &rows[..i]);
        let r = apply_sorted(&n.right, &rows[i + usize::from(replace)..]);
        return join_avl(l, n.key, value, r);
    }
    let i = rows.len() / 2;
    Some(node(
        rows[i].0,
        rows[i].1.clone(),
        apply_sorted(&None, &rows[..i]),
        apply_sorted(&None, &rows[i + 1..]),
    ))
}
pub(crate) fn get(t: &Link, k: u128) -> Option<Arc<StoredValue>> {
    let mut p = t.as_ref();
    while let Some(n) = p {
        match k.cmp(&n.key) {
            std::cmp::Ordering::Less => p = n.left.as_ref(),
            std::cmp::Ordering::Greater => p = n.right.as_ref(),
            _ => return Some(n.value.clone()),
        }
    }
    None
}
pub(crate) fn keys(t: &Link, out: &mut BTreeSet<u128>) {
    if let Some(n) = t {
        keys(&n.left, out);
        out.insert(n.key);
        keys(&n.right, out);
    }
}
pub(crate) fn changed_keys(a: &Link, b: &Link, out: &mut BTreeSet<u128>) {
    match (a, b) {
        (Some(x), Some(y)) if Arc::ptr_eq(x, y) => {}
        (Some(x), Some(y)) if x.key == y.key => {
            if x.value != y.value {
                out.insert(x.key);
            }
            changed_keys(&x.left, &y.left, out);
            changed_keys(&x.right, &y.right, out);
        }
        _ => {
            keys(a, out);
            keys(b, out);
        }
    }
}
