use crate::pages::{Pages, PAYLOAD};
use std::io;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid disk index")
}
fn num(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}
const FANOUT: usize = 160;
use std::sync::Arc;
#[derive(Default, Clone, Copy, Debug)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}
struct ClockCache {
    slots: Vec<Option<(u64, Arc<Node>, bool)>>,
    map: std::collections::BTreeMap<u64, usize>,
    hand: usize,
    stats: CacheStats,
}
impl ClockCache {
    fn new(cap: usize) -> Self {
        Self {
            slots: vec![None; cap],
            map: Default::default(),
            hand: 0,
            stats: Default::default(),
        }
    }
    fn get(&mut self, id: u64) -> Option<Arc<Node>> {
        if let Some(&i) = self.map.get(&id) {
            if let Some((_, n, used)) = &mut self.slots[i] {
                *used = true;
                self.stats.hits += 1;
                return Some(n.clone());
            }
        }
        self.stats.misses += 1;
        None
    }
    fn insert(&mut self, id: u64, n: Arc<Node>) {
        if self.map.contains_key(&id) {
            return;
        }
        loop {
            let i = self.hand;
            self.hand = (i + 1) % self.slots.len();
            match &mut self.slots[i] {
                Some((_, _, used)) if *used => {
                    *used = false;
                    continue;
                }
                _ => {}
            }
            if let Some((old, _, _)) = self.slots[i].take() {
                self.map.remove(&old);
                self.stats.evictions += 1;
            }
            self.slots[i] = Some((id, n, true));
            self.map.insert(id, i);
            break;
        }
    }
}

const STAGED: u64 = 1 << 63;
const INLINE: u64 = 1 << 62;
const SLOT: u64 = 1 << 61;
// Physical page offsets fit below bit 52. Tag compact eight-byte values
// separately from variable-length inline values and slotted references.
const WORD: u64 = 1 << 60;
const EMBEDDED: u64 = 1 << 59;
fn compact(v: &[u8]) -> Option<u64> {
    if v.len() <= 7 {
        return Some(inline(v));
    }
    let word = u64::from_le_bytes(v.try_into().ok()?);
    (word < WORD).then_some(WORD | word)
}
const SMALL: usize = 128;
fn inline(v: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    b[..v.len()].copy_from_slice(v);
    b[7] = 0x40 | v.len() as u8;
    u64::from_le_bytes(b)
}
fn inline_bytes(id: u64) -> io::Result<Vec<u8>> {
    let b = id.to_le_bytes();
    let n = (b[7] & 15) as usize;
    if n > 7 || b[7] != (0x40 | n as u8) || b[n..7].iter().any(|&x| x != 0) {
        return Err(bad());
    }
    Ok(b[..n].to_vec())
}
#[derive(Clone, Debug)]
enum Node {
    Leaf(Vec<(u128, u64)>),
    Internal(Vec<(u128, u64)>),
}
impl Node {
    fn entries(&self) -> &[(u128, u64)] {
        match self {
            Self::Leaf(v) | Self::Internal(v) => v,
        }
    }
    fn max(&self) -> io::Result<u128> {
        self.entries().last().map(|x| x.0).ok_or_else(bad)
    }
}
// Immutable slotted pages. Validate the entire directory once on admission,
// then use its offsets directly. Direct mapping bounds the cache to 4 MiB.
struct SlotPage {
    bytes: Vec<u8>,
    count: usize,
}

impl SlotPage {
    fn parse(bytes: Vec<u8>) -> io::Result<Self> {
        if bytes.len() < 2 {
            return Err(bad());
        }
        let count = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        let mut end = 2 + 4 * count;
        if count == 0 || count > 255 || end > bytes.len() {
            return Err(bad());
        }
        let page = Self { bytes, count };
        for i in 0..count {
            let (start, len) = page.entry(i);
            if start != end || !(8..=SMALL).contains(&len) {
                return Err(bad());
            }
            end += len;
        }
        if end != page.bytes.len() {
            return Err(bad());
        }
        Ok(page)
    }

    fn entry(&self, slot: usize) -> (usize, usize) {
        let i = 2 + 4 * slot;
        let b = &self.bytes[i..i + 4];
        (
            u16::from_le_bytes([b[0], b[1]]) as usize,
            u16::from_le_bytes([b[2], b[3]]) as usize,
        )
    }

    fn value(&self, slot: usize) -> io::Result<Vec<u8>> {
        if slot >= self.count {
            return Err(bad());
        }
        let (start, len) = self.entry(slot);
        Ok(self.bytes[start..start + len].to_vec())
    }
}
const SLOT_CACHE_SIZE: usize = 1024;
/// Unsynced page bytes after which a deferred index syncs anyway.
const DEFERRED_SYNC_BYTES: u64 = 64 << 20;
/// Decoded slot pages, tagged with their page id.
type SlotCache = std::sync::RwLock<Vec<Option<(u64, SlotPage)>>>;
pub struct DiskIndex {
    /// Decoded slot pages by page id. Pages are immutable, so the cache is
    /// shared with read handles.
    slots: Arc<SlotCache>,
    staged: Vec<Node>,
    staging: bool,
    small: Vec<Vec<u8>>,
    small_ids: Vec<u64>,
    cache: Arc<std::sync::Mutex<ClockCache>>,
    pages: Pages,
    recovery_pending: bool,
    /// When set, checkpoints are written but not synced; see `defer_sync`.
    deferred: bool,
    /// When set, checkpoint pages stay buffered until `release`.
    held: bool,
    checkpoints: std::collections::BTreeMap<(u64, u64), Vec<u64>>,
}
impl DiskIndex {
    pub fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        let pages = Pages::open(path)?;
        let recovery_pending = pages.count() != 0;
        let checkpoints = Default::default();
        Ok(Self {
            slots: Arc::new(std::sync::RwLock::new(
                (0..SLOT_CACHE_SIZE).map(|_| None).collect(),
            )),
            staged: Vec::new(),
            staging: false,
            small: Vec::new(),
            small_ids: Vec::new(),
            cache: Arc::new(std::sync::Mutex::new(ClockCache::new(4096))),
            pages,
            recovery_pending,
            deferred: false,
            held: false,
            checkpoints,
        })
    }
    /// A read-only view for concurrent readers. It sees every page written
    /// before a root is published, shares the node cache, and never stages.
    pub(crate) fn reader(&self) -> io::Result<Self> {
        Ok(Self {
            slots: self.slots.clone(),
            staged: Vec::new(),
            staging: false,
            small: Vec::new(),
            small_ids: Vec::new(),
            cache: self.cache.clone(),
            pages: self.pages.reader()?,
            recovery_pending: false,
            deferred: false,
            held: false,
            checkpoints: Default::default(),
        })
    }
    /// Write checkpoints without syncing them, for an index derived from an
    /// authoritative journal: a crash can only lose checkpoints, which replay
    /// rebuilds, and pages are checksummed and self-identifying, so a lost or
    /// torn page is detected rather than read. Pages are still synced every
    /// `DEFERRED_SYNC_BYTES` to bound rebuild work, and on `sync`.
    pub(crate) fn defer_sync(&mut self) {
        self.deferred = true;
    }
    /// Make every written page durable.
    pub(crate) fn sync(&mut self) -> io::Result<()> {
        self.pages.flush()
    }
    /// Buffer the pages of the following checkpoints instead of writing each
    /// one out, so a batch of versions costs one write. Their roots must not be
    /// handed to readers before `release`.
    pub(crate) fn hold(&mut self) {
        self.held = true;
    }
    /// Write out everything buffered since `hold`.
    pub(crate) fn release(&mut self) -> io::Result<()> {
        self.held = false;
        self.finish()
    }
    /// End a checkpoint: write its pages, and sync them unless deferred.
    fn finish(&mut self) -> io::Result<()> {
        if self.held {
            return Ok(());
        }
        if self.deferred && self.pages.unsynced_bytes() < DEFERRED_SYNC_BYTES {
            self.pages.write_out()
        } else {
            self.pages.flush()
        }
    }
    fn discover_checkpoints(&mut self) -> io::Result<()> {
        if !self.recovery_pending {
            return Ok(());
        }
        for id in 1..=self.pages.count() {
            match self.pages.kind_hint(id)? {
                11 => {
                    if let Ok((11, b)) = self.pages.read(id) {
                        if b.len() >= 20 && num(&b, 8) < id {
                            self.checkpoints
                                .entry((num(&b, 0), num(&b, 8)))
                                .or_default()
                                .push(id);
                        }
                    }
                    continue;
                }
                5 => {}
                _ => continue,
            }
            if let Ok((5, b)) = self.pages.read(id) {
                if b.len() == 24 {
                    let root = num(&b, 16);
                    if root < id {
                        self.checkpoints
                            .entry((num(&b, 0), num(&b, 8)))
                            .or_default()
                            .push(root);
                    }
                }
            }
        }
        self.recovery_pending = false;
        Ok(())
    }
    pub fn cache_stats(&self) -> CacheStats {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stats
    }
    fn node(&self, id: u64) -> io::Result<Node> {
        if id & STAGED != 0 {
            return self
                .staged
                .get((id & !STAGED) as usize)
                .cloned()
                .ok_or_else(bad);
        }
        Ok((*self.shared_node(id)?).clone())
    }

    fn shared_node(&self, id: u64) -> io::Result<Arc<Node>> {
        if let Some(node) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(id)
        {
            return Ok(node);
        }
        let page = id & !EMBEDDED;
        let (kind, bytes) = self.pages.read(page)?;
        let (leaf, width, body) = match kind {
            7 | 8 if page == id => (kind == 7, 24, bytes.as_slice()),
            11 if bytes.len() >= 20 => {
                // Checkpoint header, internal root and one child leaf share a page.
                let count = u16::from_le_bytes([bytes[16], bytes[17]]) as usize;
                let child = u16::from_le_bytes([bytes[18], bytes[19]]) as usize;
                let split = 20 + count * 16;
                if !(2..=FANOUT).contains(&count)
                    || child >= count
                    || split >= bytes.len()
                    || num(&bytes, 20 + child * 16 + 8) != (page | EMBEDDED)
                    || num(&bytes, 8) >= page
                {
                    return Err(bad());
                }
                if id == page {
                    (false, 16, &bytes[20..split])
                } else {
                    (true, 16, &bytes[split..])
                }
            }
            _ => return Err(bad()),
        };
        if body.is_empty() || body.len() % width != 0 || body.len() / width > FANOUT {
            return Err(bad());
        }
        let mut entries = Vec::with_capacity(body.len() / width);
        for chunk in body.chunks_exact(width) {
            let k = if width == 16 {
                num(chunk, 0) as u128
            } else {
                u128::from_le_bytes(chunk[..16].try_into().unwrap())
            };
            let p = num(chunk, width - 8);
            let invalid = if !leaf {
                let target = p & !EMBEDDED;
                target == 0 || (target >= page && !(kind == 11 && p == (page | EMBEDDED)))
            } else if p & STAGED != 0 {
                true
            } else if p & INLINE != 0 {
                inline_bytes(p).is_err()
            } else if p & SLOT != 0 {
                let target = (p & !SLOT) >> 8;
                target == 0 || target >= page
            } else {
                p & WORD == 0 && p >= page
            };
            if k >> 64 > 2
                || p == 0
                || invalid
                || entries.last().is_some_and(|x: &(u128, u64)| x.0 >= k)
            {
                return Err(bad());
            }
            entries.push((k, p));
        }
        let node = Arc::new(if leaf {
            Node::Leaf(entries)
        } else {
            Node::Internal(entries)
        });
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, node.clone());
        Ok(node)
    }
    fn save(&mut self, n: Node) -> io::Result<u64> {
        if n.entries().is_empty() || n.entries().len() > FANOUT {
            return Err(bad());
        }
        if self.staging {
            let id = STAGED | self.staged.len() as u64;
            self.staged.push(n);
            return Ok(id);
        }
        let mut b = Vec::with_capacity(n.entries().len() * 24);
        for (k, p) in n.entries() {
            b.extend(k.to_le_bytes());
            b.extend(p.to_le_bytes());
        }
        self.pages
            .append_buffered(if matches!(n, Node::Leaf(_)) { 7 } else { 8 }, &b)
    }
    fn insert_rec(&mut self, id: u64, k: u128, value: u64) -> io::Result<Vec<(u128, u64)>> {
        // A staged path belongs only to the current batch. Move its vectors
        // into the replacement instead of copying them for every inserted key.
        let n = if id == 0 {
            Node::Leaf(Vec::new())
        } else if self.staging && id & STAGED != 0 {
            let slot = self
                .staged
                .get_mut((id & !STAGED) as usize)
                .ok_or_else(bad)?;
            std::mem::replace(slot, Node::Leaf(Vec::new()))
        } else {
            self.node(id)?
        };
        let (leaf, mut v) = match n {
            Node::Leaf(v) => (true, v),
            Node::Internal(v) => (false, v),
        };
        if leaf {
            match v.binary_search_by_key(&k, |x| x.0) {
                Ok(i) => v[i].1 = value,
                Err(i) => v.insert(i, (k, value)),
            }
        } else {
            let i = v.partition_point(|x| x.0 < k).min(v.len() - 1);
            let replacement = self.insert_rec(v[i].1, k, value)?;
            v.splice(i..i + 1, replacement);
        }
        let right = if v.len() > FANOUT {
            Some(v.split_off(v.len() / 2))
        } else {
            None
        };
        let mut out = Vec::new();
        for part in std::iter::once(v).chain(right) {
            let max = part.last().ok_or_else(bad)?.0;
            let p = self.save(if leaf {
                Node::Leaf(part)
            } else {
                Node::Internal(part)
            })?;
            out.push((max, p));
        }
        Ok(out)
    }
    fn insert(&mut self, id: u64, k: u128, v: u64) -> io::Result<u64> {
        let parts = self.insert_rec(id, k, v)?;
        if parts.len() == 1 {
            Ok(parts[0].1)
        } else {
            self.save(Node::Internal(parts))
        }
    }
    pub(crate) fn checkpoint<'a>(
        &mut self,
        version: u64,
        parent: u64,
        entries: impl IntoIterator<Item = (u128, &'a [u8])>,
    ) -> io::Result<u64> {
        let entries: Vec<_> = entries.into_iter().collect();
        let mut unique = std::collections::BTreeSet::new();
        if entries
            .iter()
            .any(|(k, _)| *k >> 64 > 2 || !unique.insert(*k))
        {
            return Err(bad());
        }
        self.discover_checkpoints()?;
        let candidates = self
            .checkpoints
            .get(&(version, parent))
            .cloned()
            .unwrap_or_default();
        for root in candidates.into_iter().rev() {
            if self.matches_delta(parent, root, &entries).unwrap_or(false) {
                return Ok(root);
            }
        }
        let root = self.stage_batch(parent, entries.iter().copied())?;
        for &(k, v) in &entries {
            if self.get_ns(root, k)?.as_deref() != Some(v) {
                return Err(bad());
            }
        }
        let mut b = Vec::new();
        for n in [version, parent, root] {
            b.extend(n.to_le_bytes());
        }
        self.pages.append_buffered(5, &b)?;
        self.finish()?;
        self.checkpoints
            .entry((version, parent))
            .or_default()
            .push(root);
        Ok(root)
    }
    // Validate complete ordered trees before accepting a recovered checkpoint.
    fn collect(
        &mut self,
        id: u64,
        root: bool,
        depth: usize,
        out: &mut std::collections::BTreeMap<u128, u64>,
    ) -> io::Result<usize> {
        if depth > 64 {
            return Err(bad());
        }
        let n = self.node(id)?;
        let v = n.entries();
        if !root && v.len() < FANOUT / 2 {
            return Err(bad());
        }
        match n {
            Node::Leaf(v) => {
                for (k, p) in v {
                    if out.last_key_value().is_some_and(|(last, _)| *last >= k) {
                        return Err(bad());
                    }
                    out.insert(k, p);
                }
                Ok(0)
            }
            Node::Internal(v) => {
                if v.len() < 2 {
                    return Err(bad());
                }
                let mut height = None;
                for (k, p) in v {
                    let h = self.collect(p, false, depth + 1, out)?;
                    if height.is_some_and(|old| old != h)
                        || out.last_key_value().map(|x| *x.0) != Some(k)
                    {
                        return Err(bad());
                    }
                    height = Some(h);
                }
                Ok(height.ok_or_else(bad)? + 1)
            }
        }
    }
    fn matches_delta(
        &mut self,
        parent: u64,
        root: u64,
        entries: &[(u128, &[u8])],
    ) -> io::Result<bool> {
        let mut old = std::collections::BTreeMap::new();
        let mut new = std::collections::BTreeMap::new();
        if parent != 0 {
            self.collect(parent, true, 0, &mut old)?;
        }
        if root != 0 {
            self.collect(root, true, 0, &mut new)?;
        }
        for &(k, v) in entries {
            let Some(p) = new.remove(&k) else {
                return Ok(false);
            };
            if self.load_value(p)?.as_slice() != v {
                return Ok(false);
            }
            old.remove(&k);
        }
        if old.len() != new.len() {
            return Ok(false);
        }
        for (k, p) in old {
            let Some(&q) = new.get(&k) else {
                return Ok(false);
            };
            if p != q && self.load_value(p)? != self.load_value(q)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub fn range(&self, root: u64, lo: u64, hi: u64) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let mut out = Vec::new();
        if root == 0 || lo > hi {
            return Ok(out);
        }
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            match self.node(id)? {
                Node::Leaf(v) => {
                    for (k, p) in v {
                        if k >= lo as u128 && k <= hi as u128 {
                            out.push((k as u64, self.load_value(p)?));
                        }
                    }
                }
                Node::Internal(v) => {
                    let first = v.partition_point(|x| x.0 < lo as u128);
                    let last = v.partition_point(|x| x.0 < hi as u128);
                    if first < v.len() {
                        for &(_, p) in v[first..=last.min(v.len() - 1)].iter().rev() {
                            stack.push(p)
                        }
                    }
                }
            }
        }
        Ok(out)
    }
    pub fn put(&mut self, root: u64, k: u64, value: &[u8]) -> io::Result<u64> {
        self.put_batch(root, std::iter::once((k, value)))
    }
    pub fn put_batch<'a>(
        &mut self,
        mut root: u64,
        entries: impl IntoIterator<Item = (u64, &'a [u8])>,
    ) -> io::Result<u64> {
        root = self.stage_batch(root, entries.into_iter().map(|(k, v)| (k as u128, v)))?;
        self.pages.flush()?;
        Ok(root)
    }
    fn materialize(&mut self, id: u64) -> io::Result<u64> {
        if id & STAGED == 0 {
            return Ok(id);
        }
        let mut n = self.node(id)?;
        match &mut n {
            Node::Internal(v) => {
                for (_, p) in v {
                    *p = self.materialize(*p)?;
                }
            }
            Node::Leaf(v) => {
                for (_, p) in v {
                    if *p & STAGED != 0 {
                        *p = *self
                            .small_ids
                            .get((*p & !STAGED) as usize)
                            .ok_or_else(bad)?;
                    }
                }
            }
        }
        self.save(n)
    }
    fn stage_small(&mut self, value: &[u8]) -> u64 {
        if let Some(p) = compact(value) {
            return p;
        }
        let id = STAGED | self.small.len() as u64;
        self.small.push(value.to_vec());
        id
    }
    fn stage_batch<'a>(
        &mut self,
        mut root: u64,
        entries: impl IntoIterator<Item = (u128, &'a [u8])>,
    ) -> io::Result<u64> {
        let entries: std::collections::BTreeMap<_, _> = entries.into_iter().collect();
        self.staging = true;
        let result = (|| {
            if !entries.is_empty()
                && entries.values().all(|v| v.len() <= SMALL)
                && (root == 0
                    || self.shared_node(root)?.max()? < *entries.first_key_value().unwrap().0)
            {
                let rows: Vec<_> = entries
                    .into_iter()
                    .map(|(k, v)| (k, self.stage_small(v)))
                    .collect();
                return self.stage_compact(root, &rows);
            }
            for (k, v) in entries {
                root = self.put_buffered(root, k, v)?;
            }
            Ok(root)
        })();
        self.staging = false;
        let result = result.and_then(|id| {
            self.flush_small()?;
            self.materialize(id)
        });
        self.staged.clear();
        self.small.clear();
        self.small_ids.clear();
        result
    }
    // Value descriptors reference immutable older pages. A prefix extension
    // writes only the suffix and a descriptor, never another copy of the prefix.
    fn value_id(&self, mut root: u64, k: u128) -> io::Result<u64> {
        while root != 0 {
            let shared;
            let node = if root & STAGED != 0 {
                self.staged.get((root & !STAGED) as usize).ok_or_else(bad)?
            } else {
                shared = self.shared_node(root)?;
                shared.as_ref()
            };
            match node {
                Node::Leaf(v) => {
                    return Ok(v
                        .binary_search_by_key(&k, |x| x.0)
                        .ok()
                        .map_or(0, |i| v[i].1))
                }
                Node::Internal(v) => {
                    let i = v.partition_point(|x| x.0 < k);
                    if i == v.len() {
                        return Ok(0);
                    }
                    root = v[i].1;
                }
            }
        }
        Ok(0)
    }
    fn flush_small(&mut self) -> io::Result<()> {
        let mut i = 0;
        while i < self.small.len() {
            let start = i;
            let mut size = 2;
            while i < self.small.len()
                && i - start < 255
                && size + 4 + self.small[i].len() <= PAYLOAD
            {
                size += 4 + self.small[i].len();
                i += 1;
            }
            let count = i - start;
            if count == 0 {
                return Err(bad());
            }
            let mut b = vec![0; 2 + 4 * count];
            b[..2].copy_from_slice(&(count as u16).to_le_bytes());
            for (j, v) in self.small[start..i].iter().enumerate() {
                let off = b.len();
                b[2 + 4 * j..4 + 4 * j].copy_from_slice(&(off as u16).to_le_bytes());
                b[4 + 4 * j..6 + 4 * j].copy_from_slice(&(v.len() as u16).to_le_bytes());
                b.extend(v);
            }
            let page = self.pages.append_buffered(9, &b)?;
            if page >= SLOT >> 8 {
                return Err(bad());
            }
            for j in 0..count {
                self.small_ids.push(SLOT | (page << 8) | j as u64);
            }
        }
        Ok(())
    }
    fn store_chunks(&mut self, value: &[u8]) -> io::Result<u64> {
        let mut next = 0;
        for chunk in value.rchunks(PAYLOAD - 8) {
            let mut b = u64::to_le_bytes(next).to_vec();
            b.extend(chunk);
            next = self.pages.append_buffered(4, &b)?;
        }
        if next == 0 {
            next = self.pages.append_buffered(4, &0u64.to_le_bytes())?;
        }
        Ok(next)
    }
    fn load_value(&self, id: u64) -> io::Result<Vec<u8>> {
        if id & STAGED != 0 {
            return self
                .small
                .get((id & !STAGED) as usize)
                .cloned()
                .ok_or_else(bad);
        }
        if id & INLINE != 0 {
            return inline_bytes(id);
        }
        if id & (SLOT | WORD) == WORD {
            return Ok((id ^ WORD).to_le_bytes().to_vec());
        }
        if id & SLOT != 0 {
            let page = (id & !SLOT) >> 8;
            let slot = (id & 255) as usize;
            let bucket = page as usize % SLOT_CACHE_SIZE;
            if let Some((cached, data)) = &self.slots.read().unwrap()[bucket] {
                if *cached == page {
                    return data.value(slot);
                }
            }
            let (kind, bytes) = self.pages.read(page)?;
            if kind != 9 {
                return Err(bad());
            }
            let data = SlotPage::parse(bytes)?;
            let value = data.value(slot)?;
            self.slots.write().unwrap()[bucket] = Some((page, data));
            return Ok(value);
        }
        if id == 0 {
            return Err(bad());
        }
        let (kind, first) = self.pages.read(id)?;
        if kind == 4 && first.len() >= 8 && num(&first, 0) == 0 {
            return Ok(first[8..].to_vec());
        }

        // Validate the reachable DAG once before expanding it. Checked lengths prevent
        // tiny malicious descriptor graphs from triggering exponential materialization.
        let mut lengths = std::collections::BTreeMap::<u64, usize>::new();
        let mut stack = vec![(id, false)];
        while let Some((p, ready)) = stack.pop() {
            if p == 0 {
                return Err(bad());
            }
            if lengths.contains_key(&p) {
                continue;
            }
            let (t, b) = self.pages.read(p)?;
            let (own, children) = match t {
                4 if b.len() >= 8 => {
                    let next = num(&b, 0);
                    if next >= p || (next != 0 && b.len() == 8) {
                        return Err(bad());
                    }
                    (b.len() - 8, if next == 0 { vec![] } else { vec![next] })
                }
                6 | 10 if (t == 6 && b.len() == 16) || (t == 10 && b.len() == 32) => {
                    let a = num(&b, 0);
                    let z = num(&b, 8);
                    if a == 0 || z == 0 || a >= p || z >= p {
                        return Err(bad());
                    }
                    (0, vec![a, z])
                }
                _ => return Err(bad()),
            };
            if ready || children.is_empty() {
                let mut n = own;
                for c in children {
                    let m = *lengths.get(&c).ok_or_else(bad)?;
                    if matches!(t, 6 | 10) && m == 0 {
                        return Err(bad());
                    }
                    n = n
                        .checked_add(m)
                        .filter(|n| *n <= 64 * 1024 * 1024)
                        .ok_or_else(bad)?;
                }
                lengths.insert(p, n);
            } else {
                stack.push((p, true));
                for c in children {
                    if !lengths.contains_key(&c) {
                        stack.push((c, false));
                    }
                }
            }
        }
        let size = *lengths.get(&id).ok_or_else(bad)?;
        let mut out = Vec::new();
        out.try_reserve_exact(size).map_err(|_| bad())?;
        let mut stack = vec![id];
        while let Some(p) = stack.pop() {
            let (t, b) = self.pages.read(p)?;
            match t {
                4 => {
                    out.extend(&b[8..]);
                    let next = num(&b, 0);
                    if next != 0 {
                        stack.push(next)
                    }
                }
                6 | 10 => {
                    stack.push(num(&b, 8));
                    stack.push(num(&b, 0));
                }
                _ => return Err(bad()),
            }
        }
        if out.len() != size {
            return Err(bad());
        }
        Ok(out)
    }
    // Append sorted changes down the right spine. Fill complete nodes first,
    // leaving at least half a page for the final non-root sibling.
    fn pack_level(
        &mut self,
        entries: Vec<(u128, u64)>,
        leaf: bool,
    ) -> io::Result<Vec<(u128, u64)>> {
        let mut iter = entries.into_iter();
        let mut level = Vec::new();
        while iter.len() != 0 {
            let n = if iter.len() <= FANOUT {
                iter.len()
            } else {
                FANOUT.min(iter.len() - FANOUT / 2)
            };
            let part: Vec<_> = iter.by_ref().take(n).collect();
            let max = part.last().ok_or_else(bad)?.0;
            let node = if leaf {
                Node::Leaf(part)
            } else {
                Node::Internal(part)
            };
            level.push((max, self.save(node)?));
        }
        Ok(level)
    }

    fn append_level(&mut self, id: u64, rows: &[(u128, u64)]) -> io::Result<Vec<(u128, u64)>> {
        let node = if id == 0 {
            Node::Leaf(Vec::new())
        } else {
            self.node(id)?
        };
        match node {
            Node::Leaf(mut v) => {
                v.extend_from_slice(rows);
                self.pack_level(v, true)
            }
            Node::Internal(mut v) => {
                let (_, last) = v.pop().ok_or_else(bad)?;
                v.extend(self.append_level(last, rows)?);
                self.pack_level(v, false)
            }
        }
    }

    fn stage_compact(&mut self, parent: u64, rows: &[(u128, u64)]) -> io::Result<u64> {
        if rows.windows(2).all(|p| p[0].0 < p[1].0)
            && (parent == 0 || self.shared_node(parent)?.max()? < rows[0].0)
        {
            let mut level = self.append_level(parent, rows)?;
            while level.len() > 1 {
                level = self.pack_level(level, false)?;
            }
            return Ok(level[0].1);
        }
        let mut root = parent;
        for &(k, v) in rows {
            root = self.insert(root, k, v)?;
        }
        Ok(root)
    }

    // Reconstruct the expected path from journal changes and an already verified
    // parent. Unchanged subtrees must have the exact same immutable page IDs.
    fn matches_stage(&self, expected: u64, actual: u64) -> io::Result<bool> {
        if expected & STAGED == 0 {
            return Ok(expected == actual);
        }
        let node = self
            .staged
            .get((expected & !STAGED) as usize)
            .ok_or_else(bad)?;
        let loaded = self.shared_node(actual)?;
        match (node, loaded.as_ref()) {
            (Node::Leaf(a), Node::Leaf(b)) if a.len() == b.len() => {
                if a == b {
                    return Ok(true);
                }
                for (&(ka, pa), &(kb, pb)) in a.iter().zip(b) {
                    if ka != kb {
                        return Ok(false);
                    }
                    if pa != pb
                        && (pa & STAGED == 0 || self.load_value(pa)? != self.load_value(pb)?)
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Node::Internal(a), Node::Internal(b)) if a.len() == b.len() => {
                for (&(ka, pa), &(kb, pb)) in a.iter().zip(b) {
                    if ka != kb || !self.matches_stage(pa, pb)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    // For shallow trees combine a changed leaf, the root and checkpoint into
    // a single checksummed page. Older embedded leaves remain addressable.
    fn packed_root(&mut self, version: u64, parent: u64, staged: u64) -> io::Result<Option<u64>> {
        let Node::Internal(mut root) = self.node(staged)? else {
            return Ok(None);
        };
        if root.last().ok_or_else(bad)?.0 > u64::MAX as u128 {
            return Ok(None);
        }
        let Some(i) = root.iter().rposition(|x| x.1 & STAGED != 0) else {
            return Ok(None);
        };
        let Node::Leaf(mut leaf) = self.node(root[i].1)? else {
            return Ok(None);
        };
        if 20 + 16 * (root.len() + leaf.len()) > PAYLOAD {
            return Ok(None);
        }
        for (_, p) in &mut leaf {
            if *p & STAGED != 0 {
                *p = *self
                    .small_ids
                    .get((*p & !STAGED) as usize)
                    .ok_or_else(bad)?;
            }
        }
        for (j, (_, p)) in root.iter_mut().enumerate() {
            if i != j {
                *p = self.materialize(*p)?;
            }
        }
        let id = self.pages.count().checked_add(1).ok_or_else(bad)?;
        root[i].1 = id | EMBEDDED;
        let mut b = Vec::with_capacity(PAYLOAD);
        b.extend(version.to_le_bytes());
        b.extend(parent.to_le_bytes());
        b.extend((root.len() as u16).to_le_bytes());
        b.extend((i as u16).to_le_bytes());
        for (k, p) in root.into_iter().chain(leaf) {
            b.extend(u64::try_from(k).map_err(|_| bad())?.to_le_bytes());
            b.extend(p.to_le_bytes());
        }
        self.pages.append_buffered(11, &b).map(Some)
    }

    fn compact_checkpoint(
        &mut self,
        version: u64,
        parent: u64,
        rows: &[(u128, u64)],
    ) -> io::Result<u64> {
        self.staging = true;
        let staged = self.stage_compact(parent, rows);
        self.staging = false;
        let result = (|| {
            let staged = staged?;
            if let Some(candidates) = self.checkpoints.get(&(version, parent)) {
                for &root in candidates.iter().rev() {
                    if self.matches_stage(staged, root).unwrap_or(false) {
                        return Ok(root);
                    }
                }
                // Pre-existing formats or different split layouts require full validation.
                let values: Vec<_> = rows
                    .iter()
                    .map(|&(_, v)| self.load_value(v))
                    .collect::<io::Result<_>>()?;
                let entries: Vec<_> = rows
                    .iter()
                    .zip(&values)
                    .map(|(&(k, _), v)| (k, v.as_slice()))
                    .collect();
                for root in candidates.clone().into_iter().rev() {
                    if self.matches_delta(parent, root, &entries).unwrap_or(false) {
                        return Ok(root);
                    }
                }
            }
            self.flush_small()?;
            let root = if let Some(id) = self.packed_root(version, parent, staged)? {
                id
            } else {
                let id = self.materialize(staged)?;
                let mut b = Vec::with_capacity(24);
                for n in [version, parent, id] {
                    b.extend(n.to_le_bytes());
                }
                self.pages.append_buffered(5, &b)?;
                id
            };
            self.finish()?;
            self.checkpoints
                .entry((version, parent))
                .or_default()
                .push(root);
            Ok(root)
        })();
        self.staged.clear();
        result
    }

    // Journal replay may use an authenticated parent value and its exact suffix.
    pub(crate) fn checkpoint_stored(
        &mut self,
        version: u64,
        parent: u64,
        entries: &[(u128, Arc<crate::StoredValue>)],
    ) -> io::Result<u64> {
        self.discover_checkpoints()?;
        if !entries.is_empty()
            && entries
                .iter()
                .all(|(_, v)| v.prefix.is_none() && v.suffix.len() <= SMALL)
        {
            let rows: Vec<_> = entries
                .iter()
                .map(|(k, v)| (*k, self.stage_small(&v.suffix)))
                .collect();
            let result = self.compact_checkpoint(version, parent, &rows);
            self.small.clear();
            self.small_ids.clear();
            return result;
        }
        if self.checkpoints.contains_key(&(version, parent)) {
            let full: Vec<_> = entries.iter().map(|(k, v)| (*k, v.bytes())).collect();
            return self.checkpoint(version, parent, full.iter().map(|(k, v)| (*k, v.as_ref())));
        }
        let mut root = parent;
        self.staging = true;
        let result = (|| -> io::Result<u64> {
            for (k, v) in entries {
                let old = self.value_id(root, *k)?;
                if v.prefix.is_some() && old != 0 && old & (WORD | INLINE | SLOT | STAGED) == 0 {
                    let suffix = self.store_chunks(&v.suffix)?;
                    let mut b = old.to_le_bytes().to_vec();
                    b.extend(suffix.to_le_bytes());
                    let kind = if *k >> 64 == 2 {
                        if let Some((lo, hi)) = crate::temporal::chunk_bounds(&v.suffix)? {
                            b.extend(lo.to_le_bytes());
                            b.extend(hi.to_le_bytes());
                            10
                        } else {
                            6
                        }
                    } else {
                        6
                    };
                    let next = self.pages.append_buffered(kind, &b)?;
                    root = self.insert(root, *k, next)?;
                } else {
                    root = self.put_buffered(root, *k, &v.bytes())?;
                }
            }
            Ok(root)
        })();
        self.staging = false;
        let result = result.and_then(|id| {
            self.flush_small()?;
            self.materialize(id)
        });
        self.staged.clear();
        self.small.clear();
        self.small_ids.clear();
        let root = result?;
        let mut b = Vec::new();
        for n in [version, parent, root] {
            b.extend(n.to_le_bytes());
        }
        self.pages.append_buffered(5, &b)?;
        self.finish()?;
        self.checkpoints
            .entry((version, parent))
            .or_default()
            .push(root);
        Ok(root)
    }
    fn put_buffered(&mut self, root: u64, k: u128, value: &[u8]) -> io::Result<u64> {
        if value.len() > 64 * 1024 * 1024 {
            return Err(bad());
        }
        let existing = self.value_id(root, k)?;
        if existing != 0 && self.load_value(existing)?.as_slice() == value {
            return Ok(root);
        }
        if let Some(word) = compact(value) {
            return self.insert(root, k, word);
        }
        if value.len() <= SMALL {
            let id = STAGED | self.small.len() as u64;
            self.small.push(value.to_vec());
            return self.insert(root, k, id);
        }
        let old = existing;
        let next = if old != 0 && old & (WORD | INLINE | SLOT | STAGED) == 0 {
            let previous = self.load_value(old)?;
            if value == previous.as_slice() {
                old
            } else if value.starts_with(&previous) {
                let suffix = self.store_chunks(&value[previous.len()..])?;
                let mut b = old.to_le_bytes().to_vec();
                b.extend(suffix.to_le_bytes());
                self.pages.append_buffered(6, &b)?
            } else {
                self.store_chunks(value)?
            }
        } else {
            self.store_chunks(value)?
        };
        self.insert(root, k, next)
    }
    fn account_fragment(total: usize, len: usize) -> io::Result<usize> {
        if len == 0 {
            return Err(bad());
        }
        total
            .checked_add(len)
            .filter(|&n| n <= crate::LIMIT)
            .ok_or_else(bad)
    }

    pub(crate) fn temporal_at(
        &self,
        root: u64,
        key: u64,
        time: i64,
    ) -> io::Result<Option<Vec<u8>>> {
        let mut id = self.value_id(root, crate::TEMP | key as u128)?;
        if id == 0 {
            return Ok(None);
        }
        let mut total = 0;
        // The outer Option distinguishes a matching tombstone from no match.
        let mut hit = None;
        while id & (WORD | INLINE | SLOT | STAGED) == 0 {
            let (kind, bytes) = self.pages.read(id)?;
            let expected = match kind {
                6 => 16,
                10 => 32,
                _ => break,
            };
            if bytes.len() != expected {
                return Err(bad());
            }
            let parent = num(&bytes, 0);
            let suffix = num(&bytes, 8);
            if parent == 0 || suffix == 0 || parent >= id || suffix >= id {
                return Err(bad());
            }
            let raw = self.load_value(suffix)?;
            total = Self::account_fragment(total, raw.len())?;
            let bounds = crate::temporal::chunk_bounds(&raw)?.ok_or_else(bad)?;
            if kind == 10 && bounds != (num(&bytes, 16) as i64, num(&bytes, 24) as i64) {
                return Err(bad());
            }
            if hit.is_none() && bounds.0 <= time && time < bounds.1 {
                let (matched, value) = crate::temporal::match_bytes(&raw, time)?;
                if matched {
                    hit = Some(value);
                }
            }
            id = parent;
        }
        let base = self.load_value(id)?;
        // Empty standalone histories are valid, empty descriptor children are not.
        if total != 0 {
            Self::account_fragment(total, base.len())?;
        }
        if let Some(value) = hit {
            crate::temporal::validate_bytes(&base)?;
            return Ok(value);
        }
        crate::temporal::valid_bytes(&base, time)
    }
    pub fn get(&mut self, root: u64, k: u64) -> io::Result<Option<Vec<u8>>> {
        self.get_ns(root, k as u128)
    }
    pub(crate) fn get_ns(&self, root: u64, k: u128) -> io::Result<Option<Vec<u8>>> {
        let id = self.value_id(root, k)?;
        if id == 0 {
            Ok(None)
        } else {
            self.load_value(id).map(Some)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn historical_roots() {
        let p = std::env::temp_dir().join(format!(
            "chronos-index-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let (old, root) = {
            let mut d = DiskIndex::open(&p).unwrap();
            let mut root = 0;
            for k in 0..32 {
                root = d.put(root, k, &k.to_le_bytes()).unwrap();
            }
            let old = root;
            let large = vec![9; 10000];
            root = d
                .put_batch(root, [(15, large.as_slice()), (33, b"batch".as_slice())])
                .unwrap();
            (old, root)
        };
        let mut d = DiskIndex::open(&p).unwrap();
        for k in 0u64..32 {
            assert_eq!(d.get(old, k).unwrap(), Some(k.to_le_bytes().to_vec()));
        }
        assert_eq!(d.get(root, 15).unwrap(), Some(vec![9; 10000]));
        assert_eq!(d.get(root, 33).unwrap(), Some(b"batch".to_vec()));
        assert_eq!(d.get(old, 33).unwrap(), None);
        assert_eq!(d.get(root, 99).unwrap(), None);
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod prefix_pages_tests {
    use super::*;
    #[test]
    fn indexed_prefixes_share_pages() {
        let p = std::env::temp_dir().join(format!(
            "chronos-disk-prefix-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&p).unwrap();
        let mut v = vec![42; 65536];
        let first = d.put(0, 7, &v).unwrap();
        let before = d.pages.count();
        let mut root = first;
        let mut roots = vec![first];
        for i in 0..32u8 {
            v.push(i);
            root = d.put(root, 7, &v).unwrap();
            roots.push(root);
        }
        assert!(d.pages.count() - before <= 96);
        drop(d);
        let mut d = DiskIndex::open(&p).unwrap();
        for (i, root) in roots.into_iter().enumerate() {
            assert_eq!(d.get(root, 7).unwrap().unwrap(), v[..65536 + i]);
        }
        let mut branch = vec![42; 65536];
        branch.push(99);
        let br = d.put(first, 7, &branch).unwrap();
        assert_eq!(d.get(br, 7).unwrap(), Some(branch));
        assert_eq!(d.get(root, 7).unwrap(), Some(v));
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod checkpoint_recovery_tests {
    use super::*;
    #[test]
    fn rejects_valid_checksum_wrong_checkpoint_and_reuses_repair() {
        let p = std::env::temp_dir().join(format!(
            "chronos-checkpoint-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let (parent, wrong) = {
            let mut d = DiskIndex::open(&p).unwrap();
            let parent = d
                .checkpoint(1, 0, [(1, b"old".as_slice()), (2, b"stable".as_slice())])
                .unwrap();
            let wrong = d.put(parent, 2, b"wrong").unwrap();
            let mut b = Vec::new();
            for n in [2, parent, wrong] {
                b.extend(n.to_le_bytes());
            }
            d.pages.append(5, &b).unwrap();
            (parent, wrong)
        };
        let (root, count) = {
            let mut d = DiskIndex::open(&p).unwrap();
            let root = d.checkpoint(2, parent, [(1, b"new".as_slice())]).unwrap();
            assert_ne!(root, wrong);
            assert_eq!(d.get(root, 1).unwrap().unwrap(), b"new");
            assert_eq!(d.get(root, 2).unwrap().unwrap(), b"stable");
            assert_eq!(d.get(parent, 1).unwrap().unwrap(), b"old");
            (root, d.pages.count())
        };
        let mut d = DiskIndex::open(&p).unwrap();
        assert_eq!(
            d.checkpoint(2, parent, [(1, b"new".as_slice())]).unwrap(),
            root
        );
        assert_eq!(d.pages.count(), count);
        assert!(d
            .checkpoint(3, root, [(1, b"a".as_slice()), (1, b"b".as_slice())])
            .is_err());
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod malicious_value_tests {
    use super::*;
    #[test]
    fn rejects_exponential_descriptor_before_expansion() {
        let p = std::env::temp_dir().join(format!(
            "chronos-dag-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&p).unwrap();
        let mut id = d.store_chunks(b"x").unwrap();
        for _ in 0..27 {
            let mut b = id.to_le_bytes().to_vec();
            b.extend(id.to_le_bytes());
            id = d.pages.append_buffered(6, &b).unwrap();
        }
        assert!(d.load_value(id).is_err());
        let empty = d.store_chunks(b"").unwrap();
        assert_eq!(d.load_value(empty).unwrap(), b"");
        let a = d.store_chunks(b"abc").unwrap();
        let mut b = a.to_le_bytes().to_vec();
        b.extend(a.to_le_bytes());
        let twice = d.pages.append_buffered(6, &b).unwrap();
        assert_eq!(d.load_value(twice).unwrap(), b"abcabc");
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod packed_tree_tests {
    use super::*;
    #[test]
    fn splits_ranges_and_branch_roots() {
        let p = std::env::temp_dir().join(format!(
            "chronos-packed-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&p).unwrap();
        let values: Vec<_> = (0..1000u64).rev().map(|k| (k, k.to_le_bytes())).collect();
        let root = d
            .put_batch(0, values.iter().map(|(k, v)| (*k, v.as_slice())))
            .unwrap();
        let branch = d.put(root, 500, b"branch").unwrap();
        assert_eq!(
            d.get(root, 500).unwrap(),
            Some(500u64.to_le_bytes().to_vec())
        );
        assert_eq!(d.get(branch, 500).unwrap(), Some(b"branch".to_vec()));
        let range = d.range(root, 100, 200).unwrap();
        assert_eq!(range.len(), 101);
        assert!(range.windows(2).all(|w| w[0].0 + 1 == w[1].0));
        let mut map = std::collections::BTreeMap::new();
        d.collect(root, true, 0, &mut map).unwrap();
        assert_eq!(map.len(), 1000);
        drop(d);
        let mut d = DiskIndex::open(&p).unwrap();
        assert_eq!(d.get(branch, 500).unwrap(), Some(b"branch".to_vec()));
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod slotted_tests {
    use super::*;
    #[test]
    fn packed_small_values() {
        let p = std::env::temp_dir().join(format!(
            "chronos-slots-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&p).unwrap();
        let values: Vec<_> = (0..500u64)
            .map(|k| (k, vec![k as u8; (k % 129) as usize]))
            .collect();
        let root = d
            .put_batch(0, values.iter().map(|(k, v)| (*k, v.as_slice())))
            .unwrap();
        assert!(d.pages.count() < 50);
        let branch = d.put(root, 10, &vec![1; 9000]).unwrap();
        drop(d);
        let mut d = DiskIndex::open(&p).unwrap();
        for (k, v) in values {
            assert_eq!(d.get(root, k).unwrap(), Some(v));
        }
        assert_eq!(d.get(branch, 10).unwrap(), Some(vec![1; 9000]));
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod clock_tests {
    use super::*;
    #[test]
    fn clock_is_bounded_and_counts_hits() {
        let mut c = ClockCache::new(2);
        let n = Arc::new(Node::Leaf(vec![(1, 1)]));
        c.insert(1, n.clone());
        c.insert(2, n.clone());
        assert!(c.get(1).is_some());
        c.insert(3, n);
        assert_eq!(c.map.len(), 2);
        assert_eq!(c.stats.evictions, 1);
        assert_eq!(c.stats.hits, 1);
        assert!(c.get(99).is_none());
        assert_eq!(c.stats.misses, 1);
    }
}

#[cfg(test)]
mod coalescing_tests {
    use super::*;
    #[test]
    fn repeated_keys_and_noop_roots() {
        let p = std::env::temp_dir().join(format!(
            "chronos-coalesce-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&p).unwrap();
        let a = d
            .put_batch(0, [(1, b"first".as_slice()), (1, b"last".as_slice())])
            .unwrap();
        assert_eq!(d.get(a, 1).unwrap(), Some(b"last".to_vec()));
        let count = d.pages.count();
        let b = d.put(a, 1, b"last").unwrap();
        assert_eq!(a, b);
        assert_eq!(count, d.pages.count());
        drop(d);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod temporal_descriptor_tests {
    use super::*;

    #[test]
    fn history_budget_includes_base() {
        let used = DiskIndex::account_fragment(0, crate::LIMIT - 21).unwrap();
        assert_eq!(DiskIndex::account_fragment(used, 21).unwrap(), crate::LIMIT);
        assert!(DiskIndex::account_fragment(used, 22).is_err());
        assert!(DiskIndex::account_fragment(usize::MAX, 1).is_err());
    }

    #[test]
    fn reject_empty_children_even_after_a_tombstone_match() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-empty-child-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut disk = DiskIndex::open(&path)?;
        let empty = disk.store_chunks(&[])?;
        let mut tombstone = [0u8; 21];
        tombstone[8] = 1;
        let valid = disk.store_chunks(&tombstone)?;
        for (parent, suffix) in [(empty, valid), (valid, empty)] {
            let mut bytes = parent.to_le_bytes().to_vec();
            bytes.extend(suffix.to_le_bytes());
            let descriptor = disk.pages.append_buffered(6, &bytes)?;
            let root = disk.insert(0, crate::TEMP, descriptor)?;
            assert_eq!(
                disk.temporal_at(root, 0, 0).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        drop(disk);
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod packed_checkpoint_tests {
    use super::*;
    #[test]
    fn word_boundaries_and_variable_lengths() {
        for n in [0, 1, WORD - 1] {
            let bytes = n.to_le_bytes();
            assert_eq!(compact(&bytes), Some(WORD | n));
        }
        for n in [WORD, SLOT, INLINE, STAGED, u64::MAX] {
            assert_eq!(compact(&n.to_le_bytes()), None);
        }
        for n in 0..=7 {
            let v = vec![255; n];
            assert_eq!(inline_bytes(compact(&v).unwrap()).unwrap(), v);
        }
    }

    #[test]
    fn shared_leaf_history_survives_splits_reopen_and_mixed_values() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-packed-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut d = DiskIndex::open(&path)?;
        let rows: Vec<_> = (0..1000u64).map(|k| (k as u128, WORD | k)).collect();
        let first = d.compact_checkpoint(1, 0, &rows)?;
        let count = d.pages.count();
        let second = d.compact_checkpoint(2, first, &[(13, WORD | 99)])?;
        assert_eq!(d.pages.count(), count + 1);
        let third = d.compact_checkpoint(3, second, &[(900, WORD | 7)])?;
        let fourth = d.put(third, 500, &[255; 8])?;
        let count = d.pages.count();
        drop(d);
        let mut d = DiskIndex::open(&path)?;
        d.discover_checkpoints()?;
        assert_eq!(d.compact_checkpoint(1, 0, &rows)?, first);
        assert_eq!(d.compact_checkpoint(2, first, &[(13, WORD | 99)])?, second);
        assert_eq!(d.compact_checkpoint(3, second, &[(900, WORD | 7)])?, third);
        assert_eq!(d.pages.count(), count);
        for (root, x, y) in [
            (first, 13u64, 900u64),
            (second, 99, 900),
            (third, 99, 7),
            (fourth, 99, 7),
        ] {
            assert_eq!(d.get(root, 13)?, Some(x.to_le_bytes().to_vec()));
            assert_eq!(d.get(root, 900)?, Some(y.to_le_bytes().to_vec()));
        }
        assert_eq!(d.get(fourth, 500)?, Some(vec![255; 8]));
        assert_eq!(d.range(fourth, 0, 999)?.len(), 1000);
        drop(d);
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod slot_cache_tests {
    use super::*;
    #[test]
    fn reject_invalid_directory_before_serving_first_slot() {
        let mut bytes = vec![2, 0, 10, 0, 8, 0, 18, 0, 8, 0];
        bytes.extend([42; 16]);
        let page = SlotPage::parse(bytes.clone()).unwrap();
        assert_eq!(page.value(1).unwrap(), vec![42; 8]);
        assert!(page.value(2).is_err());
        bytes[6] = 17;
        assert!(SlotPage::parse(bytes).is_err());
    }

    #[test]
    fn mixed_width_checkpoints_reuse_pages_and_validate_changes() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-slotted-history-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut size = None;
        for _ in 0..2 {
            let mut d = DiskIndex::open(&path)?;
            let rows: Vec<_> = (0..640u128)
                .map(|k| {
                    let v = vec![k as u8; [1, 8, 17, 128][k as usize % 4]];
                    (k, crate::StoredValue::full(v.into()))
                })
                .collect();
            let root = d.checkpoint_stored(1, 0, &rows)?;
            let change = [(3, crate::StoredValue::full(vec![9; 64].into()))];
            let next = d.checkpoint_stored(2, root, &change)?;
            for (k, v) in &rows {
                assert_eq!(d.get_ns(root, *k)?.unwrap().as_slice(), v.suffix.as_ref());
            }
            assert_eq!(d.get_ns(next, 3)?, Some(vec![9; 64]));
            assert_eq!(d.get_ns(root, 3)?, Some(vec![3; 128]));
            assert_eq!(*size.get_or_insert(d.pages.count()), d.pages.count());
        }
        std::fs::remove_file(path)
    }
}
