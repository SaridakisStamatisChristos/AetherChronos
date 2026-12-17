mod crc;
pub mod disk_index;
mod journal;
pub mod pages;
pub mod query;
pub mod relational;
pub mod sql;
pub mod temporal;
mod tree;
use crc::crc;
use journal::*;
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use tree::*;
const REL: u128 = 1u128 << 64;
const TEMP: u128 = 2u128 << 64;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Chronos journal")
}
// Directory synchronization makes newly created files durable on Unix.
#[cfg(unix)]
fn sync_parent(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()
}
#[cfg(not(unix))]
fn sync_parent(_path: &Path) -> io::Result<()> {
    Ok(())
}
/// A raw-namespace change between two versions: key, before, after.
pub type RawChange = (u64, Option<Arc<[u8]>>, Option<Arc<[u8]>>);
const LIMIT: usize = 64 * 1024 * 1024;
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub id: u64,
    root: Link,
}
impl Snapshot {
    pub fn range(&self, lo: u64, hi: u64) -> Vec<(u64, Arc<[u8]>)> {
        self.range_ns(0, lo, hi)
    }
    fn range_ns(&self, ns: u128, lo: u64, hi: u64) -> Vec<(u64, Arc<[u8]>)> {
        fn visit(t: &Link, lo: u128, hi: u128, out: &mut Vec<(u64, Arc<[u8]>)>) {
            if let Some(n) = t {
                if n.key > lo {
                    visit(&n.left, lo, hi, out)
                }
                if n.key >= lo && n.key <= hi {
                    out.push((n.key as u64, n.value.bytes()))
                }
                if n.key < hi {
                    visit(&n.right, lo, hi, out)
                }
            }
        }
        let mut out = Vec::new();
        if lo <= hi {
            visit(&self.root, ns | lo as u128, ns | hi as u128, &mut out)
        }
        out
    }
    pub fn get(&self, key: u64) -> Option<Arc<[u8]>> {
        self.get_ns(key as u128)
    }
    fn get_ns(&self, key: u128) -> Option<Arc<[u8]>> {
        get(&self.root, key).map(|v| v.bytes())
    }
}
use std::collections::{BTreeMap, BTreeSet};
/// Journal-derived history held in memory.
///
/// The lock around it is only ever held for in-memory work, never across file
/// I/O, so snapshot readers are not delayed by durability.
struct State {
    index_path: Option<PathBuf>,
    deltas: Vec<Vec<(u128, Arc<StoredValue>)>>,
    versions: Vec<Snapshot>,
    parents: Vec<Vec<u64>>,
    branches: BTreeMap<String, u64>,
}
impl State {
    fn new() -> Self {
        Self {
            index_path: None,
            deltas: vec![vec![]],
            versions: vec![Snapshot { id: 0, root: None }],
            parents: vec![vec![]],
            branches: BTreeMap::from([("main".into(), 0)]),
        }
    }
    fn same_history(&self, other: &State) -> bool {
        self.parents == other.parents
            && self.branches == other.branches
            && self.deltas == other.deltas
            && self.index_path == other.index_path
    }
}
/// What readers need from the optional derived page index: a read-only
/// handle and the index root of every published version. Its lock is held only
/// to copy these out or to publish a new root, never across file I/O.
struct IndexState {
    disk: Option<Arc<disk_index::DiskIndex>>,
    /// Index roots of the versions indexed so far: a prefix of all versions.
    roots: Vec<u64>,
    pending: Option<PathBuf>,
}
/// A version waiting to be written to the page index.
struct IndexJob {
    id: u64,
    parent: u64,
    changes: Vec<(u128, Arc<StoredValue>)>,
}
#[derive(Default)]
struct IndexQueue {
    jobs: std::collections::VecDeque<IndexJob>,
    closed: bool,
}
/// The derived page index, maintained off the commit path.
///
/// Commits only enqueue their changes; a background thread writes them to the
/// index in commit order. Every version is resident in memory, so a read of a
/// version the index has not reached yet is simply served from memory.
struct Indexing {
    /// The page-index writer. Used by the background thread and, under the
    /// journal lock, by index rebuilds.
    writer: Mutex<Option<disk_index::DiskIndex>>,
    view: RwLock<IndexState>,
    queue: Mutex<IndexQueue>,
    /// Signalled when a job is queued or the queue is closed.
    work: std::sync::Condvar,
    /// Signalled after each job, for callers waiting for the index to catch up.
    progress: std::sync::Condvar,
}
impl Indexing {
    fn writer(&self) -> MutexGuard<'_, Option<disk_index::DiskIndex>> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn view(&self) -> RwLockReadGuard<'_, IndexState> {
        self.view.read().unwrap_or_else(PoisonError::into_inner)
    }
    fn view_mut(&self) -> RwLockWriteGuard<'_, IndexState> {
        self.view.write().unwrap_or_else(PoisonError::into_inner)
    }
    fn queue(&self) -> MutexGuard<'_, IndexQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Background loop: index queued versions in order until the queue closes.
    /// Versions that queued up while the previous batch was written are
    /// indexed together and written out with one write.
    fn run(&self) {
        loop {
            let jobs: Vec<IndexJob> = {
                let mut q = self.queue();
                while q.jobs.is_empty() && !q.closed {
                    q = self.work.wait(q).unwrap_or_else(PoisonError::into_inner);
                }
                if q.jobs.is_empty() {
                    return;
                }
                let n = q.jobs.len().min(256);
                q.jobs.drain(..n).collect()
            };
            self.apply(jobs);
            let _q = self.queue();
            self.progress.notify_all();
        }
    }
    fn apply(&self, jobs: Vec<IndexJob>) {
        let mut w = self.writer();
        let (mut next, enabled, mut roots) = {
            let ix = self.view();
            (ix.roots.len() as u64, ix.disk.is_some(), Vec::new())
        };
        let Some(d) = w.as_mut().filter(|_| enabled) else {
            return;
        };
        d.hold();
        let mut ok = true;
        for job in jobs {
            if job.id < next {
                // A rebuild already covered this version.
                continue;
            }
            let parent = job.parent as usize;
            let parent_root = if parent < next as usize - roots.len() {
                self.view().roots.get(parent).copied()
            } else {
                roots.get(parent + roots.len() - next as usize).copied()
            };
            // The index is derived: losing it never loses committed data.
            match parent_root.filter(|_| job.id == next) {
                Some(p) => match d.checkpoint_stored(job.id, p, &job.changes) {
                    Ok(r) => {
                        roots.push(r);
                        next += 1;
                    }
                    Err(_) => {
                        ok = false;
                        break;
                    }
                },
                None => {
                    ok = false;
                    break;
                }
            }
        }
        // Readers may only see roots whose pages have been written out.
        ok &= d.release().is_ok();
        let mut ix = self.view_mut();
        if ok {
            ix.roots.extend(roots);
        } else {
            *w = None;
            ix.disk = None;
        }
    }
}
/// What journal recovery removed from the end of the file on open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovery {
    /// Byte offset at which the journal was truncated.
    pub offset: u64,
    /// Number of bytes removed.
    pub bytes: u64,
    /// Where the removed bytes were preserved before truncation.
    pub quarantine: PathBuf,
}
/// An embedded temporal database.
///
/// Locks are always taken in the order `journal`, index writer, index view,
/// `state`, and an earlier lock is never acquired while a later one is held.
/// The index queue lock is only ever held alone or with the index view.
pub struct Database {
    journal: Mutex<Journal>,
    indexing: Arc<Indexing>,
    /// The background index writer, started when an index is attached.
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
    state: RwLock<State>,
    identity: Arc<()>,
    recovery: Option<Recovery>,
}
/// A deferred journal handle. Opening validates the file header and acquires the
/// database lock; replay is performed once when the caller requests the database.
pub struct DeferredDatabase {
    path: std::path::PathBuf,
    index: Option<std::path::PathBuf>,
    file: File,
}
impl DeferredDatabase {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.try_lock().map_err(|e| {
            io::Error::other(format!("database already locked or unavailable: {e}"))
        })?;
        initialise_header(&mut file, &path)?;
        Ok(Self {
            path,
            index: None,
            file,
        })
    }
    pub fn with_index(mut self, path: impl AsRef<Path>) -> Self {
        self.index = Some(path.as_ref().to_path_buf());
        self
    }
    pub fn activate(self) -> io::Result<Database> {
        let db = Database::replay_locked(&self.path, self.file)?;
        if let Some(path) = self.index {
            db.write_index().pending = Some(path);
        }
        Ok(db)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
}
pub struct Transaction {
    base: Snapshot,
    branch: String,
    identity: Arc<()>,
    writes: BTreeMap<u128, Arc<[u8]>>,
    appends: BTreeMap<u128, Vec<u8>>,
}
impl Transaction {
    pub fn rollback(self) {}
    pub fn get(&self, k: u64) -> Option<Arc<[u8]>> {
        self.get_ns(k as u128)
    }
    fn get_ns(&self, k: u128) -> Option<Arc<[u8]>> {
        {
            let old = self.writes.get(&k).cloned().or_else(|| self.base.get_ns(k));
            if let Some(suffix) = self.appends.get(&k) {
                let mut v = old.map_or_else(Vec::new, |v| v.to_vec());
                v.extend(suffix);
                Some(v.into())
            } else {
                old
            }
        }
    }
    pub fn put(&mut self, k: u64, v: Vec<u8>) {
        self.put_ns(k as u128, v)
    }
    fn put_ns(&mut self, k: u128, v: Vec<u8>) {
        self.appends.remove(&k);
        self.writes.insert(k, v.into());
    }
    fn append_ns(&mut self, k: u128, suffix: &[u8]) -> io::Result<()> {
        if suffix.is_empty() {
            return Ok(());
        }
        let base_len = self
            .writes
            .get(&k)
            .map(|v| v.len())
            .or_else(|| get(&self.base.root, k).map(|v| v.len))
            .unwrap_or(0);
        let pending = self.appends.get(&k).map_or(0, Vec::len);
        if base_len
            .checked_add(pending)
            .and_then(|n| n.checked_add(suffix.len()))
            .is_none_or(|n| n > LIMIT - 20)
        {
            return Err(bad());
        }
        self.appends.entry(k).or_default().extend_from_slice(suffix);
        Ok(())
    }
}
/// Every version reachable from `id` through parent links, as a membership table.
fn ancestors(s: &State, id: u64) -> Vec<bool> {
    let mut seen = vec![false; s.versions.len()];
    let mut stack = vec![id];
    while let Some(i) = stack.pop() {
        if !std::mem::replace(&mut seen[i as usize], true) {
            stack.extend(&s.parents[i as usize]);
        }
    }
    seen
}
/// The maximal common ancestors of `a` and `b`, in linear time.
///
/// Both ancestor sets are closed under taking parents, so their intersection is
/// too. A common ancestor is therefore non-maximal exactly when one of its
/// children is also common, and one pass over the common set finds them all.
fn merge_bases(s: &State, a: u64, b: u64) -> Vec<u64> {
    let (aa, bb) = (ancestors(s, a), ancestors(s, b));
    let common: Vec<bool> = aa.iter().zip(&bb).map(|(x, y)| *x && *y).collect();
    let mut dominated = vec![false; common.len()];
    for (j, _) in common.iter().enumerate().filter(|(_, c)| **c) {
        for &p in &s.parents[j] {
            dominated[p as usize] = true;
        }
    }
    (0..common.len())
        .filter(|&i| common[i] && !dominated[i])
        .map(|i| i as u64)
        .collect()
}
#[derive(Clone, Copy, Debug)]
pub enum Resolution {
    Reject,
    Ours,
    Theirs,
}
impl Drop for Database {
    fn drop(&mut self) {
        // Let the background indexer finish queued versions, then sync.
        {
            let mut q = self.indexing.queue();
            q.closed = true;
            self.indexing.work.notify_all();
            self.indexing.progress.notify_all();
        }
        let worker = self
            .worker
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(worker) = worker {
            let _ = worker.join();
        }
        let _ = self.sync_index();
    }
}
impl Database {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock().map_err(|e| {
            io::Error::other(format!("database already locked or unavailable: {e}"))
        })?;
        initialise_header(&mut file, path)?;
        Self::replay_locked(path, file)
    }
    /// Open without crash repair: any unreadable byte, including a torn final
    /// frame, is an error and the file is left untouched.
    pub fn open_strict(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.try_lock().map_err(|e| {
            io::Error::other(format!("database already locked or unavailable: {e}"))
        })?;
        initialise_header(&mut file, path)?;
        Self::replay_with(path, file, TailPolicy::Strict)
    }
    fn replay_locked(path: &Path, file: File) -> io::Result<Self> {
        Self::replay_with(path, file, TailPolicy::Recover)
    }
    fn replay_with(path: &Path, mut file: File, policy: TailPolicy) -> io::Result<Self> {
        let replayed = replay(&file, policy)?;
        let recovery = if replayed.damaged {
            Some(quarantine_tail(&mut file, path, replayed.valid_end)?)
        } else {
            None
        };
        let allocated = file.metadata()?.len();
        let versions = replayed.state.versions.len();
        Ok(Self {
            journal: Mutex::new(Journal {
                file,
                poisoned: false,
                end: replayed.valid_end,
                allocated,
            }),
            indexing: Arc::new(Indexing {
                writer: Mutex::new(None),
                view: RwLock::new(IndexState {
                    disk: None,
                    roots: vec![0; versions],
                    pending: None,
                }),
                queue: Mutex::new(IndexQueue::default()),
                work: Default::default(),
                progress: Default::default(),
            }),
            worker: Mutex::new(None),
            state: RwLock::new(replayed.state),
            identity: Arc::new(()),
            recovery,
        })
    }
    /// What crash recovery removed from the journal when this handle was opened.
    pub fn recovery(&self) -> Option<&Recovery> {
        self.recovery.as_ref()
    }
    fn read_state(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }
    fn write_state(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
    fn read_index(&self) -> RwLockReadGuard<'_, IndexState> {
        self.indexing.view()
    }
    fn write_index(&self) -> RwLockWriteGuard<'_, IndexState> {
        self.indexing.view_mut()
    }
    /// The journal, for writing. Refused after a failed write or a writer panic.
    fn writer(&self) -> io::Result<MutexGuard<'_, Journal>> {
        let j = self
            .journal
            .lock()
            .map_err(|_| io::Error::other("writer panicked; reopen required"))?;
        if j.poisoned {
            return Err(io::Error::other("reopen required"));
        }
        Ok(j)
    }
    /// The journal lock without the health check, for maintenance that only
    /// needs history to stay still.
    fn quiesce(&self) -> MutexGuard<'_, Journal> {
        self.journal.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Validate `frame`, make it durable, then publish it. The caller holds the
    /// journal lock and no other lock.
    fn submit(&self, j: &mut Journal, frame: &[u8]) -> io::Result<u64> {
        let entry = decode(&self.read_state(), frame)?;
        j.append(frame)?;
        if let Entry::Commit {
            id,
            parents,
            changes,
            ..
        } = &entry
        {
            self.checkpoint_index(*id, parents[0], changes);
        }
        let mut s = self.write_state();
        publish(&mut s, entry);
        Ok(s.versions.len() as u64 - 1)
    }
    /// Build index roots for all retained history. The caller holds the journal
    /// lock so that history cannot grow during the rebuild.
    ///
    /// The index is switched to deferred syncing first and synced once at the
    /// end, so a rebuild costs one sync rather than one per version.
    fn build_roots(&self, disk: &mut disk_index::DiskIndex) -> io::Result<Vec<u64>> {
        disk.defer_sync();
        let s = self.read_state();
        let mut roots = vec![0];
        for i in 1..s.versions.len() {
            let p = s.parents[i][0] as usize;
            roots.push(disk.checkpoint_stored(i as u64, roots[p], &s.deltas[i])?);
        }
        drop(s);
        disk.sync()?;
        Ok(roots)
    }
    /// Make every page the derived index has written durable. Commits do not
    /// sync the index (the journal can rebuild it), so call this before a
    /// planned shutdown to avoid rebuild work on the next open. Dropping the
    /// database does it too, on a best-effort basis.
    pub fn sync_index(&self) -> io::Result<()> {
        let _history = self.quiesce();
        self.wait_for_index();
        match self.indexer().as_mut() {
            Some(d) => d.sync(),
            None => Ok(()),
        }
    }
    fn indexer(&self) -> MutexGuard<'_, Option<disk_index::DiskIndex>> {
        self.indexing.writer()
    }
    /// Hand a new version to the background indexer. The caller holds the
    /// journal lock, so versions are queued in commit order.
    fn checkpoint_index(&self, id: u64, parent: u64, changes: &[(u128, Arc<StoredValue>)]) {
        {
            let mut ix = self.write_index();
            if ix.disk.is_none() {
                // No index: keep roots aligned with versions for a later attach.
                if ix.roots.len() as u64 == id {
                    ix.roots.push(0);
                }
                return;
            }
        }
        let mut q = self.indexing.queue();
        q.jobs.push_back(IndexJob {
            id,
            parent,
            changes: changes.to_vec(),
        });
        self.indexing.work.notify_one();
    }
    /// Wait until the background indexer has indexed version `i`, or the index
    /// has been disabled. Returns whether version `i` is indexed.
    fn wait_indexed(&self, i: usize) -> bool {
        let mut q = self.indexing.queue();
        loop {
            {
                let ix = self.read_index();
                if ix.disk.is_none() {
                    return false;
                }
                if ix.roots.len() > i {
                    return true;
                }
            }
            if q.closed {
                return false;
            }
            q = self
                .indexing
                .progress
                .wait(q)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
    /// Block until every committed version is in the page index (or the index
    /// is disabled). Reads never need this; it is for callers that want the
    /// index files to be complete, such as before copying them.
    pub fn wait_for_index(&self) {
        let latest = self.latest_id() as usize;
        self.wait_indexed(latest);
    }
    fn install_index(&self, disk: disk_index::DiskIndex, roots: Vec<u64>) -> io::Result<()> {
        let reader = Arc::new(disk.reader()?);
        {
            let mut w = self.indexer();
            *w = Some(disk);
            let mut ix = self.write_index();
            ix.disk = Some(reader);
            ix.pending = None;
            ix.roots = roots;
        }
        let mut worker = self.worker.lock().unwrap_or_else(PoisonError::into_inner);
        if worker.is_none() {
            let indexing = self.indexing.clone();
            *worker = Some(
                std::thread::Builder::new()
                    .name("chronos-indexer".into())
                    .spawn(move || indexing.run())?,
            );
        }
        Ok(())
    }
    pub fn rebuild_index_to(&self, path: impl AsRef<Path>) -> io::Result<()> {
        self.compact_index_to(&path)?;
        self.select_index(path)
    }
    pub fn open_managed(path: impl AsRef<Path>) -> io::Result<Self> {
        let db = Self::open(path)?;
        let selected = db.read_state().index_path.clone();
        if let Some(p) = selected {
            if let Err(e) = db.switch_index(&p) {
                if e.kind() != io::ErrorKind::InvalidData {
                    return Err(e);
                }
                let mut replacement = p.as_os_str().to_os_string();
                replacement.push(format!(
                    ".recovered-{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_err(io::Error::other)?
                        .as_nanos()
                ));
                db.rebuild_index_to(PathBuf::from(replacement))?;
            }
        }
        Ok(db)
    }
    pub fn open_indexed(path: impl AsRef<Path>, index_path: impl AsRef<Path>) -> io::Result<Self> {
        let db = Self::open(path)?;
        db.switch_index(index_path)?;
        Ok(db)
    }
    /// Open the authoritative journal immediately; defer index rebuilding until requested.
    pub fn open_lazy_indexed(
        path: impl AsRef<Path>,
        index_path: impl AsRef<Path>,
    ) -> io::Result<Self> {
        let db = Self::open(path)?;
        db.write_index().pending = Some(index_path.as_ref().to_path_buf());
        Ok(db)
    }
    pub fn ensure_index(&self) -> io::Result<()> {
        let _history = self.quiesce();
        let Some(path) = self.read_index().pending.clone() else {
            return Ok(());
        };
        let mut disk = disk_index::DiskIndex::open(path)?;
        let roots = self.build_roots(&mut disk)?;
        self.install_index(disk, roots)
    }
    /// Check that `id` names a published version and return it as an index.
    fn version_index(&self, id: u64) -> io::Result<usize> {
        let i = usize::try_from(id).map_err(|_| bad())?;
        if i >= self.read_state().versions.len() {
            return Err(bad());
        }
        Ok(i)
    }
    /// Run an indexed read. On failure retry once exclusively and, if it still
    /// fails, disable the derived index. `None` means the index is unavailable.
    fn indexed<T>(
        &self,
        i: usize,
        read: impl Fn(&disk_index::DiskIndex, u64) -> io::Result<T>,
    ) -> Option<T> {
        let (d, root) = {
            let ix = self.read_index();
            // A version the background indexer has not reached is read from memory.
            (ix.disk.clone()?, *ix.roots.get(i)?)
        };
        if let Ok(v) = read(&d, root).or_else(|_| read(&d, root)) {
            return Some(v);
        }
        let mut ix = self.write_index();
        if ix.disk.as_ref().is_some_and(|x| Arc::ptr_eq(x, &d)) {
            ix.disk = None;
        }
        None
    }
    /// Query valid time at an immutable transaction version, using the disk index
    /// when enabled and falling back to authoritative journal state on index failure.
    pub fn valid_at(&self, id: u64, key: u64, time: i64) -> io::Result<Option<Vec<u8>>> {
        let i = self.version_index(id)?;
        if let Some(v) = self.indexed(i, |d, root| d.temporal_at(root, key, time)) {
            return Ok(v);
        }
        let snap = self.read_state().versions[i].clone();
        temporal::valid_at(&snap, key, time)
    }
    pub fn disk_get(&self, id: u64, key: u64) -> io::Result<Option<Vec<u8>>> {
        if self.read_index().pending.is_some() {
            self.ensure_index()?;
        }
        let i = self.version_index(id)?;
        if !self.wait_indexed(i) {
            return Err(io::Error::other("index not enabled"));
        }
        let (d, root) = {
            let ix = self.read_index();
            let d = ix
                .disk
                .clone()
                .ok_or_else(|| io::Error::other("index not enabled"))?;
            (d, ix.roots[i])
        };
        d.get_ns(root, key as u128)
    }
    pub fn index_enabled(&self) -> bool {
        self.read_index().disk.is_some()
    }
    pub fn read_at(&self, id: u64, key: u64) -> io::Result<Option<Vec<u8>>> {
        self.read_ns(id, key as u128)
    }
    fn read_ns(&self, id: u64, key: u128) -> io::Result<Option<Vec<u8>>> {
        let i = self.version_index(id)?;
        if let Some(v) = self.indexed(i, |d, root| d.get_ns(root, key)) {
            return Ok(v);
        }
        Ok(self.read_state().versions[i]
            .get_ns(key)
            .map(|v| v.to_vec()))
    }
    pub fn export_snapshot(&self, id: u64, mut out: impl Write) -> io::Result<()> {
        let s = self.snapshot(id).ok_or_else(bad)?;
        let mut all = BTreeSet::new();
        keys(&s.root, &mut all);
        out.write_all(b"CHREXP02")?;
        out.write_all(&(all.len() as u64).to_le_bytes())?;
        for k in all {
            let v = s.get_ns(k).ok_or_else(bad)?;
            let mut b = Vec::new();
            encode(&mut b, k, &v)?;
            out.write_all(&b)?;
            out.write_all(&crc(&b).to_le_bytes())?;
        }
        Ok(())
    }
    pub fn import_snapshot(&self, branch: &str, mut input: impl Read) -> io::Result<u64> {
        let mut h = [0; 16];
        input.read_exact(&mut h)?;
        if &h[..8] != b"CHREXP02" {
            return Err(bad());
        }
        let count = u64::from_le_bytes(h[8..].try_into().unwrap());
        if count > (LIMIT / 20) as u64 {
            return Err(bad());
        }
        let mut tx = self.begin_branch(branch)?;
        let mut total = 0usize;
        for _ in 0..count {
            let mut head = [0; 20];
            input.read_exact(&mut head)?;
            let k = u128::from_le_bytes(head[..16].try_into().unwrap());
            if k >> 64 > 2 {
                return Err(bad());
            }
            let n = u32::from_le_bytes(head[16..].try_into().unwrap()) as usize;
            total = total
                .checked_add(head.len())
                .and_then(|size| size.checked_add(n))
                .ok_or_else(bad)?;
            if total > LIMIT - 300 || tx.writes.contains_key(&k) {
                return Err(bad());
            }
            let mut v = vec![0; n];
            input.read_exact(&mut v)?;
            let mut check = [0; 4];
            input.read_exact(&mut check)?;
            let mut b = head.to_vec();
            b.extend(&v);
            if crc(&b) != u32::from_le_bytes(check) {
                return Err(bad());
            }
            if k >> 64 == 2 {
                temporal::validate_bytes(&v)?;
            }
            tx.put_ns(k, v);
        }
        relational::validate_transaction(&tx)?;
        let mut tail = [0; 1];
        if input.read(&mut tail)? != 0 {
            return Err(bad());
        }
        self.commit(tx)
    }
    pub fn branches(&self) -> Vec<(String, u64)> {
        self.read_state()
            .branches
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
    /// Bytes of journal frames, excluding free space reserved for future commits.
    pub fn journal_bytes(&self) -> io::Result<u64> {
        Ok(self.quiesce().end)
    }
    pub fn lineage(&self, branch: &str) -> io::Result<Vec<u64>> {
        let s = self.read_state();
        let mut id = *s.branches.get(branch).ok_or_else(bad)?;
        let mut out = vec![id];
        while let Some(&p) = s.parents[id as usize].first() {
            id = p;
            out.push(id);
        }
        out.reverse();
        Ok(out)
    }
    /// Independently replay the journal and compare every historical delta and branch head.
    pub fn verify_replay(&self) -> io::Result<()> {
        let mut j = self.writer()?;
        let result = replay(&j.file, TailPolicy::Strict).and_then(|r| {
            if r.valid_end == j.end && r.state.same_history(&self.read_state()) {
                Ok(())
            } else {
                Err(bad())
            }
        });
        let seek = j.file.seek(SeekFrom::End(0));
        result.and(seek.map(|_| ()))
    }
    pub fn verify(&self) -> io::Result<()> {
        let s = self.read_state();
        for (i, snap) in s.versions.iter().enumerate() {
            if snap.id != i as u64 {
                return Err(bad());
            }
            fn check(t: &Link, lo: Option<u128>, hi: Option<u128>) -> io::Result<i32> {
                let Some(n) = t else { return Ok(0) };
                if lo.is_some_and(|k| n.key <= k) || hi.is_some_and(|k| n.key >= k) {
                    return Err(bad());
                }
                let l = check(&n.left, lo, Some(n.key))?;
                let r = check(&n.right, Some(n.key), hi)?;
                if (l - r).abs() > 1 || n.height != 1 + l.max(r) {
                    return Err(bad());
                }
                Ok(n.height)
            }
            check(&snap.root, None, None)?;
            if s.parents[i].iter().any(|p| *p >= i as u64) {
                return Err(bad());
            }
        }
        if s.branches.values().any(|id| *id >= s.versions.len() as u64) {
            return Err(bad());
        }
        Ok(())
    }
    /// Restore an independent journal without retaining the source index path.
    pub fn restore_to(&self, path: impl AsRef<Path>) -> io::Result<()> {
        self.compact_journal_to(path)
    }
    /// Restore and build an independent managed index. Never overwrite an existing destination.
    pub fn restore_indexed_to(
        &self,
        path: impl AsRef<Path>,
        index: impl AsRef<Path>,
    ) -> io::Result<()> {
        let path = path.as_ref();
        let index = index.as_ref();
        self.restore_to(path)?;
        let result = (|| {
            let restored = Self::open(path)?;
            restored.compact_index_to(index)?;
            if let Err(e) = restored.select_index(index) {
                drop(restored);
                let _ = std::fs::remove_file(index);
                return Err(e);
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(path);
        }
        result
    }
    pub fn compact_journal_to(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let mut j = self.writer()?;
        let path = path.as_ref();
        let mut out = OpenOptions::new().write(true).create_new(true).open(path)?;
        let end = j.end;
        let result = (|| {
            let file = &mut j.file;
            file.seek(SeekFrom::Start(8))?;
            out.write_all(MAGIC)?;
            let mut pos = 8u64;
            while pos < end {
                let mut head = [0; 8];
                file.read_exact(&mut head)?;
                let n = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
                if n > LIMIT {
                    return Err(bad());
                }
                let mut b = vec![0; n];
                file.read_exact(&mut b)?;
                if b.is_empty() || crc(&b) != u32::from_le_bytes(head[4..].try_into().unwrap()) {
                    return Err(bad());
                }
                pos += 8 + n as u64;
                if b[0] != 3 {
                    out.write_all(&head)?;
                    out.write_all(&b)?;
                }
            }
            out.sync_all()
        })();
        let seek = j.file.seek(SeekFrom::End(0));
        drop(out);
        if let Err(e) = result.and(seek.map(|_| ())) {
            let _ = std::fs::remove_file(path);
            return Err(e);
        }
        let validation = (|| {
            let copy = Self::open(path)?;
            copy.verify()?;
            let (cs, s) = (copy.read_state(), self.read_state());
            if cs.parents != s.parents || cs.branches != s.branches || cs.deltas != s.deltas {
                return Err(bad());
            }
            Ok(())
        })();
        if validation.is_err() {
            let _ = std::fs::remove_file(path);
        }
        validation?;
        sync_parent(path)
    }
    pub fn backup_journal(&self, mut out: impl Write) -> io::Result<()> {
        let j = self.writer()?;
        (&j.file).seek(SeekFrom::Start(0))?;
        io::copy(&mut (&j.file).take(j.end), &mut out).map(|_| ())
    }
    pub fn compact_index_to(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let _history = self.quiesce();
        let path = path.as_ref();
        let reservation = OpenOptions::new().write(true).create_new(true).open(path)?;
        drop(reservation);
        let result = disk_index::DiskIndex::open(path)
            .and_then(|mut disk| self.build_roots(&mut disk).map(|_| ()));
        if result.is_err() {
            let _ = std::fs::remove_file(path);
        }
        result?;
        sync_parent(path)
    }
    pub fn switch_index(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let _history = self.quiesce();
        let mut disk = disk_index::DiskIndex::open(path)?;
        let roots = self.build_roots(&mut disk)?;
        self.install_index(disk, roots)
    }
    pub fn select_index(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let path = std::fs::canonicalize(path)?;
        let name = path.to_str().ok_or_else(bad)?;
        let mut j = self.writer()?;
        let mut disk = disk_index::DiskIndex::open(&path)?;
        let roots = self.build_roots(&mut disk)?;
        let mut frame = vec![3];
        frame.extend(name.as_bytes());
        self.submit(&mut j, &frame)?;
        self.install_index(disk, roots)
    }
    pub fn snapshot(&self, id: u64) -> Option<Snapshot> {
        self.read_state()
            .versions
            .get(usize::try_from(id).ok()?)
            .cloned()
    }
    pub fn latest_id(&self) -> u64 {
        self.read_state().versions.len() as u64 - 1
    }
    pub fn branch_snapshot(&self, branch: &str) -> Option<Snapshot> {
        let s = self.read_state();
        Some(s.versions[*s.branches.get(branch)? as usize].clone())
    }
    pub fn current(&self) -> Snapshot {
        self.branch_snapshot("main")
            .expect("the main branch always exists")
    }
    pub fn begin(&self) -> Transaction {
        self.begin_branch("main")
            .expect("the main branch always exists")
    }
    pub fn begin_branch(&self, branch: &str) -> io::Result<Transaction> {
        Ok(Transaction {
            base: self.branch_snapshot(branch).ok_or_else(bad)?,
            branch: branch.into(),
            identity: self.identity.clone(),
            writes: BTreeMap::new(),
            appends: BTreeMap::new(),
        })
    }
    pub fn create_branch(&self, branch: &str, from: u64) -> io::Result<()> {
        let mut j = self.writer()?;
        {
            let s = self.read_state();
            if s.branches.contains_key(branch) || from >= s.versions.len() as u64 {
                return Err(bad());
            }
        }
        let mut b = header(1, branch)?;
        b.extend(from.to_le_bytes());
        self.submit(&mut j, &b).map(|_| ())
    }
    pub fn commit(&self, tx: Transaction) -> io::Result<u64> {
        if !Arc::ptr_eq(&self.identity, &tx.identity) {
            return Err(io::Error::other("foreign transaction"));
        }
        let mut j = self.writer()?;
        let b = self.commit_frame(tx)?;
        self.submit(&mut j, &b)
    }
    /// Encode a transaction against the current branch head, rejecting write
    /// conflicts. The caller holds the journal lock, so the head cannot move.
    fn commit_frame(&self, tx: Transaction) -> io::Result<Vec<u8>> {
        let s = self.read_state();
        let parent = *s.branches.get(&tx.branch).ok_or_else(bad)?;
        let current = &s.versions[parent as usize];
        if parent != tx.base.id {
            for &k in tx.writes.keys().chain(tx.appends.keys()) {
                if !match (get(&current.root, k), get(&tx.base.root, k)) {
                    (None, None) => true,
                    (Some(a), Some(b)) => Arc::ptr_eq(&a, &b),
                    _ => false,
                } {
                    return Err(io::Error::other("write conflict"));
                }
            }
        }
        let mut appends = tx.appends;
        let mut edge = current.root.as_deref();
        let mut last_key = None;
        while let Some(n) = edge {
            last_key = Some(n.key);
            edge = n.right.as_deref();
        }
        // (key, is a suffix of the current value, bytes), in key order.
        let mut records: Vec<(u128, bool, Arc<[u8]>)> =
            Vec::with_capacity(tx.writes.len() + appends.len());
        for (k, v) in tx.writes {
            let v = if let Some(suffix) = appends.remove(&k) {
                let mut full = v.to_vec();
                full.extend(suffix);
                Arc::<[u8]>::from(full)
            } else {
                v
            };
            if v.len() > LIMIT - 20 {
                return Err(bad());
            }
            if let Some(old) = last_key
                .filter(|&max| k <= max)
                .and_then(|_| current.get_ns(k))
            {
                if v.len() > old.len() && v.starts_with(&old) {
                    records.push((k, true, Arc::from(&v[old.len()..])));
                    continue;
                }
            }
            records.push((k, false, v));
        }
        for (k, suffix) in appends {
            let existing = get(&current.root, k).is_some();
            records.push((k, existing, Arc::from(suffix)));
        }
        records.sort_unstable_by_key(|r| r.0);
        let mut b = header(5, &tx.branch)?;
        b.extend(parent.to_le_bytes());
        let mut previous = None;
        for (k, suffix, v) in &records {
            put_varint(&mut b, previous.map_or(*k, |p| k - p));
            put_varint(&mut b, ((v.len() as u128) << 1) | u128::from(*suffix));
            b.extend_from_slice(v);
            if b.len() > LIMIT {
                return Err(bad());
            }
            previous = Some(*k);
        }
        Ok(b)
    }
    pub fn merge(&self, source: &str, target: &str, resolution: Resolution) -> io::Result<u64> {
        let mut j = self.writer()?;
        let frame = self.merge_frame(source, target, resolution)?;
        self.submit(&mut j, &frame)
    }
    /// Encode a three-way merge of `source` into `target`. The caller holds the
    /// journal lock.
    fn merge_frame(
        &self,
        source: &str,
        target: &str,
        resolution: Resolution,
    ) -> io::Result<Vec<u8>> {
        let s = self.read_state();
        let a = *s.branches.get(target).ok_or_else(bad)?;
        let b = *s.branches.get(source).ok_or_else(bad)?;
        let [base] = merge_bases(&s, a, b)[..] else {
            return Err(io::Error::other("ambiguous merge base"));
        };
        let base = &s.versions[base as usize];
        let ours = &s.versions[a as usize];
        let theirs = &s.versions[b as usize];
        let (catalog, rows) = relational::merge_schema_rows(base, ours, theirs, resolution)?;
        let mut all = BTreeSet::new();
        changed_keys(&ours.root, &theirs.root, &mut all);
        let mut frame = header(2, target)?;
        frame.extend(a.to_le_bytes());
        frame.extend(b.to_le_bytes());
        if ours
            .get_ns(REL | u64::MAX as u128)
            .as_deref()
            .unwrap_or(&[])
            != catalog.as_slice()
        {
            encode(&mut frame, REL | u64::MAX as u128, &catalog)?;
        }
        for (k, v) in rows {
            encode(&mut frame, REL | k as u128, &v)?;
        }
        for k in all {
            if k >> 64 == 1 {
                continue;
            }
            let (x, y, z) = (base.get_ns(k), ours.get_ns(k), theirs.get_ns(k));
            if y == z || z == x {
                continue;
            }
            if y != x {
                match resolution {
                    Resolution::Reject => {
                        return Err(io::Error::other(format!("merge conflict at key {k}")))
                    }
                    Resolution::Ours => continue,
                    Resolution::Theirs => {}
                }
            }
            if let Some(v) = z {
                encode(&mut frame, k, &v)?;
            }
        }
        Ok(frame)
    }
    /// Compare all namespaces without conflating identical logical keys.
    pub fn diff_all(&self, a: u64, b: u64) -> io::Result<Vec<NamespaceChange>> {
        let a = self.snapshot(a).ok_or_else(bad)?;
        let b = self.snapshot(b).ok_or_else(bad)?;
        let mut all = BTreeSet::new();
        changed_keys(&a.root, &b.root, &mut all);
        let mut out = Vec::new();
        for k in all {
            let before = a.get_ns(k);
            let after = b.get_ns(k);
            if before != after {
                let namespace = match k >> 64 {
                    0 => Namespace::Raw,
                    1 => Namespace::Relational,
                    2 => Namespace::Temporal,
                    _ => return Err(bad()),
                };
                out.push(NamespaceChange {
                    namespace,
                    key: k as u64,
                    before,
                    after,
                });
            }
        }
        Ok(out)
    }
    /// Inclusive historical range on the first-parent lineage of a branch.
    pub fn history_range(
        &self,
        branch: &str,
        lo: u64,
        hi: u64,
        from: u64,
        until: u64,
    ) -> io::Result<Vec<HistoricalChange>> {
        if lo > hi || from > until || until > self.latest_id() {
            return Err(bad());
        }
        let mut out = Vec::new();
        let mut previous = None;
        for id in self.lineage(branch)? {
            if id > until {
                break;
            }
            let snap = self.snapshot(id).ok_or_else(bad)?;
            if id >= from {
                let mut keys_changed = BTreeSet::new();
                if let Some(ref old) = previous {
                    let old: &Snapshot = old;
                    changed_keys(&old.root, &snap.root, &mut keys_changed);
                } else {
                    keys(&snap.root, &mut keys_changed);
                }
                for k in keys_changed.range((lo as u128)..=(hi as u128)) {
                    let k = *k as u64;
                    let before = previous.as_ref().and_then(|old| old.get(k));
                    let after = snap.get(k);
                    if before != after {
                        out.push(HistoricalChange {
                            transaction: id,
                            key: k,
                            before,
                            after,
                        });
                    }
                }
            }
            previous = Some(snap);
        }
        Ok(out)
    }
    pub fn diff(&self, a: u64, b: u64) -> io::Result<Vec<RawChange>> {
        let a = self.snapshot(a).ok_or_else(bad)?;
        let b = self.snapshot(b).ok_or_else(bad)?;
        let mut all = BTreeSet::new();
        changed_keys(&a.root, &b.root, &mut all);
        Ok(all
            .into_iter()
            .filter(|k| *k >> 64 == 0)
            .filter_map(|k| {
                let k = k as u64;
                let x = a.get(k);
                let y = b.get(k);
                if x == y {
                    None
                } else {
                    Some((k, x, y))
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod append_journal_tests {
    use super::*;
    #[test]
    fn prefix_delta_replays() {
        let p = std::env::temp_dir().join(format!(
            "chronos-prefix-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut tx = db.begin();
        tx.put(7, vec![42; 4096]);
        db.commit(tx).unwrap();
        let before = db.journal_bytes().unwrap();
        let mut tx = db.begin();
        let mut v = vec![42; 4096];
        v.push(9);
        tx.put(7, v.clone());
        db.commit(tx).unwrap();
        assert!(db.journal_bytes().unwrap() - before < 100);
        drop(db);
        let db = Database::open(&p).unwrap();
        assert_eq!(db.current().get(7).unwrap().as_ref(), v.as_slice());
        assert_eq!(db.snapshot(1).unwrap().get(7).unwrap().len(), 4096);
        {
            let s = db.read_state();
            let old = get(&s.versions[1].root, 7).unwrap();
            let new = get(&s.versions[2].root, 7).unwrap();
            assert!(Arc::ptr_eq(new.prefix.as_ref().unwrap(), &old));
            assert!(Arc::ptr_eq(&s.deltas[2][0].1, &new));
            assert_eq!(new.suffix.len(), 1);
        }
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod namespace_tests {
    use super::*;
    #[test]
    fn namespaces_survive_index_merge_and_transfer() {
        let p = std::env::temp_dir().join(format!(
            "chronos-ns-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let idx = p.with_extension("idx");
        let db = Database::open_indexed(&p, &idx).unwrap();
        let mut tx = db.begin();
        tx.put(u64::MAX, b"raw catalog".to_vec());
        let k = (1u64 << 32) | 7;
        tx.put(k, b"raw row".to_vec());
        relational::create_table(&mut tx, "t", vec![("id".into(), relational::Type::Int)]).unwrap();
        relational::insert(&mut tx, "t", vec![relational::Value::Int(7)]).unwrap();
        temporal::assert_valid(
            &mut tx,
            k,
            temporal::Assertion {
                from: 0,
                until: 10,
                value: Some(b"temporal".to_vec()),
            },
        )
        .unwrap();
        let id = db.commit(tx).unwrap();
        db.create_branch("b", id).unwrap();
        let mut tx = db.begin_branch("b").unwrap();
        tx.put(k, b"changed".to_vec());
        db.commit(tx).unwrap();
        db.merge("b", "main", Resolution::Reject).unwrap();
        let check = |db: &Database| {
            let s = db.current();
            assert_eq!(s.get(u64::MAX).unwrap().as_ref(), b"raw catalog");
            assert_eq!(db.read_at(s.id, k).unwrap().unwrap(), b"changed");
            assert_eq!(
                relational::select_at(db, &s, "t", 7).unwrap(),
                Some(vec![relational::Value::Int(7)])
            );
            assert_eq!(
                temporal::valid_at(&s, k, 5).unwrap(),
                Some(b"temporal".to_vec())
            );
            assert_eq!(s.range(0, u64::MAX).len(), 2);
        };
        check(&db);
        let mut export = Vec::new();
        db.export_snapshot(db.current().id, &mut export).unwrap();
        db.import_snapshot("main", export.as_slice()).unwrap();
        check(&db);
        drop(db);
        let db = Database::open_indexed(&p, &idx).unwrap();
        check(&db);
        drop(db);
        std::fs::remove_file(p).unwrap();
        std::fs::remove_file(idx).unwrap();
    }
}

#[cfg(test)]
mod portable_restore_tests {
    use super::*;
    #[test]
    fn restore_has_independent_index_and_history() {
        let p = std::env::temp_dir().join(format!(
            "chronos-portable-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&p).unwrap();
        let src = p.join("source");
        let idx = p.join("source.idx");
        let dst = p.join("restored");
        let di = p.join("restored.idx");
        let db = Database::open(&src).unwrap();
        let mut tx = db.begin();
        tx.put(1, b"old".to_vec());
        db.commit(tx).unwrap();
        db.create_branch("b", 1).unwrap();
        let mut tx = db.begin_branch("b").unwrap();
        tx.put(1, b"branch".to_vec());
        db.commit(tx).unwrap();
        db.rebuild_index_to(&idx).unwrap();
        db.restore_indexed_to(&dst, &di).unwrap();
        assert!(db.restore_indexed_to(&dst, &di).is_err());
        let other = p.join("other");
        assert!(db.restore_indexed_to(&other, &di).is_err());
        assert!(!other.exists());
        drop(db);
        std::fs::remove_file(src).unwrap();
        std::fs::remove_file(idx).unwrap();
        let restored = Database::open_managed(&dst).unwrap();
        assert!(restored.index_enabled());
        assert_eq!(restored.disk_get(1, 1).unwrap().unwrap(), b"old");
        assert_eq!(
            restored
                .branch_snapshot("b")
                .unwrap()
                .get(1)
                .unwrap()
                .as_ref(),
            b"branch"
        );
        restored.verify().unwrap();
        drop(restored);
        std::fs::remove_dir_all(p).unwrap();
    }
}

#[cfg(test)]
mod append_transaction_tests {
    use super::*;
    #[test]
    fn append_conflict_rollback_and_recovery() {
        let p = std::env::temp_dir().join(format!(
            "chronos-append-tx-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut tx = db.begin();
        tx.append_ns(9, b"a").unwrap();
        tx.append_ns(9, b"b").unwrap();
        assert_eq!(tx.get(9).unwrap().as_ref(), b"ab");
        db.commit(tx).unwrap();
        let mut a = db.begin();
        let mut b = db.begin();
        a.append_ns(9, b"c").unwrap();
        b.append_ns(9, b"d").unwrap();
        db.commit(a).unwrap();
        assert!(db.commit(b).is_err());
        let mut tx = db.begin();
        tx.append_ns(9, b"x").unwrap();
        tx.rollback();
        let mut tx = db.begin();
        tx.put(9, b"new".to_vec());
        tx.append_ns(9, b"!").unwrap();
        db.commit(tx).unwrap();
        drop(db);
        let db = Database::open(&p).unwrap();
        assert_eq!(db.snapshot(1).unwrap().get(9).unwrap().as_ref(), b"ab");
        assert_eq!(db.snapshot(2).unwrap().get(9).unwrap().as_ref(), b"abc");
        assert_eq!(db.current().get(9).unwrap().as_ref(), b"new!");
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Namespace {
    Raw,
    Relational,
    Temporal,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceChange {
    pub namespace: Namespace,
    pub key: u64,
    pub before: Option<Arc<[u8]>>,
    pub after: Option<Arc<[u8]>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalChange {
    pub transaction: u64,
    pub key: u64,
    pub before: Option<Arc<[u8]>>,
    pub after: Option<Arc<[u8]>>,
}
#[cfg(test)]
mod historical_range_tests {
    use super::*;
    #[test]
    fn ranges_follow_lineage_and_diff_preserves_namespaces() {
        let p = std::env::temp_dir().join(format!(
            "chronos-range-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        let mut tx = db.begin();
        tx.put(7, b"old".to_vec());
        temporal::assert_valid(
            &mut tx,
            7,
            temporal::Assertion {
                from: 0,
                until: 10,
                value: Some(b"valid".to_vec()),
            },
        )
        .unwrap();
        db.commit(tx).unwrap();
        db.create_branch("b", 1).unwrap();
        let mut tx = db.begin_branch("b").unwrap();
        tx.put(7, b"branch".to_vec());
        db.commit(tx).unwrap();
        let mut tx = db.begin();
        tx.put(7, b"main".to_vec());
        tx.put(8, b"outside".to_vec());
        db.commit(tx).unwrap();
        let h = db.history_range("main", 7, 7, 2, 3).unwrap();
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].transaction, 3);
        assert_eq!(h[0].before.as_deref(), Some(b"old".as_slice()));
        assert_eq!(h[0].after.as_deref(), Some(b"main".as_slice()));
        let d = db.diff_all(0, 1).unwrap();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0].namespace, Namespace::Raw);
        assert_eq!(d[1].namespace, Namespace::Temporal);
        assert_eq!(d[0].key, d[1].key);
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

impl Transaction {
    fn range_ns(&self, ns: u128, lo: u64, hi: u64) -> Vec<(u64, Arc<[u8]>)> {
        if lo > hi {
            return Vec::new();
        }
        let mut rows: BTreeMap<u64, Arc<[u8]>> =
            self.base.range_ns(ns, lo, hi).into_iter().collect();
        let bounds = (ns | lo as u128)..=(ns | hi as u128);
        for (&k, _) in self.writes.range(bounds.clone()) {
            if let Some(v) = self.get_ns(k) {
                rows.insert(k as u64, v);
            }
        }
        for (&k, _) in self.appends.range(bounds) {
            if let Some(v) = self.get_ns(k) {
                rows.insert(k as u64, v);
            }
        }
        rows.into_iter().collect()
    }
}

#[cfg(test)]
mod import_validation_tests {
    use super::*;
    #[test]
    fn rejects_semantically_invalid_checksum_valid_imports() {
        let p = std::env::temp_dir().join(format!(
            "chronos-import-validation-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        fn frame(k: u128, v: &[u8]) -> Vec<u8> {
            let mut out = b"CHREXP02".to_vec();
            out.extend(1u64.to_le_bytes());
            let mut b = k.to_le_bytes().to_vec();
            b.extend((v.len() as u32).to_le_bytes());
            b.extend(v);
            out.extend(&b);
            out.extend(crc(&b).to_le_bytes());
            out
        }
        for (k, v) in [
            (TEMP | 7, vec![0; 20]),
            (REL | 7, vec![0; 8]),
            (REL | u64::MAX as u128, vec![0; 12]),
        ] {
            assert!(db.import_snapshot("main", frame(k, &v).as_slice()).is_err());
            assert_eq!(db.latest_id(), 0);
        }
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod replay_audit_tests {
    use super::*;
    #[test]
    fn replay_audit_preserves_live_writer() {
        let p = std::env::temp_dir().join(format!(
            "chronos-audit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p).unwrap();
        for i in 0..10 {
            let mut tx = db.begin();
            tx.put(i, vec![i as u8]);
            db.commit(tx).unwrap();
        }
        db.create_branch("b", 3).unwrap();
        let mut tx = db.begin_branch("b").unwrap();
        tx.put(99, b"branch".to_vec());
        db.commit(tx).unwrap();
        db.verify_replay().unwrap();
        let mut tx = db.begin();
        tx.put(100, b"after audit".to_vec());
        db.commit(tx).unwrap();
        db.verify_replay().unwrap();
        drop(db);
        let db = Database::open(&p).unwrap();
        db.verify_replay().unwrap();
        assert_eq!(db.current().get(100).unwrap().as_ref(), b"after audit");
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod deep_history_tests {
    use super::*;
    #[test]
    fn deep_prefix_chain_drops_on_small_stack() {
        std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let mut v = StoredValue::full(Arc::from(b"a".as_slice()));
                for i in 1..100_000 {
                    v = Arc::new(StoredValue {
                        prefix: Some(v),
                        suffix: Arc::from(b"b".as_slice()),
                        len: i + 1,
                        temporal_bounds: Default::default(),
                    });
                }
                assert_eq!(v.bytes().len(), 100_000);
                drop(v);
            })
            .unwrap()
            .join()
            .unwrap();
    }
}

#[cfg(test)]
mod crc_compatibility_tests {
    use super::*;
    #[test]
    fn ieee_crc_unchanged() {
        assert_eq!(crc(b"123456789"), 0xcbf43926);
        let mut b = Vec::new();
        for i in 0..8192 {
            b.push((i * 73 + 19) as u8);
            if i < 64 || i % 127 == 0 {
                let mut c = !0u32;
                for &v in &b {
                    c ^= v as u32;
                    for _ in 0..8 {
                        c = (c >> 1) ^ (0xedb88320 & 0u32.wrapping_sub(c & 1));
                    }
                }
                assert_eq!(crc(&b), !c);
            }
        }
    }
}

#[cfg(test)]
mod shared_index_tests {
    use super::*;
    #[test]
    fn parallel_indexed_snapshots() {
        let p = std::env::temp_dir().join(format!(
            "chronos-shared-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let q = p.with_extension("index");
        let db = Database::open_indexed(&p, &q).unwrap();
        let mut tx = db.begin();
        for k in 0..256u64 {
            tx.put(k, k.to_le_bytes().to_vec());
        }
        let id = db.commit(tx).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let db = &db;
                scope.spawn(move || {
                    for k in 0..256u64 {
                        assert_eq!(db.disk_get(id, k).unwrap(), Some(k.to_le_bytes().to_vec()));
                        assert_eq!(db.read_at(id, k).unwrap(), Some(k.to_le_bytes().to_vec()));
                    }
                });
            }
        });
        drop(db);
        std::fs::remove_file(p).unwrap();
        std::fs::remove_file(q).unwrap();
    }
}

#[cfg(test)]
mod lazy_index_tests {
    use super::*;
    #[test]
    fn deferred_index_includes_intervening_commits() {
        let p = std::env::temp_dir().join(format!(
            "chronos-lazy-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let q = p.with_extension("index");
        let db = Database::open_lazy_indexed(&p, &q).unwrap();
        assert!(!q.exists());
        let mut tx = db.begin();
        tx.put(1, b"lazy".to_vec());
        let id = db.commit(tx).unwrap();
        assert_eq!(db.read_at(id, 1).unwrap(), Some(b"lazy".to_vec()));
        assert!(!q.exists());
        assert_eq!(db.disk_get(id, 1).unwrap(), Some(b"lazy".to_vec()));
        assert!(q.exists());
        drop(db);
        std::fs::remove_file(p).unwrap();
        std::fs::remove_file(q).unwrap();
    }
}

#[cfg(test)]
mod deferred_journal_tests {
    use super::*;
    #[test]
    fn activation_retains_lock_and_replays() {
        let p = std::env::temp_dir().join(format!(
            "chronos-deferred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let db = Database::open(&p).unwrap();
            let mut tx = db.begin();
            tx.put(7, b"history".to_vec());
            db.commit(tx).unwrap();
        }
        let deferred = DeferredDatabase::open(&p).unwrap();
        assert!(Database::open(&p).is_err());
        let db = deferred.activate().unwrap();
        assert_eq!(db.read_at(1, 7).unwrap(), Some(b"history".to_vec()));
        assert!(Database::open(&p).is_err());
        drop(db);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod indexed_temporal_query_tests {
    use super::*;
    #[test]
    fn indexed_history_matches_snapshot_with_tombstones() {
        let p = std::env::temp_dir().join(format!(
            "chronos-temporal-query-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let idx = p.with_extension("idx");
        {
            let db = Database::open_indexed(&p, &idx).unwrap();
            for i in 0..12 {
                let mut tx = db.begin();
                temporal::assert_valid(
                    &mut tx,
                    7,
                    temporal::Assertion {
                        from: i,
                        until: i + 5,
                        value: if i % 3 == 0 {
                            None
                        } else {
                            Some(vec![i as u8; 256])
                        },
                    },
                )
                .unwrap();
                db.commit(tx).unwrap();
            }
            for id in 0..=12 {
                for t in -1..20 {
                    assert_eq!(
                        db.valid_at(id, 7, t).unwrap(),
                        temporal::valid_at(&db.snapshot(id).unwrap(), 7, t).unwrap()
                    );
                }
            }
        }
        {
            let db = Database::open_indexed(&p, &idx).unwrap();
            for id in 0..=12 {
                for t in -1..20 {
                    assert_eq!(
                        db.valid_at(id, 7, t).unwrap(),
                        temporal::valid_at(&db.snapshot(id).unwrap(), 7, t).unwrap()
                    );
                }
            }
        }
        std::fs::remove_file(p).unwrap();
        std::fs::remove_file(idx).unwrap();
    }
}

#[cfg(test)]
mod snapshot_length_tests {
    use super::*;

    #[test]
    fn oversized_record_is_rejected_before_reading_payload() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-snapshot-length-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&path)?;
        let before = db.journal_bytes()?;
        for size in [crate::LIMIT as u32, u32::MAX] {
            let mut input = b"CHREXP02".to_vec();
            input.extend(1u64.to_le_bytes());
            input.extend(0u128.to_le_bytes());
            input.extend(size.to_le_bytes());
            let err = db.import_snapshot("main", input.as_slice()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(db.latest_id(), 0);
            assert_eq!(db.journal_bytes()?, before);
        }
        drop(db);
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod bulk_avl_tests {
    use super::*;
    #[test]
    fn interleaved_updates_preserve_snapshots_and_avl_bounds() {
        fn validate(t: &Link, out: &mut Vec<u128>) -> i32 {
            let Some(n) = t else { return 0 };
            let l = validate(&n.left, out);
            out.push(n.key);
            let r = validate(&n.right, out);
            assert!((l - r).abs() <= 1);
            assert_eq!(n.height, 1 + l.max(r));
            n.height
        }
        let mut tree = None;
        let mut known = BTreeSet::new();
        for (start, step, count) in [
            (5000u128, 2u128, 1000u128),
            (0, 1, 4096),
            (4000, 3, 2000),
            (9999, 1, 501),
            (0, 5, 1700),
        ] {
            let old = tree.clone();
            let rows: Vec<_> = (0..count)
                .map(|i| {
                    (
                        start + i * step,
                        StoredValue::full(Arc::from(i.to_le_bytes().as_slice())),
                    )
                })
                .collect();
            tree = apply_sorted(&tree, &rows);
            let mut keys = Vec::new();
            validate(&old, &mut keys);
            assert!(keys.into_iter().eq(known.iter().copied()));
            for (k, v) in rows {
                known.insert(k);
                assert!(Arc::ptr_eq(&get(&tree, k).unwrap(), &v));
            }
            let mut keys = Vec::new();
            validate(&tree, &mut keys);
            assert!(keys.into_iter().eq(known.iter().copied()));
        }
    }
}

#[cfg(test)]
mod write_failure_tests {
    use super::*;
    #[test]
    fn failed_write_poisons_the_writer_and_publishes_nothing() -> io::Result<()> {
        let p = std::env::temp_dir().join(format!(
            "chronos-write-failure-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Database::open(&p)?;
        let mut t = db.begin();
        t.put(1, b"durable".to_vec());
        db.commit(t)?;
        // Windows locks are mandatory, so read the journal through the database.
        let mut durable = Vec::new();
        db.backup_journal(&mut durable)?;
        // Inject a write failure: swap in a read-only handle to the same file.
        db.journal.lock().unwrap().file = File::open(&p)?;
        let mut t = db.begin();
        t.put(2, b"lost".to_vec());
        assert!(db.commit(t).is_err());
        // Nothing was published and every later mutation is refused.
        assert_eq!(db.latest_id(), 1);
        assert!(db.current().get(2).is_none());
        let mut t = db.begin();
        t.put(3, b"refused".to_vec());
        assert!(db.commit(t).is_err());
        assert!(db.create_branch("b", 1).is_err());
        assert!(db.verify_replay().is_err());
        // Reads keep working, and the file holds exactly the durable prefix.
        assert_eq!(db.current().get(1).unwrap().as_ref(), b"durable");
        drop(db);
        // The file holds exactly the durable frames, then only reserved zeros.
        let file = std::fs::read(&p)?;
        assert_eq!(file[..durable.len()], durable[..]);
        assert!(file[durable.len()..].iter().all(|&b| b == 0));
        let db = Database::open(&p)?;
        assert!(db.recovery().is_none());
        assert_eq!(db.latest_id(), 1);
        drop(db);
        std::fs::remove_file(p)
    }
}
