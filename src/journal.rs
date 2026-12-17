//! The CHRONOS3 journal: frame encoding, validation, replay and crash recovery.
use super::*;

/// The authoritative journal. Its mutex serialises every mutation and is held
/// across write and fsync.
///
/// The file is grown ahead of use with written zeros, so a commit overwrites
/// space that is already allocated and its sync need not also commit a new file
/// size. Zeros after the last frame are free space, never data.
pub(crate) struct Journal {
    pub(crate) file: File,
    pub(crate) poisoned: bool,
    /// Offset just past the last frame: where the next frame goes.
    pub(crate) end: u64,
    /// Bytes of the file that exist on disk, frames and zeroed free space.
    pub(crate) allocated: u64,
}
/// Smallest step by which the journal file grows.
const GROWTH_MIN: u64 = 1 << 20;
/// Largest step by which the journal file grows.
const GROWTH_MAX: u64 = 64 << 20;
impl Journal {
    /// Make sure `need` bytes after `end` are allocated and zeroed on disk. The
    /// new size is synced before any frame is written into it, so a crash can
    /// only ever leave zeros there.
    fn reserve(&mut self, need: u64) -> io::Result<()> {
        let want = self.end + need;
        if want <= self.allocated {
            return Ok(());
        }
        let step = (self.allocated / 8).clamp(GROWTH_MIN, GROWTH_MAX);
        let target = want.max(self.allocated + step);
        let zeros = vec![0u8; GROWTH_MIN as usize];
        let mut at = self.allocated;
        while at < target {
            let n = (target - at).min(GROWTH_MIN) as usize;
            pages::write_at(&self.file, &zeros[..n], at)?;
            at += n as u64;
        }
        self.file.sync_all()?;
        self.allocated = target;
        Ok(())
    }
    /// Append one checksummed frame and make it durable. Any failure poisons the
    /// handle: the on-disk tail is then unknown and the database must be reopened.
    pub(crate) fn append(&mut self, b: &[u8]) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("reopen after failed write"));
        }
        if b.is_empty() || b.len() > LIMIT {
            return Err(bad());
        }
        let mut frame = Vec::with_capacity(8 + b.len());
        frame.extend((b.len() as u32).to_le_bytes());
        frame.extend(crc(b).to_le_bytes());
        frame.extend(b);
        let result = self.reserve(frame.len() as u64).and_then(|_| {
            pages::write_at(&self.file, &frame, self.end)?;
            self.file.sync_data()
        });
        if let Err(e) = result {
            self.poisoned = true;
            return Err(e);
        }
        self.end += frame.len() as u64;
        Ok(())
    }
}
/// A validated journal frame, ready to be published.
pub(crate) enum Entry {
    IndexPath(PathBuf),
    Branch {
        name: String,
        from: u64,
    },
    Commit {
        id: u64,
        branch: String,
        parents: Vec<u64>,
        root: Link,
        changes: Vec<(u128, Arc<StoredValue>)>,
    },
}
pub(crate) fn take<'a>(b: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    if n > b.len() {
        return Err(bad());
    }
    let (a, r) = b.split_at(n);
    *b = r;
    Ok(a)
}
pub(crate) fn u64read(b: &mut &[u8]) -> io::Result<u64> {
    Ok(u64::from_le_bytes(take(b, 8)?.try_into().unwrap()))
}
pub(crate) fn name(b: &mut &[u8]) -> io::Result<String> {
    let n = take(b, 1)?[0] as usize;
    let s = std::str::from_utf8(take(b, n)?).map_err(|_| bad())?;
    if s.is_empty() {
        return Err(bad());
    }
    Ok(s.to_owned())
}
pub(crate) fn header(tag: u8, branch: &str) -> io::Result<Vec<u8>> {
    if branch.is_empty() || branch.len() > 255 {
        return Err(bad());
    }
    let mut b = vec![tag, branch.len() as u8];
    b.extend(branch.as_bytes());
    Ok(b)
}
/// Validate a journal frame against the current state without changing it.
///
/// Every frame is decoded before it is written, so the journal never holds a
/// durable frame that replay would reject.
pub(crate) fn decode(s: &State, mut b: &[u8]) -> io::Result<Entry> {
    let tag = take(&mut b, 1)?[0];
    if tag == 3 {
        let p = std::str::from_utf8(b).map_err(|_| bad())?;
        if p.is_empty() {
            return Err(bad());
        }
        return Ok(Entry::IndexPath(p.into()));
    }
    let branch = name(&mut b)?;
    let parent = u64read(&mut b)?;
    let base = s
        .versions
        .get(usize::try_from(parent).map_err(|_| bad())?)
        .ok_or_else(bad)?;
    if tag == 1 {
        if !b.is_empty() || s.branches.contains_key(&branch) {
            return Err(bad());
        }
        return Ok(Entry::Branch {
            name: branch,
            from: parent,
        });
    }
    // 0: commit (legacy), 2: merge, 4: commit with suffix records (0.1.0),
    // 5: compact commit with delta-coded keys and variable-length sizes.
    if tag != 0 && tag != 2 && tag != 4 && tag != 5 {
        return Err(bad());
    }
    if s.branches.get(&branch) != Some(&parent) {
        return Err(bad());
    }
    let mut parents = vec![parent];
    if tag == 2 {
        let p = u64read(&mut b)?;
        if p >= s.versions.len() as u64 {
            return Err(bad());
        }
        parents.push(p);
    }
    let root = &base.root;
    let mut changes = Vec::new();
    let mut previous: Option<u128> = None;
    while !b.is_empty() {
        let (k, n, is_suffix) = if tag == 5 {
            // Keys are strictly ascending: the first is stored whole, each
            // later one as a non-zero difference from its predecessor.
            let delta = varint(&mut b)?;
            let k = match previous {
                None => delta,
                Some(_) if delta == 0 => return Err(bad()),
                Some(p) => p.checked_add(delta).ok_or_else(bad)?,
            };
            previous = Some(k);
            let size = varint(&mut b)?;
            let n = usize::try_from(size >> 1).map_err(|_| bad())?;
            (k, n, size & 1 == 1)
        } else {
            let k = u128::from_le_bytes(take(&mut b, 16)?.try_into().unwrap());
            let n = u32::from_le_bytes(take(&mut b, 4)?.try_into().unwrap()) as usize;
            if tag == 4 && n & 0x8000_0000 != 0 {
                (k, n & 0x7fff_ffff, true)
            } else {
                (k, n, false)
            }
        };
        if k >> 64 > 2 || n > LIMIT {
            return Err(bad());
        }
        let value: Arc<StoredValue> = if is_suffix {
            let suffix = take(&mut b, n)?;
            if suffix.is_empty() {
                return Err(bad());
            }
            let previous = get(root, k).ok_or_else(bad)?;
            let size = previous.len.checked_add(suffix.len()).ok_or_else(bad)?;
            if size > LIMIT - 20 {
                return Err(bad());
            }
            Arc::new(StoredValue {
                prefix: Some(previous),
                suffix: Arc::from(suffix),
                len: size,
                temporal_bounds: Default::default(),
            })
        } else {
            StoredValue::full(Arc::from(take(&mut b, n)?))
        };
        changes.push((k, value));
    }
    // Each journal key is unique, so all suffixes resolve against the parent.
    if !changes.windows(2).all(|p| p[0].0 < p[1].0) {
        changes.sort_unstable_by_key(|x| x.0);
        if changes.windows(2).any(|p| p[0].0 == p[1].0) {
            return Err(bad());
        }
    }
    Ok(Entry::Commit {
        id: s.versions.len() as u64,
        root: apply_sorted(root, &changes),
        branch,
        parents,
        changes,
    })
}
/// Publish a decoded entry. Infallible: all validation happened in `decode`.
pub(crate) fn publish(s: &mut State, e: Entry) {
    match e {
        Entry::IndexPath(p) => s.index_path = Some(p),
        Entry::Branch { name, from } => {
            s.branches.insert(name, from);
        }
        Entry::Commit {
            id,
            branch,
            parents,
            root,
            changes,
        } => {
            debug_assert_eq!(id, s.versions.len() as u64);
            s.deltas.push(changes);
            s.versions.push(Snapshot { id, root });
            s.parents.push(parents);
            s.branches.insert(branch, id);
        }
    }
}
/// Write the journal header to an empty file and make the new file durable.
pub(crate) fn initialise_header(file: &mut File, path: &Path) -> io::Result<()> {
    if file.metadata()?.len() == 0 {
        file.write_all(MAGIC)?;
        file.sync_all()?;
        sync_parent(path)?;
    }
    file.seek(SeekFrom::Start(0))?;
    let mut magic = [0; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(bad());
    }
    Ok(())
}
pub(crate) const MAGIC: &[u8; 8] = b"CHRONOS3";
/// How replay treats an unreadable end of the journal.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TailPolicy {
    /// Report the tail so the caller can quarantine and truncate it.
    Recover,
    /// Treat any unreadable byte as corruption.
    Strict,
}
/// Result of scanning a journal.
pub(crate) struct Replayed {
    pub(crate) state: State,
    /// Offset of the first byte that is not part of a valid frame.
    pub(crate) valid_end: u64,
    /// Whether the bytes after `valid_end` hold residue of an interrupted
    /// append (to be quarantined) rather than only zeroed free space.
    pub(crate) damaged: bool,
}
pub(crate) fn corrupt(offset: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid Chronos journal: corrupt frame at byte {offset}"),
    )
}
/// True when every byte of `file` from `from` to `to` is zero.
pub(crate) fn zero_range(file: &File, from: u64, to: u64) -> io::Result<bool> {
    let mut r = io::BufReader::new(file);
    r.seek(SeekFrom::Start(from))?;
    let mut left = to - from;
    let mut buf = [0u8; 64 * 1024];
    while left > 0 {
        let n = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        r.read_exact(&mut buf[..n])?;
        if buf[..n].iter().any(|&x| x != 0) {
            return Ok(false);
        }
        left -= n as u64;
    }
    Ok(true)
}
/// Replay every frame of a journal into a fresh state.
///
/// Replay stops at the first byte that does not begin a checksum-valid frame.
/// If every byte from there to the end of the file is zero, that is free space
/// reserved by an earlier append and nothing is wrong. Otherwise the rest of the
/// file is a damaged *tail*, the residue of an interrupted append, when no
/// checksum-valid frame starts anywhere inside it: under `TailPolicy::Recover`
/// it is reported for quarantine. Anything else, and any damaged tail under
/// `TailPolicy::Strict`, is corruption. A checksum-valid frame that does not
/// decode is always corruption.
pub(crate) fn replay(file: &File, policy: TailPolicy) -> io::Result<Replayed> {
    let end = file.metadata()?.len();
    let mut reader = io::BufReader::with_capacity(256 * 1024, file);
    reader.seek(SeekFrom::Start(0))?;
    let mut magic = [0; 8];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(bad());
    }
    let mut s = State::new();
    let mut pos = 8u64;
    let mut frame = Vec::new();
    while pos < end {
        let rest = end - pos;
        if rest >= 8 {
            let mut head = [0; 8];
            reader.read_exact(&mut head)?;
            let n = u32::from_le_bytes(head[..4].try_into().unwrap()) as u64;
            if n != 0 && n <= LIMIT as u64 && n <= rest - 8 {
                frame.resize(n as usize, 0);
                reader.read_exact(&mut frame)?;
                if crc(&frame) == u32::from_le_bytes(head[4..].try_into().unwrap()) {
                    let entry = decode(&s, &frame).map_err(|_| corrupt(pos))?;
                    publish(&mut s, entry);
                    pos += 8 + n;
                    continue;
                }
            }
        }
        // The bytes from `pos` cannot be read as a frame. A torn write only ever
        // damages the last append, whatever it left behind (a partial frame,
        // zeros or stale data), so a checksum-valid frame anywhere after `pos`
        // proves that the damage is corruption instead.
        let damaged = !zero_range(file, pos, end)?;
        if damaged && (policy == TailPolicy::Strict || frame_after(file, pos + 1, end)?.is_some()) {
            return Err(corrupt(pos));
        }
        return Ok(Replayed {
            state: s,
            valid_end: pos,
            damaged,
        });
    }
    Ok(Replayed {
        state: s,
        valid_end: pos,
        damaged: false,
    })
}
/// Bytes of candidate frames that `frame_after` may checksum before giving up.
pub(crate) const SCAN_BUDGET: u64 = 1 << 30;
/// Find a checksum-valid frame starting anywhere in `from..end`.
///
/// Returns `Ok(Some(offset))` for the first one, `Ok(None)` when there is none,
/// and treats an exhausted scan budget as finding one, so that an
/// unclassifiable tail is never truncated.
pub(crate) fn frame_after(file: &File, from: u64, end: u64) -> io::Result<Option<u64>> {
    const WINDOW: usize = 1 << 20;
    let mut spent = 0u64;
    let mut window = vec![0u8; WINDOW + 7];
    let mut payload = Vec::new();
    let mut base = from;
    while base + 8 <= end {
        let len = usize::try_from((end - base).min(window.len() as u64)).unwrap();
        pages::read_at(file, &mut window[..len], base)?;
        let last = len.saturating_sub(7).min(WINDOW);
        for i in 0..last {
            let o = base + i as u64;
            let n = u32::from_le_bytes(window[i..i + 4].try_into().unwrap()) as u64;
            if n == 0 || n > LIMIT as u64 || o + 8 + n > end {
                continue;
            }
            spent += n;
            if spent > SCAN_BUDGET {
                return Ok(Some(o));
            }
            payload.resize(n as usize, 0);
            pages::read_at(file, &mut payload, o + 8)?;
            if payload[0] <= 5
                && crc(&payload) == u32::from_le_bytes(window[i + 4..i + 8].try_into().unwrap())
            {
                return Ok(Some(o));
            }
        }
        base += last as u64;
        if last == 0 {
            break;
        }
    }
    Ok(None)
}
/// Copy the bytes after `offset` to a new quarantine file next to the journal,
/// make that copy durable, then truncate the journal. Recovery never destroys
/// bytes it cannot read.
pub(crate) fn quarantine_tail(file: &mut File, path: &Path, offset: u64) -> io::Result<Recovery> {
    let end = file.metadata()?.len();
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".torn-{offset}"));
    let mut quarantine = PathBuf::from(name);
    let mut n = 0u32;
    let mut out = loop {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&quarantine)
        {
            Ok(f) => break f,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && n < 1000 => {
                n += 1;
                let mut name = path.as_os_str().to_os_string();
                name.push(format!(".torn-{offset}.{n}"));
                quarantine = PathBuf::from(name);
            }
            Err(e) => return Err(e),
        }
    };
    file.seek(SeekFrom::Start(offset))?;
    io::copy(&mut (&*file).take(end - offset), &mut out)?;
    out.sync_all()?;
    drop(out);
    sync_parent(&quarantine)?;
    file.set_len(offset)?;
    file.sync_all()?;
    Ok(Recovery {
        offset,
        bytes: end - offset,
        quarantine,
    })
}
/// Append `v` as an unsigned LEB128 varint.
pub(crate) fn put_varint(b: &mut Vec<u8>, mut v: u128) {
    while v >= 0x80 {
        b.push(v as u8 | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}
/// Read an unsigned LEB128 varint of at most 128 bits.
pub(crate) fn varint(b: &mut &[u8]) -> io::Result<u128> {
    let mut v = 0u128;
    for shift in (0..128).step_by(7) {
        let byte = take(b, 1)?[0];
        let bits = u128::from(byte & 0x7f);
        if shift == 126 && bits > 3 {
            return Err(bad());
        }
        v |= bits << shift;
        if byte & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err(bad())
}
pub(crate) fn encode(b: &mut Vec<u8>, k: u128, v: &[u8]) -> io::Result<()> {
    if v.len() > LIMIT - 20 || b.len() > LIMIT - 20 - v.len() {
        return Err(bad());
    }
    b.extend(k.to_le_bytes());
    b.extend((v.len() as u32).to_le_bytes());
    b.extend(v);
    Ok(())
}

#[cfg(test)]
mod varint_tests {
    use super::*;
    #[test]
    fn varints_round_trip_and_reject_overflow() {
        for v in [
            0u128,
            1,
            127,
            128,
            300,
            u64::MAX as u128,
            (2u128 << 64) | 7,
            u128::MAX,
        ] {
            let mut b = Vec::new();
            put_varint(&mut b, v);
            let mut s = b.as_slice();
            assert_eq!(varint(&mut s).unwrap(), v);
            assert!(s.is_empty());
        }
        // 19 continuation bytes, or excess high bits, are not a u128.
        assert!(varint(&mut [0xff; 20].as_slice()).is_err());
        let mut too_big = vec![0xff; 18];
        too_big.push(0x04);
        assert!(varint(&mut too_big.as_slice()).is_err());
        assert!(varint(&mut [0x80].as_slice()).is_err());
    }
}
