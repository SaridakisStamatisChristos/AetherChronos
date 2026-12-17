use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
#[cfg(unix)]
pub(crate) fn read_at(f: &File, b: &mut [u8], off: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.read_exact_at(b, off)
}
#[cfg(windows)]
pub(crate) fn read_at(f: &File, mut b: &mut [u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !b.is_empty() {
        match f.seek_read(b, off) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                off += n as u64;
                b = &mut b[n..]
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
#[cfg(not(any(unix, windows)))]
pub(crate) fn read_at(_f: &File, _b: &mut [u8], _off: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
#[cfg(unix)]
pub(crate) fn write_at(f: &File, b: &[u8], off: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(b, off)
}
#[cfg(windows)]
pub(crate) fn write_at(f: &File, mut b: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !b.is_empty() {
        match f.seek_write(b, off) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                off += n as u64;
                b = &b[n..]
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
#[cfg(not(any(unix, windows)))]
pub(crate) fn write_at(_f: &File, _b: &[u8], _off: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
pub const PAGE_SIZE: usize = 4096;
pub const PAYLOAD: usize = PAGE_SIZE - 16;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Chronos page")
}
const WRITE_BATCH: usize = 64 * PAGE_SIZE;
pub struct Pages {
    file: File,
    pending: Vec<u8>,
    count: u64,
    poisoned: bool,
    /// Pages written to the file, shared with read handles.
    durable: Arc<AtomicU64>,
    /// A read handle sees only `durable` pages and never writes.
    reader: bool,
    /// Page count at the last sync.
    synced: u64,
}
impl Pages {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock()
            .map_err(|e| io::Error::other(format!("{e}")))?;
        let len = file.metadata()?.len();
        if len == 0 {
            let mut h = [0; PAGE_SIZE];
            h[..8].copy_from_slice(b"CHPAGE01");
            file.write_all(&h)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(0))?;
        let mut h = [0; PAGE_SIZE];
        file.read_exact(&mut h)?;
        if &h[..8] != b"CHPAGE01" || h[8..].iter().any(|&v| v != 0) {
            return Err(bad());
        }
        let len = file.metadata()?.len();
        let complete = len / PAGE_SIZE as u64;
        if len % PAGE_SIZE as u64 != 0 {
            file.set_len(complete * PAGE_SIZE as u64)?;
            file.sync_all()?;
        }
        Ok(Self {
            file,
            pending: Vec::new(),
            count: complete - 1,
            poisoned: false,
            durable: Arc::new(AtomicU64::new(complete - 1)),
            reader: false,
            synced: complete - 1,
        })
    }
    /// A handle for concurrent reads of pages already written to the file.
    /// It shares no buffer with the writer and cannot append.
    pub(crate) fn reader(&self) -> io::Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
            pending: Vec::new(),
            count: 0,
            poisoned: true,
            durable: self.durable.clone(),
            reader: true,
            synced: 0,
        })
    }
    fn visible(&self) -> u64 {
        if self.reader {
            self.durable.load(Ordering::Acquire)
        } else {
            self.count
        }
    }
    pub(crate) fn kind_hint(&self, id: u64) -> io::Result<u8> {
        if id == 0 || id > self.visible() {
            return Err(bad());
        }
        if let Some(page) = self.pending_page(id) {
            return Ok(page[8]);
        }
        let mut b = [0; 1];
        let off = id
            .checked_mul(PAGE_SIZE as u64)
            .and_then(|v| v.checked_add(8))
            .ok_or_else(bad)?;
        read_at(&self.file, &mut b, off)?;
        Ok(b[0])
    }
    pub fn count(&self) -> u64 {
        self.visible()
    }
    pub fn append(&mut self, kind: u8, payload: &[u8]) -> io::Result<u64> {
        let id = self.append_buffered(kind, payload)?;
        self.flush()?;
        Ok(id)
    }
    // Pending pages have final immutable IDs and are readable by the builder.
    // Draining a full buffer never substitutes for the commit's durability sync.
    fn persisted_count(&self) -> u64 {
        self.count - (self.pending.len() / PAGE_SIZE) as u64
    }

    fn pending_page(&self, id: u64) -> Option<&[u8]> {
        let relative = id.checked_sub(self.persisted_count() + 1)?;
        let start = usize::try_from(relative).ok()?.checked_mul(PAGE_SIZE)?;
        self.pending.get(start..start.checked_add(PAGE_SIZE)?)
    }

    fn drain_pages(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("page store requires reopen"));
        }
        if self.pending.is_empty() {
            return Ok(());
        }
        let offset = (self.persisted_count() + 1)
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(bad)?;
        // Positional write: read handles share this file's cursor on Windows.
        if let Err(e) = write_at(&self.file, &self.pending, offset) {
            self.poisoned = true;
            return Err(e);
        }
        self.pending.clear();
        self.durable.store(self.count, Ordering::Release);
        Ok(())
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.drain_pages()?;
        if let Err(e) = self.file.sync_all() {
            self.poisoned = true;
            return Err(e);
        }
        self.synced = self.count;
        Ok(())
    }
    /// Write buffered pages to the file without syncing them.
    pub(crate) fn write_out(&mut self) -> io::Result<()> {
        self.drain_pages()
    }
    /// Bytes of pages written or buffered since the last sync.
    pub(crate) fn unsynced_bytes(&self) -> u64 {
        (self.count - self.synced) * PAGE_SIZE as u64
    }

    pub(crate) fn append_buffered(&mut self, kind: u8, payload: &[u8]) -> io::Result<u64> {
        if self.poisoned {
            return Err(io::Error::other("page store requires reopen"));
        }
        if payload.len() > PAYLOAD || kind == 0 {
            return Err(bad());
        }
        let id = self.count.checked_add(1).ok_or_else(bad)?;
        id.checked_mul(PAGE_SIZE as u64).ok_or_else(bad)?;
        if self.pending.len() == WRITE_BATCH {
            self.drain_pages()?;
        }
        let start = self.pending.len();
        self.pending.resize(start + PAGE_SIZE, 0);
        let p = &mut self.pending[start..];
        p[..8].copy_from_slice(&id.to_le_bytes());
        p[8] = kind;
        p[9..11].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        p[16..16 + payload.len()].copy_from_slice(payload);
        let checksum = crate::crc(p);
        p[12..16].copy_from_slice(&checksum.to_le_bytes());
        self.count = id;
        Ok(id)
    }

    pub fn read(&self, id: u64) -> io::Result<(u8, Vec<u8>)> {
        if id == 0 || id > self.visible() {
            return Err(bad());
        }
        let mut p = [0; PAGE_SIZE];
        if let Some(page) = self.pending_page(id) {
            p.copy_from_slice(page);
        } else {
            read_at(
                &self.file,
                &mut p,
                id.checked_mul(PAGE_SIZE as u64).ok_or_else(bad)?,
            )?;
        }
        let expected = u32::from_le_bytes(p[12..16].try_into().unwrap());
        p[12..16].fill(0);
        let n = u16::from_le_bytes(p[9..11].try_into().unwrap()) as usize;
        if crate::crc(&p) != expected
            || u64::from_le_bytes(p[..8].try_into().unwrap()) != id
            || p[8] == 0
            || p[11] != 0
            || n > PAYLOAD
        {
            return Err(bad());
        }
        Ok((p[8], p[16..16 + n].to_vec()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pages_roundtrip() {
        let p = std::env::temp_dir().join(format!(
            "chronos-pages-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut s = Pages::open(&p).unwrap();
            assert_eq!(s.append(1, b"hello").unwrap(), 1);
            assert_eq!(s.append(2, &vec![7; PAYLOAD]).unwrap(), 2);
            assert!(s.append(1, &vec![0; PAYLOAD + 1]).is_err());
        }
        let s = Pages::open(&p).unwrap();
        assert_eq!(s.read(1).unwrap(), (1, b"hello".to_vec()));
        assert_eq!(s.read(2).unwrap(), (2, vec![7; PAYLOAD]));
        drop(s);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod concurrent_tests {
    use super::*;
    #[test]
    fn positional_reads() {
        let p = std::env::temp_dir().join(format!(
            "chronos-positional-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut pages = Pages::open(&p).unwrap();
        for i in 1..=32u64 {
            pages.append_buffered(1, &i.to_le_bytes()).unwrap();
        }
        pages.flush().unwrap();
        std::thread::scope(|s| {
            for _ in 0..8 {
                let pages = &pages;
                s.spawn(move || {
                    for i in 1..=32u64 {
                        assert_eq!(pages.read(i).unwrap().1, i.to_le_bytes());
                    }
                });
            }
        });
        drop(pages);
        std::fs::remove_file(p).unwrap();
    }
}

#[cfg(test)]
mod write_batch_tests {
    use super::*;
    #[test]
    fn read_across_buffer_boundary_and_reopen() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-drain-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut pages = Pages::open(&path)?;
        let n = (WRITE_BATCH / PAGE_SIZE) as u64;
        for i in 1..=2 * n + 1 {
            assert_eq!(pages.append_buffered(4, &i.to_le_bytes())?, i);
            assert!(pages.pending.len() <= WRITE_BATCH);
        }
        assert_eq!(pages.persisted_count(), 2 * n);
        for i in [1, n, n + 1, 2 * n, 2 * n + 1] {
            assert_eq!(pages.kind_hint(i)?, 4);
            assert_eq!(pages.read(i)?.1, i.to_le_bytes());
        }
        pages.flush()?;
        drop(pages);
        let pages = Pages::open(&path)?;
        assert_eq!(pages.count(), 2 * n + 1);
        for i in 1..=pages.count() {
            assert_eq!(pages.read(i)?.1, i.to_le_bytes());
        }
        drop(pages);
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod reader_handle_tests {
    use super::*;
    #[test]
    fn reads_never_disturb_concurrent_writes() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "chronos-reader-handle-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut pages = Pages::open(&path)?;
        let reader = pages.reader()?;
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| -> io::Result<()> {
            s.spawn(|| {
                // Hammer every durable page while the writer appends. On
                // Windows positional reads move the shared cursor, so a writer
                // that relied on the cursor would misplace pages.
                while !done.load(Ordering::Relaxed) {
                    for id in 1..=reader.count() {
                        assert_eq!(reader.read(id).unwrap().1, id.to_le_bytes());
                    }
                }
            });
            for i in 1..=2000u64 {
                pages.append_buffered(1, &i.to_le_bytes())?;
                if i % 7 == 0 {
                    pages.flush()?;
                }
            }
            pages.flush()?;
            done.store(true, Ordering::Relaxed);
            Ok(())
        })?;
        drop(reader);
        drop(pages);
        let pages = Pages::open(&path)?;
        for id in 1..=2000u64 {
            assert_eq!(pages.read(id)?.1, id.to_le_bytes());
        }
        drop(pages);
        std::fs::remove_file(path)
    }
}
