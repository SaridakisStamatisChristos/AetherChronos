use std::{fs::{File,OpenOptions},io::{self,Read,Write,Seek,SeekFrom},path::Path};
#[cfg(unix)]
fn read_at(f:&File,b:&mut [u8],off:u64)->io::Result<()>{use std::os::unix::fs::FileExt;f.read_exact_at(b,off)}
#[cfg(windows)]
fn read_at(f:&File,mut b:&mut [u8],mut off:u64)->io::Result<()>{use std::os::windows::fs::FileExt;while !b.is_empty(){match f.seek_read(b,off){Ok(0)=>return Err(io::ErrorKind::UnexpectedEof.into()),Ok(n)=>{off+=n as u64;b=&mut b[n..]},Err(e) if e.kind()==io::ErrorKind::Interrupted=>{},Err(e)=>return Err(e)}}Ok(())}
#[cfg(not(any(unix,windows)))]
fn read_at(_f:&File,_b:&mut [u8],_off:u64)->io::Result<()>{Err(io::ErrorKind::Unsupported.into())}
pub const PAGE_SIZE:usize=4096;
pub const PAYLOAD:usize=PAGE_SIZE-16;
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid Chronos page")}
pub struct Pages{file:File,count:u64,poisoned:bool}
impl Pages{
pub fn open(path:impl AsRef<Path>)->io::Result<Self>{let mut file=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;file.try_lock().map_err(|e|io::Error::other(format!("{e}")))?;let len=file.metadata()?.len();if len==0{let mut h=[0;PAGE_SIZE];h[..8].copy_from_slice(b"CHPAGE01");file.write_all(&h)?;file.sync_all()?;}file.seek(SeekFrom::Start(0))?;let mut h=[0;PAGE_SIZE];file.read_exact(&mut h)?;if &h[..8]!=b"CHPAGE01"||h[8..].iter().any(|&v|v!=0){return Err(bad())}let len=file.metadata()?.len();let complete=len/PAGE_SIZE as u64;if len%PAGE_SIZE as u64!=0{file.set_len(complete*PAGE_SIZE as u64)?;file.sync_all()?;}Ok(Self{file,count:complete-1,poisoned:false})}
pub fn count(&self)->u64{self.count}
pub fn append(&mut self,kind:u8,payload:&[u8])->io::Result<u64>{let id=self.append_buffered(kind,payload)?;self.flush()?;Ok(id)}
pub fn flush(&mut self)->io::Result<()>{if self.poisoned{return Err(io::Error::other("page store requires reopen"))}if let Err(e)=self.file.sync_all(){self.poisoned=true;return Err(e)}Ok(())}
pub(crate) fn append_buffered(&mut self,kind:u8,payload:&[u8])->io::Result<u64>{if self.poisoned{return Err(io::Error::other("page store requires reopen"))}if payload.len()>PAYLOAD||kind==0{return Err(bad())}let id=self.count.checked_add(1).ok_or_else(bad)?;let offset=id.checked_mul(PAGE_SIZE as u64).ok_or_else(bad)?;let mut p=[0;PAGE_SIZE];p[..8].copy_from_slice(&id.to_le_bytes());p[8]=kind;p[9..11].copy_from_slice(&(payload.len() as u16).to_le_bytes());p[16..16+payload.len()].copy_from_slice(payload);let checksum=crate::crc(&p);p[12..16].copy_from_slice(&checksum.to_le_bytes());if let Err(e)=self.file.seek(SeekFrom::Start(offset)).and_then(|_|self.file.write_all(&p)){self.poisoned=true;return Err(e)}self.count=id;Ok(id)}
pub fn read(&self,id:u64)->io::Result<(u8,Vec<u8>)>{if id==0||id>self.count{return Err(bad())}let mut p=[0;PAGE_SIZE];read_at(&self.file,&mut p,id.checked_mul(PAGE_SIZE as u64).ok_or_else(bad)?)?;let expected=u32::from_le_bytes(p[12..16].try_into().unwrap());p[12..16].fill(0);let n=u16::from_le_bytes(p[9..11].try_into().unwrap()) as usize;if crate::crc(&p)!=expected||u64::from_le_bytes(p[..8].try_into().unwrap())!=id||p[8]==0||p[11]!=0||n>PAYLOAD{return Err(bad())}Ok((p[8],p[16..16+n].to_vec()))}
}
#[cfg(test)]mod tests{use super::*;#[test]fn pages_roundtrip(){let p=std::env::temp_dir().join(format!("chronos-pages-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));{let mut s=Pages::open(&p).unwrap();assert_eq!(s.append(1,b"hello").unwrap(),1);assert_eq!(s.append(2,&vec![7;PAYLOAD]).unwrap(),2);assert!(s.append(1,&vec![0;PAYLOAD+1]).is_err());}let mut s=Pages::open(&p).unwrap();assert_eq!(s.read(1).unwrap(),(1,b"hello".to_vec()));assert_eq!(s.read(2).unwrap(),(2,vec![7;PAYLOAD]));drop(s);std::fs::remove_file(p).unwrap();}}

#[cfg(test)]mod concurrent_tests{use super::*;#[test]fn positional_reads(){let p=std::env::temp_dir().join(format!("chronos-positional-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let mut pages=Pages::open(&p).unwrap();for i in 1..=32u64{pages.append_buffered(1,&i.to_le_bytes()).unwrap();}pages.flush().unwrap();std::thread::scope(|s|{for _ in 0..8{let pages=&pages;s.spawn(move||{for i in 1..=32u64{assert_eq!(pages.read(i).unwrap().1,i.to_le_bytes());}});}});drop(pages);std::fs::remove_file(p).unwrap();}}
