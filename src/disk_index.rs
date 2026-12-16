use crate::pages::{Pages,PAYLOAD};
use std::io;
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid disk index")}
fn num(b:&[u8],i:usize)->u64{u64::from_le_bytes(b[i..i+8].try_into().unwrap())}
#[derive(Clone,Copy)]struct Node{k:u64,v:u64,l:u64,r:u64,h:u64}
pub struct DiskIndex{pages:Pages}
impl DiskIndex{
pub fn open(path:impl AsRef<std::path::Path>)->io::Result<Self>{Ok(Self{pages:Pages::open(path)?})}
fn node(&mut self,id:u64)->io::Result<Node>{let(t,b)=self.pages.read(id)?;if t!=3||b.len()!=40{return Err(bad())}let n=Node{k:num(&b,0),v:num(&b,8),l:num(&b,16),r:num(&b,24),h:num(&b,32)};if n.v==0||n.v>=id||n.l>=id||n.r>=id||n.h==0||n.h>128{return Err(bad())}Ok(n)}
fn height(&mut self,id:u64)->io::Result<u64>{if id==0{Ok(0)}else{Ok(self.node(id)?.h)}}
fn save(&mut self,mut n:Node)->io::Result<u64>{n.h=1+self.height(n.l)?.max(self.height(n.r)?);let mut b=Vec::new();for x in [n.k,n.v,n.l,n.r,n.h]{b.extend(x.to_le_bytes())}self.pages.append_buffered(3,&b)}
fn rotate_left(&mut self,mut n:Node)->io::Result<u64>{let mut r=self.node(n.r)?;n.r=r.l;r.l=self.save(n)?;self.save(r)}
fn rotate_right(&mut self,mut n:Node)->io::Result<u64>{let mut l=self.node(n.l)?;n.l=l.r;l.r=self.save(n)?;self.save(l)}
fn insert(&mut self,id:u64,k:u64,v:u64)->io::Result<u64>{if id==0{return self.save(Node{k,v,l:0,r:0,h:1})}let mut n=self.node(id)?;if k<n.k{n.l=self.insert(n.l,k,v)?}else if k>n.k{n.r=self.insert(n.r,k,v)?}else{n.v=v}let d=self.height(n.l)? as i64-self.height(n.r)? as i64;if d>1{let l=self.node(n.l)?;if self.height(l.r)?>self.height(l.l)?{n.l=self.rotate_left(l)?}return self.rotate_right(n)}if d< -1{let r=self.node(n.r)?;if self.height(r.l)?>self.height(r.r)?{n.r=self.rotate_right(r)?}return self.rotate_left(n)}self.save(n)}
pub fn put(&mut self,root:u64,k:u64,value:&[u8])->io::Result<u64>{self.put_batch(root, std::iter::once((k,value)))}
pub fn put_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u64,&'a [u8])>)->io::Result<u64>{for(k,v)in entries{root=self.put_buffered(root,k,v)?;}self.pages.flush()?;Ok(root)}
fn put_buffered(&mut self,root:u64,k:u64,value:&[u8])->io::Result<u64>{if value.len()>64*1024*1024{return Err(bad())}let mut next=0u64;for chunk in value.rchunks(PAYLOAD-8){let mut b=next.to_le_bytes().to_vec();b.extend(chunk);next=self.pages.append_buffered(4,&b)?;}if next==0{next=self.pages.append_buffered(4,&0u64.to_le_bytes())?;}self.insert(root,k,next)}
pub fn get(&mut self,mut root:u64,k:u64)->io::Result<Option<Vec<u8>>>{while root!=0{let n=self.node(root)?;if k<n.k{root=n.l}else if k>n.k{root=n.r}else{let mut id=n.v;let mut out=Vec::new();while id!=0{let(t,b)=self.pages.read(id)?;if t!=4||b.len()<8{return Err(bad())}let next=num(&b,0);if next>=id||out.len()+b.len()-8>64*1024*1024{return Err(bad())}out.extend(&b[8..]);id=next;}return Ok(Some(out))}}Ok(None)}
}
#[cfg(test)]mod tests{use super::*;#[test]fn historical_roots(){let p=std::env::temp_dir().join(format!("chronos-index-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let (old,root)={let mut d=DiskIndex::open(&p).unwrap();let mut root=0;for k in 0..32{root=d.put(root,k,&k.to_le_bytes()).unwrap();}let old=root;let large=vec![9;10000];root=d.put_batch(root,[(15,large.as_slice()),(33,b"batch".as_slice())]).unwrap();(old,root)};let mut d=DiskIndex::open(&p).unwrap();for k in 0u64..32{assert_eq!(d.get(old,k).unwrap(),Some(k.to_le_bytes().to_vec()));}assert_eq!(d.get(root,15).unwrap(),Some(vec![9;10000]));assert_eq!(d.get(root,33).unwrap(),Some(b"batch".to_vec()));assert_eq!(d.get(old,33).unwrap(),None);assert_eq!(d.get(root,99).unwrap(),None);drop(d);std::fs::remove_file(p).unwrap();}}
