pub mod temporal;
use std::{fs::{File,OpenOptions},io::{self,Read,Write,Seek,SeekFrom},path::Path,sync::{Arc,Mutex}};
type Link=Option<Arc<Node>>;
#[derive(Debug)]
struct Node { key:u64, value:Arc<[u8]>, left:Link,right:Link,height:i32 }
fn h(n:&Link)->i32 {n.as_ref().map_or(0,|n|n.height)}
fn node(k:u64,v:Arc<[u8]>,l:Link,r:Link)->Arc<Node>{Arc::new(Node{key:k,value:v,height:1+h(&l).max(h(&r)),left:l,right:r})}
fn left(n:Arc<Node>)->Arc<Node>{let r=n.right.as_ref().unwrap();node(r.key,r.value.clone(),Some(node(n.key,n.value.clone(),n.left.clone(),r.left.clone())),r.right.clone())}
fn right(n:Arc<Node>)->Arc<Node>{let l=n.left.as_ref().unwrap();node(l.key,l.value.clone(),l.left.clone(),Some(node(n.key,n.value.clone(),l.right.clone(),n.right.clone())))}
fn put(t:&Link,k:u64,v:Arc<[u8]>)->Link{
 let Some(n)=t else{return Some(node(k,v,None,None))};
 let mut x=match k.cmp(&n.key){std::cmp::Ordering::Less=>node(n.key,n.value.clone(),put(&n.left,k,v),n.right.clone()),std::cmp::Ordering::Greater=>node(n.key,n.value.clone(),n.left.clone(),put(&n.right,k,v)),_=>node(k,v,n.left.clone(),n.right.clone())};
 if h(&x.left)-h(&x.right)>1{let l=x.left.as_ref().unwrap();if h(&l.right)>h(&l.left){x=node(x.key,x.value.clone(),Some(left(l.clone())),x.right.clone());}x=right(x);}
 else if h(&x.right)-h(&x.left)>1{let r=x.right.as_ref().unwrap();if h(&r.left)>h(&r.right){x=node(x.key,x.value.clone(),x.left.clone(),Some(right(r.clone())));}x=left(x);}
 Some(x)
}
fn get(t:&Link,k:u64)->Option<Arc<[u8]>>{let mut p=t.as_ref();while let Some(n)=p{match k.cmp(&n.key){std::cmp::Ordering::Less=>p=n.left.as_ref(),std::cmp::Ordering::Greater=>p=n.right.as_ref(),_=>return Some(n.value.clone())}}None}
fn crc(b:&[u8])->u32{let mut c=!0u32;for &v in b{c^=v as u32;for _ in 0..8{c=(c>>1)^(0xedb88320 & (0u32.wrapping_sub(c&1)));}}!c}
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid Chronos journal")}
const LIMIT:usize=64*1024*1024;
#[derive(Clone,Debug)]
pub struct Snapshot{pub id:u64,root:Link}
impl Snapshot{pub fn get(&self,key:u64)->Option<Arc<[u8]>>{get(&self.root,key)}}
struct State{file:File,versions:Vec<Snapshot>,poisoned:bool}
pub struct Database{state:Mutex<State>}
pub struct Transaction{base:Snapshot,writes:std::collections::BTreeMap<u64,Arc<[u8]>>}
impl Transaction{pub fn get(&self,k:u64)->Option<Arc<[u8]>>{self.writes.get(&k).cloned().or_else(||self.base.get(k))}pub fn put(&mut self,k:u64,v:Vec<u8>){self.writes.insert(k,v.into());}}
fn decode(mut b:&[u8],mut root:Link)->io::Result<Link>{while !b.is_empty(){if b.len()<12{return Err(bad())}let k=u64::from_le_bytes(b[..8].try_into().unwrap());let n=u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;b=&b[12..];if n>b.len(){return Err(bad())}root=put(&root,k,Arc::from(&b[..n]));b=&b[n..];}Ok(root)}
impl Database{
 // Exclusive ownership of the path by one Database instance is required.
 pub fn open(path:impl AsRef<Path>)->io::Result<Self>{
 let mut file=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
 if file.metadata()?.len()==0{file.write_all(b"CHRONOS1")?;file.sync_all()?;}
 let mut magic=[0;8];file.read_exact(&mut magic)?;if &magic!=b"CHRONOS1"{return Err(bad())}
 let mut versions=vec![Snapshot{id:0,root:None}];let end=file.metadata()?.len();
 loop{let start=file.stream_position()?;if start==end{break}if end-start<8{file.set_len(start)?;file.sync_all()?;break}
 let mut head=[0;8];file.read_exact(&mut head)?;let n=u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;if n>LIMIT{return Err(bad())}
 if end-start-8<n as u64{file.set_len(start)?;file.sync_all()?;break}
 let mut b=vec![0;n];file.read_exact(&mut b)?;if crc(&b)!=u32::from_le_bytes(head[4..].try_into().unwrap()){return Err(bad())}
 let root=decode(&b,versions.last().unwrap().root.clone())?;versions.push(Snapshot{id:versions.len() as u64,root});}
 file.seek(SeekFrom::End(0))?;Ok(Self{state:Mutex::new(State{file,versions,poisoned:false})})
 }
 pub fn snapshot(&self,id:u64)->Option<Snapshot>{self.state.lock().unwrap().versions.get(usize::try_from(id).ok()?).cloned()}
 pub fn current(&self)->Snapshot{self.state.lock().unwrap().versions.last().unwrap().clone()}
 pub fn begin(&self)->Transaction{Transaction{base:self.current(),writes:Default::default()}}
 pub fn commit(&self,tx:Transaction)->io::Result<u64>{
 let mut s=self.state.lock().unwrap();if s.poisoned{return Err(io::Error::other("reopen after failed write"))}
 let current=s.versions.last().unwrap();if !s.versions.get(tx.base.id as usize).is_some_and(|v|match (&v.root,&tx.base.root){(None,None)=>true,(Some(a),Some(b))=>Arc::ptr_eq(a,b),_=>false}){return Err(io::Error::other("foreign snapshot"))}
 for &k in tx.writes.keys(){if !match (current.get(k),tx.base.get(k)){(None,None)=>true,(Some(a),Some(b))=>Arc::ptr_eq(&a,&b),_=>false}{return Err(io::Error::other("write conflict"))}}
 let mut b=Vec::new();let mut root=current.root.clone();for (k,v) in tx.writes{if v.len()>LIMIT-12 || b.len()>LIMIT-12-v.len(){return Err(io::Error::other("transaction too large"))}b.extend(k.to_le_bytes());b.extend((v.len() as u32).to_le_bytes());b.extend(v.as_ref());root=put(&root,k,v);}
 let mut frame=Vec::with_capacity(b.len()+8);frame.extend((b.len() as u32).to_le_bytes());frame.extend(crc(&b).to_le_bytes());frame.extend(b);
 if let Err(e)=s.file.write_all(&frame).and_then(|_|s.file.sync_all()){s.poisoned=true;return Err(e)}
 let id=s.versions.len() as u64;s.versions.push(Snapshot{id,root});Ok(id)
 }
}
