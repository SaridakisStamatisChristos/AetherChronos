pub mod disk_index;
pub mod pages;
pub mod sql;
pub mod relational;
pub mod query;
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
impl Snapshot{pub fn range(&self,lo:u64,hi:u64)->Vec<(u64,Arc<[u8]>)>{fn visit(t:&Link,lo:u64,hi:u64,out:&mut Vec<(u64,Arc<[u8]>)>){if let Some(n)=t{if n.key>lo{visit(&n.left,lo,hi,out)}if n.key>=lo&&n.key<=hi{out.push((n.key,n.value.clone()))}if n.key<hi{visit(&n.right,lo,hi,out)}}}let mut out=Vec::new();if lo<=hi{visit(&self.root,lo,hi,&mut out)}out}pub fn get(&self,key:u64)->Option<Arc<[u8]>>{get(&self.root,key)}}
use std::collections::{BTreeMap,BTreeSet};
struct State{index_path:Option<std::path::PathBuf>,disk:Option<disk_index::DiskIndex>,roots:Vec<u64>,deltas:Vec<Vec<(u64,Arc<[u8]>)>>,file:File,versions:Vec<Snapshot>,parents:Vec<Vec<u64>>,branches:BTreeMap<String,u64>,poisoned:bool}
pub struct Database{state:Mutex<State>,identity:Arc<()>}
pub struct Transaction{base:Snapshot,branch:String,identity:Arc<()>,writes:BTreeMap<u64,Arc<[u8]>>}
impl Transaction{pub fn rollback(self){} pub fn get(&self,k:u64)->Option<Arc<[u8]>>{self.writes.get(&k).cloned().or_else(||self.base.get(k))}pub fn put(&mut self,k:u64,v:Vec<u8>){self.writes.insert(k,v.into());}}
fn take<'a>(b:&mut &'a [u8],n:usize)->io::Result<&'a [u8]>{if n>b.len(){return Err(bad())}let (a,r)=b.split_at(n);*b=r;Ok(a)}
fn u64read(b:&mut &[u8])->io::Result<u64>{Ok(u64::from_le_bytes(take(b,8)?.try_into().unwrap()))}
fn name(b:&mut &[u8])->io::Result<String>{let n=take(b,1)?[0] as usize;let s=std::str::from_utf8(take(b,n)?).map_err(|_|bad())?;if s.is_empty(){return Err(bad())}Ok(s.to_owned())}
fn header(tag:u8,branch:&str)->io::Result<Vec<u8>>{if branch.is_empty()||branch.len()>255{return Err(bad())}let mut b=vec![tag,branch.len() as u8];b.extend(branch.as_bytes());Ok(b)}
fn apply(s:&mut State,mut b:&[u8])->io::Result<()>{
 let tag=take(&mut b,1)?[0];if tag==3{let p=std::str::from_utf8(b).map_err(|_|bad())?;if p.is_empty(){return Err(bad())}s.index_path=Some(p.into());return Ok(())}let branch=name(&mut b)?;let parent=u64read(&mut b)?;
 let base=s.versions.get(usize::try_from(parent).map_err(|_|bad())?).ok_or_else(bad)?.clone();
 if tag==1{if !b.is_empty()||s.branches.contains_key(&branch){return Err(bad())}s.branches.insert(branch,parent);return Ok(())}
 if tag!=0&&tag!=2{return Err(bad())}if s.branches.get(&branch)!=Some(&parent){return Err(bad())}
 let mut parents=vec![parent];if tag==2{let p=u64read(&mut b)?;if p>=s.versions.len() as u64{return Err(bad())}parents.push(p);}
 let mut root=base.root;let mut changes=Vec::new();while !b.is_empty(){let k=u64read(&mut b)?;let n=u32::from_le_bytes(take(&mut b,4)?.try_into().unwrap()) as usize;let v=take(&mut b,n)?;let value:Arc<[u8]>=Arc::from(v);root=put(&root,k,value.clone());changes.push((k,value));}
 let id=s.versions.len() as u64;let diskroot=if let Some(d)=s.disk.as_mut(){match d.checkpoint(id,s.roots[parent as usize],changes.iter().map(|(k,v)|(*k,v.as_ref()))){Ok(r)=>r,Err(_)=>{s.disk=None;0}}}else{0};s.roots.push(diskroot);s.deltas.push(changes);s.versions.push(Snapshot{id,root});s.parents.push(parents);s.branches.insert(branch,id);Ok(())
}
fn persist(s:&mut State,b:&[u8])->io::Result<()>{if s.poisoned{return Err(io::Error::other("reopen after failed write"))}if b.len()>LIMIT{return Err(bad())}let mut frame=Vec::new();frame.extend((b.len() as u32).to_le_bytes());frame.extend(crc(b).to_le_bytes());frame.extend(b);if let Err(e)=s.file.write_all(&frame).and_then(|_|s.file.sync_all()){s.poisoned=true;return Err(e)}if let Err(e)=apply(s,b){s.poisoned=true;return Err(e)}Ok(())}
fn encode(b:&mut Vec<u8>,k:u64,v:&[u8])->io::Result<()>{if v.len()>LIMIT-12||b.len()>LIMIT-12-v.len(){return Err(bad())}b.extend(k.to_le_bytes());b.extend((v.len() as u32).to_le_bytes());b.extend(v);Ok(())}
fn keys(t:&Link,out:&mut BTreeSet<u64>){if let Some(n)=t{keys(&n.left,out);out.insert(n.key);keys(&n.right,out);}}
fn changed_keys(a:&Link,b:&Link,out:&mut BTreeSet<u64>){match(a,b){(Some(x),Some(y)) if Arc::ptr_eq(x,y)=>{},(Some(x),Some(y)) if x.key==y.key=>{if x.value!=y.value{out.insert(x.key);}changed_keys(&x.left,&y.left,out);changed_keys(&x.right,&y.right,out);},_=>{keys(a,out);keys(b,out);}}}
fn ancestors(s:&State,id:u64)->BTreeSet<u64>{let mut seen=BTreeSet::new();let mut stack=vec![id];while let Some(i)=stack.pop(){if seen.insert(i){stack.extend(&s.parents[i as usize]);}}seen}
#[derive(Clone,Copy,Debug)]pub enum Resolution{Reject,Ours,Theirs}
impl Database{
 pub fn open(path:impl AsRef<Path>)->io::Result<Self>{
 let path=path.as_ref();let mut file=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
 file.try_lock().map_err(|e|io::Error::other(format!("database already locked or unavailable: {e}")))?;
 if file.metadata()?.len()==0{file.write_all(b"CHRONOS2")?;file.sync_all()?;}
 file.seek(SeekFrom::Start(0))?;
 let mut magic=[0;8];file.read_exact(&mut magic)?;if &magic!=b"CHRONOS2"{return Err(bad())}
 let end=file.metadata()?.len();let mut s=State{index_path:None,disk:None,roots:vec![0],deltas:vec![vec![]],file,versions:vec![Snapshot{id:0,root:None}],parents:vec![vec![]],branches:BTreeMap::from([("main".into(),0)]),poisoned:false};
 loop{let start=s.file.stream_position()?;if start==end{break}if end-start<8{s.file.set_len(start)?;s.file.sync_all()?;break}let mut head=[0;8];s.file.read_exact(&mut head)?;let n=u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;if n>LIMIT{return Err(bad())}if end-start-8<n as u64{s.file.set_len(start)?;s.file.sync_all()?;break}let mut b=vec![0;n];s.file.read_exact(&mut b)?;if crc(&b)!=u32::from_le_bytes(head[4..].try_into().unwrap()){return Err(bad())}apply(&mut s,&b)?;}
 s.file.seek(SeekFrom::End(0))?;Ok(Self{state:Mutex::new(s),identity:Arc::new(())})
 }
 pub fn rebuild_index_to(&self,path:impl AsRef<Path>)->io::Result<()> {self.compact_index_to(&path)?;self.select_index(path)}
 pub fn open_managed(path:impl AsRef<Path>)->io::Result<Self>{let db=Self::open(path)?;let selected=db.state.lock().unwrap().index_path.clone();if let Some(p)=selected{if let Err(e)=db.switch_index(&p){if e.kind()!=io::ErrorKind::InvalidData{return Err(e)}let mut replacement=p.as_os_str().to_os_string();replacement.push(format!(".recovered-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(io::Error::other)?.as_nanos()));db.rebuild_index_to(std::path::PathBuf::from(replacement))?;}}Ok(db)}
 pub fn open_indexed(path:impl AsRef<Path>,index_path:impl AsRef<Path>)->io::Result<Self>{let db=Self::open(path)?;{let mut s=db.state.lock().unwrap();let mut disk=disk_index::DiskIndex::open(index_path)?;let mut roots=vec![0];for i in 1..s.versions.len(){let p=s.parents[i][0] as usize;let root=disk.checkpoint(i as u64,roots[p],s.deltas[i].iter().map(|(k,v)|(*k,v.as_ref())))?;roots.push(root);}s.roots=roots;s.disk=Some(disk);}Ok(db)}
 pub fn disk_get(&self,id:u64,key:u64)->io::Result<Option<Vec<u8>>>{let mut s=self.state.lock().unwrap();let root=*s.roots.get(usize::try_from(id).map_err(|_|bad())?).ok_or_else(bad)?;s.disk.as_mut().ok_or_else(||io::Error::other("index not enabled"))?.get(root,key)}
 pub fn index_enabled(&self)->bool{self.state.lock().unwrap().disk.is_some()}
 pub fn read_at(&self,id:u64,key:u64)->io::Result<Option<Vec<u8>>>{let mut s=self.state.lock().unwrap();let i=usize::try_from(id).map_err(|_|bad())?;let root=*s.roots.get(i).ok_or_else(bad)?;if let Some(d)=s.disk.as_mut(){match d.get(root,key){Ok(v)=>return Ok(v),Err(_)=>s.disk=None}}Ok(s.versions[i].get(key).map(|v|v.to_vec()))}
 pub fn export_snapshot(&self,id:u64,mut out:impl Write)->io::Result<()>{let s=self.snapshot(id).ok_or_else(bad)?;let mut all=BTreeSet::new();keys(&s.root,&mut all);out.write_all(b"CHREXP01")?;out.write_all(&(all.len() as u64).to_le_bytes())?;for k in all{let v=s.get(k).ok_or_else(bad)?;let mut b=Vec::new();encode(&mut b,k,&v)?;out.write_all(&b)?;out.write_all(&crc(&b).to_le_bytes())?;}Ok(())}
 pub fn import_snapshot(&self,branch:&str,mut input:impl Read)->io::Result<u64>{let mut h=[0;16];input.read_exact(&mut h)?;if &h[..8]!=b"CHREXP01"{return Err(bad())}let count=u64::from_le_bytes(h[8..].try_into().unwrap());if count> (LIMIT/12) as u64{return Err(bad())}let mut tx=self.begin_branch(branch)?;let mut total=0usize;for _ in 0..count{let mut head=[0;12];input.read_exact(&mut head)?;let k=u64::from_le_bytes(head[..8].try_into().unwrap());let n=u32::from_le_bytes(head[8..].try_into().unwrap()) as usize;total=total.checked_add(12+n).ok_or_else(bad)?;if total>LIMIT-300||tx.writes.contains_key(&k){return Err(bad())}let mut v=vec![0;n];input.read_exact(&mut v)?;let mut check=[0;4];input.read_exact(&mut check)?;let mut b=head.to_vec();b.extend(&v);if crc(&b)!=u32::from_le_bytes(check){return Err(bad())}tx.put(k,v);}let mut tail=[0;1];if input.read(&mut tail)?!=0{return Err(bad())}self.commit(tx)}
 pub fn branches(&self)->Vec<(String,u64)>{self.state.lock().unwrap().branches.iter().map(|(k,v)|(k.clone(),*v)).collect()}
 pub fn journal_bytes(&self)->io::Result<u64>{Ok(self.state.lock().unwrap().file.metadata()?.len())}
 pub fn lineage(&self,branch:&str)->io::Result<Vec<u64>>{let s=self.state.lock().unwrap();let mut id=*s.branches.get(branch).ok_or_else(bad)?;let mut out=vec![id];while let Some(&p)=s.parents[id as usize].first(){id=p;out.push(id);}out.reverse();Ok(out)}
 pub fn verify(&self)->io::Result<()> {let s=self.state.lock().unwrap();for(i,snap)in s.versions.iter().enumerate(){if snap.id!=i as u64{return Err(bad())}fn check(t:&Link,lo:Option<u64>,hi:Option<u64>)->io::Result<i32>{let Some(n)=t else{return Ok(0)};if lo.is_some_and(|k|n.key<=k)||hi.is_some_and(|k|n.key>=k){return Err(bad())}let l=check(&n.left,lo,Some(n.key))?;let r=check(&n.right,Some(n.key),hi)?;if (l-r).abs()>1||n.height!=1+l.max(r){return Err(bad())}Ok(n.height)}check(&snap.root,None,None)?;if s.parents[i].iter().any(|p|*p>=i as u64){return Err(bad())}}if s.branches.values().any(|id|*id>=s.versions.len() as u64){return Err(bad())}Ok(())}
 pub fn restore_to(&self,path:impl AsRef<Path>)->io::Result<()> {let path=path.as_ref();let mut out=OpenOptions::new().write(true).create_new(true).open(path)?;let result=self.backup_journal(&mut out).and_then(|_|out.sync_all());drop(out);if let Err(e)=result{let _=std::fs::remove_file(path);return Err(e)}let restored=Self::open(path)?;restored.verify()?;Ok(())}
 pub fn backup_journal(&self,mut out:impl Write)->io::Result<()>{let mut s=self.state.lock().unwrap();if s.poisoned{return Err(io::Error::other("reopen required"))}s.file.seek(SeekFrom::Start(0))?;let result=io::copy(&mut s.file,&mut out);s.file.seek(SeekFrom::End(0))?;result.map(|_|())}
 pub fn compact_index_to(&self,path:impl AsRef<Path>)->io::Result<()> {let s=self.state.lock().unwrap();let path=path.as_ref();let reservation=OpenOptions::new().write(true).create_new(true).open(path)?;drop(reservation);let mut disk=disk_index::DiskIndex::open(path)?;let mut roots=vec![0];for i in 1..s.versions.len(){let p=s.parents[i][0] as usize;let root=disk.checkpoint(i as u64,roots[p],s.deltas[i].iter().map(|(k,v)|(*k,v.as_ref())))?;roots.push(root);}Ok(())}
 pub fn switch_index(&self,path:impl AsRef<Path>)->io::Result<()> {let mut s=self.state.lock().unwrap();let mut disk=disk_index::DiskIndex::open(path)?;let mut roots=vec![0];for i in 1..s.versions.len(){let p=s.parents[i][0] as usize;roots.push(disk.checkpoint(i as u64,roots[p],s.deltas[i].iter().map(|(k,v)|(*k,v.as_ref())))?);}s.disk=Some(disk);s.roots=roots;Ok(())}
 pub fn select_index(&self,path:impl AsRef<Path>)->io::Result<()> {let path=std::fs::canonicalize(path)?;let name=path.to_str().ok_or_else(bad)?;let mut s=self.state.lock().unwrap();let mut disk=disk_index::DiskIndex::open(&path)?;let mut roots=vec![0];for i in 1..s.versions.len(){let p=s.parents[i][0] as usize;roots.push(disk.checkpoint(i as u64,roots[p],s.deltas[i].iter().map(|(k,v)|(*k,v.as_ref())))?);}let mut frame=vec![3];frame.extend(name.as_bytes());persist(&mut s,&frame)?;s.disk=Some(disk);s.roots=roots;Ok(())}
 pub fn snapshot(&self,id:u64)->Option<Snapshot>{self.state.lock().unwrap().versions.get(usize::try_from(id).ok()?).cloned()}
 pub fn latest_id(&self)->u64{self.state.lock().unwrap().versions.len() as u64-1}
 pub fn branch_snapshot(&self,branch:&str)->Option<Snapshot>{let s=self.state.lock().unwrap();Some(s.versions[*s.branches.get(branch)? as usize].clone())}
 pub fn current(&self)->Snapshot{self.branch_snapshot("main").unwrap()}
 pub fn begin(&self)->Transaction{self.begin_branch("main").unwrap()}
 pub fn begin_branch(&self,branch:&str)->io::Result<Transaction>{Ok(Transaction{base:self.branch_snapshot(branch).ok_or_else(bad)?,branch:branch.into(),identity:self.identity.clone(),writes:BTreeMap::new()})}
 pub fn create_branch(&self,branch:&str,from:u64)->io::Result<()>{let mut s=self.state.lock().unwrap();if s.branches.contains_key(branch)||from>=s.versions.len() as u64{return Err(bad())}let mut b=header(1,branch)?;b.extend(from.to_le_bytes());persist(&mut s,&b)}
 pub fn commit(&self,tx:Transaction)->io::Result<u64>{let mut s=self.state.lock().unwrap();if !Arc::ptr_eq(&self.identity,&tx.identity){return Err(io::Error::other("foreign transaction"))}let parent=*s.branches.get(&tx.branch).ok_or_else(bad)?;let current=&s.versions[parent as usize];for &k in tx.writes.keys(){if !match(current.get(k),tx.base.get(k)){(None,None)=>true,(Some(a),Some(b))=>Arc::ptr_eq(&a,&b),_=>false}{return Err(io::Error::other("write conflict"))}}let mut b=header(0,&tx.branch)?;b.extend(parent.to_le_bytes());for(k,v)in tx.writes{encode(&mut b,k,&v)?;}persist(&mut s,&b)?;Ok(s.versions.len() as u64-1)}
 pub fn merge(&self,source:&str,target:&str,resolution:Resolution)->io::Result<u64>{let mut s=self.state.lock().unwrap();let a=*s.branches.get(target).ok_or_else(bad)?;let b=*s.branches.get(source).ok_or_else(bad)?;let aa=ancestors(&s,a);let bb=ancestors(&s,b);let common:Vec<_>=aa.intersection(&bb).copied().collect();let mut maximal=Vec::new();for &i in common.iter().rev(){if !maximal.iter().any(|&j|ancestors(&s,j).contains(&i)){maximal.push(i);}}if maximal.len()!=1{return Err(io::Error::other("ambiguous merge base"))}let base=&s.versions[maximal[0] as usize];let ours=&s.versions[a as usize];let theirs=&s.versions[b as usize];let (x,y,z)=(base.get(u64::MAX),ours.get(u64::MAX),theirs.get(u64::MAX));let catalog_merge=if y!=x&&z!=x{Some(relational::merge_schema_rows(base,ours,theirs)?)}else{None};let mut all=BTreeSet::new();changed_keys(&ours.root,&theirs.root,&mut all);let mut frame=header(2,target)?;frame.extend(a.to_le_bytes());frame.extend(b.to_le_bytes());if let Some((ref catalog,ref rows,_))=catalog_merge{encode(&mut frame,u64::MAX,catalog)?;for(k,v)in rows{encode(&mut frame,*k,v)?;}}for k in all{if let Some((_,_,ref skip))=catalog_merge{if k==u64::MAX||skip.contains(&k){continue}}let(x,y,z)=(base.get(k),ours.get(k),theirs.get(k));if y==z||z==x{continue}if y!=x{match resolution{Resolution::Reject=>return Err(io::Error::other(format!("merge conflict at key {k}"))),Resolution::Ours=>continue,Resolution::Theirs=>{}}}if let Some(v)=z{encode(&mut frame,k,&v)?;}}persist(&mut s,&frame)?;Ok(s.versions.len() as u64-1)}
 pub fn diff(&self,a:u64,b:u64)->io::Result<Vec<(u64,Option<Arc<[u8]>>,Option<Arc<[u8]>>)>>{let a=self.snapshot(a).ok_or_else(bad)?;let b=self.snapshot(b).ok_or_else(bad)?;let mut all=BTreeSet::new();changed_keys(&a.root,&b.root,&mut all);Ok(all.into_iter().filter_map(|k|{let x=a.get(k);let y=b.get(k);if x==y{None}else{Some((k,x,y))}}).collect())}
}
