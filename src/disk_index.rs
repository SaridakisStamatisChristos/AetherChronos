use crate::pages::{Pages,PAYLOAD};
use std::io;
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid disk index")}
fn num(b:&[u8],i:usize)->u64{u64::from_le_bytes(b[i..i+8].try_into().unwrap())}
#[derive(Clone,Copy)]struct Node{k:u128,v:u64,l:u64,r:u64,h:u64}
pub struct DiskIndex{staged:Vec<Node>,staging:bool,cache:std::collections::BTreeMap<u64,Node>,pages:Pages, checkpoints:std::collections::BTreeMap<(u64,u64),Vec<u64>>}
impl DiskIndex{
pub fn open(path:impl AsRef<std::path::Path>)->io::Result<Self>{let mut pages=Pages::open(path)?;let mut checkpoints=std::collections::BTreeMap::<(u64,u64),Vec<u64>>::new();for id in 1..=pages.count(){if let Ok((5,b))=pages.read(id){if b.len()==24{let root=num(&b,16);if root<id{checkpoints.entry((num(&b,0),num(&b,8))).or_default().push(root);}}}}Ok(Self{staged:Vec::new(),staging:false,cache:std::collections::BTreeMap::new(),pages,checkpoints})}
fn node(&mut self,id:u64)->io::Result<Node>{if id&(1<<63)!=0{return self.staged.get((id&!(1<<63)) as usize).copied().ok_or_else(bad)}if let Some(n)=self.cache.get(&id){return Ok(*n)}let(t,b)=self.pages.read(id)?;if t!=3||b.len()!=48{return Err(bad())}let n=Node{k:u128::from_le_bytes(b[..16].try_into().unwrap()),v:num(&b,16),l:num(&b,24),r:num(&b,32),h:num(&b,40)};if n.k>>64>2||n.v==0||n.v>=id||n.l>=id||n.r>=id||n.h==0||n.h>128{return Err(bad())}if self.cache.len()>=65536{self.cache.clear();}self.cache.insert(id,n);Ok(n)}
fn height(&mut self,id:u64)->io::Result<u64>{if id==0{Ok(0)}else{Ok(self.node(id)?.h)}}
fn save(&mut self,mut n:Node)->io::Result<u64>{n.h=1+self.height(n.l)?.max(self.height(n.r)?);if self.staging{let id=(1u64<<63)|self.staged.len() as u64;self.staged.push(n);return Ok(id)}let mut b=n.k.to_le_bytes().to_vec();for x in [n.v,n.l,n.r,n.h]{b.extend(x.to_le_bytes())}self.pages.append_buffered(3,&b)}
fn rotate_left(&mut self,mut n:Node)->io::Result<u64>{let mut r=self.node(n.r)?;n.r=r.l;r.l=self.save(n)?;self.save(r)}
fn rotate_right(&mut self,mut n:Node)->io::Result<u64>{let mut l=self.node(n.l)?;n.l=l.r;l.r=self.save(n)?;self.save(l)}
fn insert(&mut self,id:u64,k:u128,v:u64)->io::Result<u64>{if id==0{return self.save(Node{k,v,l:0,r:0,h:1})}let mut n=self.node(id)?;if k<n.k{n.l=self.insert(n.l,k,v)?}else if k>n.k{n.r=self.insert(n.r,k,v)?}else{n.v=v}let d=self.height(n.l)? as i64-self.height(n.r)? as i64;if d>1{let l=self.node(n.l)?;if self.height(l.r)?>self.height(l.l)?{n.l=self.rotate_left(l)?}return self.rotate_right(n)}if d< -1{let r=self.node(n.r)?;if self.height(r.l)?>self.height(r.r)?{n.r=self.rotate_right(r)?}return self.rotate_left(n)}self.save(n)}
pub(crate) fn checkpoint<'a>(&mut self,version:u64,parent:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{let entries:Vec<_>=entries.into_iter().collect();let mut unique=std::collections::BTreeSet::new();if entries.iter().any(|(k,_)|*k>>64>2||!unique.insert(*k)){return Err(bad())}let candidates=self.checkpoints.get(&(version,parent)).cloned().unwrap_or_default();for root in candidates.into_iter().rev(){if self.matches_delta(parent,root,&entries).unwrap_or(false){return Ok(root)}}let root=self.stage_batch(parent,entries.iter().copied())?;if !self.matches_delta(parent,root,&entries)?{return Err(bad())}let mut b=Vec::new();for n in [version,parent,root]{b.extend(n.to_le_bytes());}self.pages.append_buffered(5,&b)?;self.pages.flush()?;self.checkpoints.entry((version,parent)).or_default().push(root);Ok(root)}
// Compare ordered streams, skipping identical immutable subtrees already
// validated through the parent checkpoint. New nodes are checked locally.
// Each stack item carries the exclusive upper bound of its subtree.
fn expand(&mut self,stack:&mut Vec<(u64,bool,Option<u128>)>,lo:Option<u128>)->io::Result<()>{
 let(id,emit,hi)=stack.pop().ok_or_else(bad)?;if emit{return Err(bad())}let n=self.node(id)?;
 if lo.is_some_and(|k|n.k<=k)||hi.is_some_and(|k|n.k>=k){return Err(bad())}
 let l=self.height(n.l)?;let r=self.height(n.r)?;if l.abs_diff(r)>1||n.h!=1+l.max(r){return Err(bad())}
 if n.r!=0{stack.push((n.r,false,hi))}stack.push((id,true,hi));if n.l!=0{stack.push((n.l,false,Some(n.k)))}Ok(())
}
fn matches_delta(&mut self,parent:u64,root:u64,entries:&[(u128,&[u8])])->io::Result<bool>{
 let mut pending:std::collections::BTreeMap<u128,&[u8]>=entries.iter().copied().collect();
 let mut a=Vec::new();let mut b=Vec::new();if parent!=0{a.push((parent,false,None))}if root!=0{b.push((root,false,None))}
 let mut last=None;
 loop{
 if let(Some(&(x,false,hx)),Some(&(y,false,hy)))=(a.last(),b.last()){
 if x==y&&hx==hy{
 let affected=if matches!((last,hx),(Some(l),Some(h)) if l>=h){return Ok(false)}else{use std::ops::Bound::{Excluded,Unbounded};pending.range((last.map_or(Unbounded,Excluded),hx.map_or(Unbounded,Excluded))).next().is_some()};
 if !affected{let mut min=x;loop{let n=self.node(min)?;if n.l==0{if last.is_some_and(|l|n.k<=l){return Ok(false)}break}min=n.l;}let mut max=x;loop{let n=self.node(max)?;if n.r==0{if last.is_some_and(|l|n.k<=l)||hx.is_some_and(|h|n.k>=h){return Ok(false)}last=Some(n.k);break}max=n.r;}a.pop();b.pop();continue}
 }
 self.expand(&mut a,last)?;self.expand(&mut b,last)?;continue
 }
 if let Some(&(_,false,_))=a.last(){self.expand(&mut a,last)?;continue}
 if let Some(&(_,false,_))=b.last(){self.expand(&mut b,last)?;continue}
 let old=match a.last(){Some(&(id,true,_))=>Some(self.node(id)?),_=>None};let new=match b.last(){Some(&(id,true,_))=>Some(self.node(id)?),_=>None};
 match(old,new){
 (None,None)=>return Ok(pending.is_empty()),
 (Some(o),Some(n)) if o.k==n.k=>{if last.is_some_and(|k|k>=n.k){return Ok(false)}last=Some(n.k);a.pop();b.pop();if let Some(v)=pending.remove(&n.k){if self.get_ns(root,n.k)?.as_deref()!=Some(v){return Ok(false)}}else if o.v!=n.v&&self.get_ns(parent,o.k)?!=self.get_ns(root,n.k)?{return Ok(false)}},
 (o,Some(n)) if o.is_none_or(|o|n.k<o.k)=>{if last.is_some_and(|k|k>=n.k){return Ok(false)}last=Some(n.k);b.pop();let Some(v)=pending.remove(&n.k)else{return Ok(false)};if self.get_ns(root,n.k)?.as_deref()!=Some(v){return Ok(false)}},
 _=>return Ok(false)
 }
 }
}
pub fn put(&mut self,root:u64,k:u64,value:&[u8])->io::Result<u64>{self.put_batch(root, std::iter::once((k,value)))}
pub fn put_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u64,&'a [u8])>)->io::Result<u64>{root=self.stage_batch(root,entries.into_iter().map(|(k,v)|(k as u128,v)))?;self.pages.flush()?;Ok(root)}
fn materialize(&mut self,id:u64)->io::Result<u64>{if id&(1<<63)==0{return Ok(id)}let mut n=self.node(id)?;n.l=self.materialize(n.l)?;n.r=self.materialize(n.r)?;self.save(n)}
fn stage_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{self.staging=true;let result=(||{for(k,v)in entries{root=self.put_buffered(root,k,v)?;}Ok(root)})();self.staging=false;let result=result.and_then(|id|self.materialize(id));self.staged.clear();result}
// Value descriptors reference immutable older pages. A prefix extension
// writes only the suffix and a descriptor, never another copy of the prefix.
fn value_id(&mut self,mut root:u64,k:u128)->io::Result<u64>{while root!=0{let n=self.node(root)?;if k<n.k{root=n.l}else if k>n.k{root=n.r}else{return Ok(n.v)}}Ok(0)}
fn store_chunks(&mut self,value:&[u8])->io::Result<u64>{let mut next=0;for chunk in value.rchunks(PAYLOAD-8){let mut b=u64::to_le_bytes(next).to_vec();b.extend(chunk);next=self.pages.append_buffered(4,&b)?;}if next==0{next=self.pages.append_buffered(4,&0u64.to_le_bytes())?;}Ok(next)}
fn load_value(&mut self,id:u64)->io::Result<Vec<u8>>{
 if id==0{return Err(bad())}let (kind,first)=self.pages.read(id)?;if kind==4&&first.len()>=8&&num(&first,0)==0{return Ok(first[8..].to_vec())}

 // Validate the reachable DAG once before expanding it. Checked lengths prevent
 // tiny malicious descriptor graphs from triggering exponential materialization.
 let mut lengths=std::collections::BTreeMap::<u64,usize>::new();let mut stack=vec![(id,false)];
 while let Some((p,ready))=stack.pop(){if p==0{return Err(bad())}if lengths.contains_key(&p){continue}let(t,b)=self.pages.read(p)?;let (own,children)=match t{4 if b.len()>=8=>{let next=num(&b,0);if next>=p||(next!=0&&b.len()==8){return Err(bad())}(b.len()-8,if next==0{vec![]}else{vec![next]})},6 if b.len()==16=>{let a=num(&b,0);let z=num(&b,8);if a==0||z==0||a>=p||z>=p{return Err(bad())}(0,vec![a,z])},_=>return Err(bad())};
 if ready||children.is_empty(){let mut n=own;for c in children{let m=*lengths.get(&c).ok_or_else(bad)?;if t==6&&m==0{return Err(bad())}n=n.checked_add(m).filter(|n|*n<=64*1024*1024).ok_or_else(bad)?;}lengths.insert(p,n);}else{stack.push((p,true));for c in children{if !lengths.contains_key(&c){stack.push((c,false));}}}}
 let size=*lengths.get(&id).ok_or_else(bad)?;let mut out=Vec::new();out.try_reserve_exact(size).map_err(|_|bad())?;let mut stack=vec![id];while let Some(p)=stack.pop(){let(t,b)=self.pages.read(p)?;match t{4=>{out.extend(&b[8..]);let next=num(&b,0);if next!=0{stack.push(next)}},6=>{stack.push(num(&b,8));stack.push(num(&b,0));},_=>return Err(bad())}}if out.len()!=size{return Err(bad())}Ok(out)
}
fn put_buffered(&mut self,root:u64,k:u128,value:&[u8])->io::Result<u64>{if value.len()>64*1024*1024{return Err(bad())}let old=self.value_id(root,k)?;let next=if old!=0{let previous=self.load_value(old)?;if value==previous.as_slice(){old}else if value.starts_with(&previous){let suffix=self.store_chunks(&value[previous.len()..])?;let mut b=old.to_le_bytes().to_vec();b.extend(suffix.to_le_bytes());self.pages.append_buffered(6,&b)?}else{self.store_chunks(value)?}}else{self.store_chunks(value)?};self.insert(root,k,next)}
pub fn get(&mut self,root:u64,k:u64)->io::Result<Option<Vec<u8>>>{self.get_ns(root,k as u128)}
pub(crate) fn get_ns(&mut self,root:u64,k:u128)->io::Result<Option<Vec<u8>>>{let id=self.value_id(root,k)?;if id==0{Ok(None)}else{self.load_value(id).map(Some)}}

}
#[cfg(test)]mod tests{use super::*;#[test]fn historical_roots(){let p=std::env::temp_dir().join(format!("chronos-index-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let (old,root)={let mut d=DiskIndex::open(&p).unwrap();let mut root=0;for k in 0..32{root=d.put(root,k,&k.to_le_bytes()).unwrap();}let old=root;let large=vec![9;10000];root=d.put_batch(root,[(15,large.as_slice()),(33,b"batch".as_slice())]).unwrap();(old,root)};let mut d=DiskIndex::open(&p).unwrap();for k in 0u64..32{assert_eq!(d.get(old,k).unwrap(),Some(k.to_le_bytes().to_vec()));}assert_eq!(d.get(root,15).unwrap(),Some(vec![9;10000]));assert_eq!(d.get(root,33).unwrap(),Some(b"batch".to_vec()));assert_eq!(d.get(old,33).unwrap(),None);assert_eq!(d.get(root,99).unwrap(),None);drop(d);std::fs::remove_file(p).unwrap();}}

#[cfg(test)]mod prefix_pages_tests{use super::*;#[test]fn indexed_prefixes_share_pages(){let p=std::env::temp_dir().join(format!("chronos-disk-prefix-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let mut d=DiskIndex::open(&p).unwrap();let mut v=vec![42;65536];let first=d.put(0,7,&v).unwrap();let before=d.pages.count();let mut root=first;let mut roots=vec![first];for i in 0..32u8{v.push(i);root=d.put(root,7,&v).unwrap();roots.push(root);}assert!(d.pages.count()-before<=96);drop(d);let mut d=DiskIndex::open(&p).unwrap();for(i,root)in roots.into_iter().enumerate(){assert_eq!(d.get(root,7).unwrap().unwrap(),v[..65536+i]);}let mut branch=vec![42;65536];branch.push(99);let br=d.put(first,7,&branch).unwrap();assert_eq!(d.get(br,7).unwrap(),Some(branch));assert_eq!(d.get(root,7).unwrap(),Some(v));drop(d);std::fs::remove_file(p).unwrap();}}

#[cfg(test)]mod checkpoint_recovery_tests{use super::*;#[test]fn rejects_valid_checksum_wrong_checkpoint_and_reuses_repair(){let p=std::env::temp_dir().join(format!("chronos-checkpoint-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let (parent,wrong)={let mut d=DiskIndex::open(&p).unwrap();let parent=d.checkpoint(1,0,[(1,b"old".as_slice()),(2,b"stable".as_slice())]).unwrap();let wrong=d.put(parent,2,b"wrong").unwrap();let mut b=Vec::new();for n in [2,parent,wrong]{b.extend(n.to_le_bytes());}d.pages.append(5,&b).unwrap();(parent,wrong)};let (root,count)={let mut d=DiskIndex::open(&p).unwrap();let root=d.checkpoint(2,parent,[(1,b"new".as_slice())]).unwrap();assert_ne!(root,wrong);assert_eq!(d.get(root,1).unwrap().unwrap(),b"new");assert_eq!(d.get(root,2).unwrap().unwrap(),b"stable");assert_eq!(d.get(parent,1).unwrap().unwrap(),b"old");(root,d.pages.count())};let mut d=DiskIndex::open(&p).unwrap();assert_eq!(d.checkpoint(2,parent,[(1,b"new".as_slice())]).unwrap(),root);assert_eq!(d.pages.count(),count);assert!(d.checkpoint(3,root,[(1,b"a".as_slice()),(1,b"b".as_slice())]).is_err());drop(d);std::fs::remove_file(p).unwrap();}}

#[cfg(test)]mod malicious_value_tests{use super::*;#[test]fn rejects_exponential_descriptor_before_expansion(){let p=std::env::temp_dir().join(format!("chronos-dag-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let mut d=DiskIndex::open(&p).unwrap();let mut id=d.store_chunks(b"x").unwrap();for _ in 0..27{let mut b=id.to_le_bytes().to_vec();b.extend(id.to_le_bytes());id=d.pages.append_buffered(6,&b).unwrap();}assert!(d.load_value(id).is_err());let empty=d.store_chunks(b"").unwrap();assert_eq!(d.load_value(empty).unwrap(),b"");let a=d.store_chunks(b"abc").unwrap();let mut b=a.to_le_bytes().to_vec();b.extend(a.to_le_bytes());let twice=d.pages.append_buffered(6,&b).unwrap();assert_eq!(d.load_value(twice).unwrap(),b"abcabc");drop(d);std::fs::remove_file(p).unwrap();}}
