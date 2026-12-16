use crate::pages::{Pages,PAYLOAD};
use std::io;
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid disk index")}
fn num(b:&[u8],i:usize)->u64{u64::from_le_bytes(b[i..i+8].try_into().unwrap())}
const FANOUT:usize=160;
const STAGED:u64=1<<63;
#[derive(Clone,Debug)]
enum Node { Leaf(Vec<(u128,u64)>), Internal(Vec<(u128,u64)>) }
impl Node {
 fn entries(&self)->&[(u128,u64)]{match self{Self::Leaf(v)|Self::Internal(v)=>v}}
 fn max(&self)->io::Result<u128>{self.entries().last().map(|x|x.0).ok_or_else(bad)}
}
pub struct DiskIndex{staged:Vec<Node>,staging:bool,cache:std::collections::BTreeMap<u64,Node>,pages:Pages,checkpoints:std::collections::BTreeMap<(u64,u64),Vec<u64>>}
impl DiskIndex{
pub fn open(path:impl AsRef<std::path::Path>)->io::Result<Self>{let mut pages=Pages::open(path)?;let mut checkpoints=std::collections::BTreeMap::<(u64,u64),Vec<u64>>::new();for id in 1..=pages.count(){if let Ok((5,b))=pages.read(id){if b.len()==24{let root=num(&b,16);if root<id{checkpoints.entry((num(&b,0),num(&b,8))).or_default().push(root);}}}}Ok(Self{staged:Vec::new(),staging:false,cache:std::collections::BTreeMap::new(),pages,checkpoints})}
fn node(&mut self,id:u64)->io::Result<Node>{
 if id&STAGED!=0{return self.staged.get((id&!STAGED) as usize).cloned().ok_or_else(bad)}
 if let Some(n)=self.cache.get(&id){return Ok(n.clone())}
 let(t,b)=self.pages.read(id)?;
 if !matches!(t,7|8)||b.is_empty()||b.len()%24!=0||b.len()/24>FANOUT{return Err(bad())}
 let mut v=Vec::new();for c in b.chunks_exact(24){let k=u128::from_le_bytes(c[..16].try_into().unwrap());let p=num(c,16);if k>>64>2||p==0||p>=id||v.last().is_some_and(|x:&(u128,u64)|x.0>=k){return Err(bad())}v.push((k,p));}
 let n=if t==7{Node::Leaf(v)}else{Node::Internal(v)};
 if self.cache.len()>=4096{self.cache.clear()}self.cache.insert(id,n.clone());Ok(n)
}
fn save(&mut self,n:Node)->io::Result<u64>{
 if n.entries().is_empty()||n.entries().len()>FANOUT{return Err(bad())}
 if self.staging{let id=STAGED|self.staged.len() as u64;self.staged.push(n);return Ok(id)}
 let mut b=Vec::new();for(k,p)in n.entries(){b.extend(k.to_le_bytes());b.extend(p.to_le_bytes());}self.pages.append_buffered(if matches!(n,Node::Leaf(_)){7}else{8},&b)
}
fn insert_rec(&mut self,id:u64,k:u128,value:u64)->io::Result<Vec<(u128,u64)>>{
 let n=if id==0{Node::Leaf(Vec::new())}else{self.node(id)?};
 let (leaf,mut v)=match n{Node::Leaf(v)=>(true,v),Node::Internal(v)=>(false,v)};
 if leaf{match v.binary_search_by_key(&k,|x|x.0){Ok(i)=>v[i].1=value,Err(i)=>v.insert(i,(k,value))}}
 else{let i=v.partition_point(|x|x.0<k).min(v.len()-1);let replacement=self.insert_rec(v[i].1,k,value)?;v.splice(i..i+1,replacement);}
 let right=if v.len()>FANOUT{Some(v.split_off(v.len()/2))}else{None};
 let mut out=Vec::new();for part in std::iter::once(v).chain(right){let max=part.last().ok_or_else(bad)?.0;let p=self.save(if leaf{Node::Leaf(part)}else{Node::Internal(part)})?;out.push((max,p));}Ok(out)
}
fn insert(&mut self,id:u64,k:u128,v:u64)->io::Result<u64>{let parts=self.insert_rec(id,k,v)?;if parts.len()==1{Ok(parts[0].1)}else{self.save(Node::Internal(parts))}}
pub(crate) fn checkpoint<'a>(&mut self,version:u64,parent:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{let entries:Vec<_>=entries.into_iter().collect();let mut unique=std::collections::BTreeSet::new();if entries.iter().any(|(k,_)|*k>>64>2||!unique.insert(*k)){return Err(bad())}let candidates=self.checkpoints.get(&(version,parent)).cloned().unwrap_or_default();for root in candidates.into_iter().rev(){if self.matches_delta(parent,root,&entries).unwrap_or(false){return Ok(root)}}let root=self.stage_batch(parent,entries.iter().copied())?;if !self.matches_delta(parent,root,&entries)?{return Err(bad())}let mut b=Vec::new();for n in [version,parent,root]{b.extend(n.to_le_bytes());}self.pages.append_buffered(5,&b)?;self.pages.flush()?;self.checkpoints.entry((version,parent)).or_default().push(root);Ok(root)}
// Validate complete ordered trees before accepting a recovered checkpoint.
fn collect(&mut self,id:u64,root:bool,depth:usize,out:&mut std::collections::BTreeMap<u128,u64>)->io::Result<usize>{
 if depth>64{return Err(bad())}
 let n=self.node(id)?;let v=n.entries();
 if !root&&v.len()<FANOUT/2{return Err(bad())}
 match n{Node::Leaf(v)=>{for(k,p)in v{if out.last_key_value().is_some_and(|(last,_)|*last>=k){return Err(bad())}out.insert(k,p);}Ok(0)},
 Node::Internal(v)=>{if v.len()<2{return Err(bad())}let mut height=None;for(k,p)in v{let h=self.collect(p,false,depth+1,out)?;if height.is_some_and(|old|old!=h)||out.last_key_value().map(|x|*x.0)!=Some(k){return Err(bad())}height=Some(h);}Ok(height.ok_or_else(bad)?+1)}}
}
fn matches_delta(&mut self,parent:u64,root:u64,entries:&[(u128,&[u8])])->io::Result<bool>{
 let mut old=std::collections::BTreeMap::new();let mut new=std::collections::BTreeMap::new();
 if parent!=0{self.collect(parent,true,0,&mut old)?;}if root!=0{self.collect(root,true,0,&mut new)?;}
 for &(k,v) in entries{let Some(p)=new.remove(&k)else{return Ok(false)};if self.load_value(p)?.as_slice()!=v{return Ok(false)}old.remove(&k);}
 if old.len()!=new.len(){return Ok(false)}
 for(k,p)in old{let Some(&q)=new.get(&k)else{return Ok(false)};if p!=q&&self.load_value(p)?!=self.load_value(q)?{return Ok(false)}}Ok(true)
}
pub fn range(&mut self,root:u64,lo:u64,hi:u64)->io::Result<Vec<(u64,Vec<u8>)>>{
 let mut out=Vec::new();if root==0||lo>hi{return Ok(out)}let mut stack=vec![root];while let Some(id)=stack.pop(){match self.node(id)?{Node::Leaf(v)=>{for(k,p)in v{if k>=lo as u128&&k<=hi as u128{out.push((k as u64,self.load_value(p)?));}}},Node::Internal(v)=>{for(_,p)in v.into_iter().rev(){stack.push(p)}}}}Ok(out)
}
pub fn put(&mut self,root:u64,k:u64,value:&[u8])->io::Result<u64>{self.put_batch(root, std::iter::once((k,value)))}
pub fn put_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u64,&'a [u8])>)->io::Result<u64>{root=self.stage_batch(root,entries.into_iter().map(|(k,v)|(k as u128,v)))?;self.pages.flush()?;Ok(root)}
fn materialize(&mut self,id:u64)->io::Result<u64>{if id&STAGED==0{return Ok(id)}let mut n=self.node(id)?;if let Node::Internal(v)=&mut n{for(_,p)in v{*p=self.materialize(*p)?;}}self.save(n)}
fn stage_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{self.staging=true;let result=(||{for(k,v)in entries{root=self.put_buffered(root,k,v)?;}Ok(root)})();self.staging=false;let result=result.and_then(|id|self.materialize(id));self.staged.clear();result}
// Value descriptors reference immutable older pages. A prefix extension
// writes only the suffix and a descriptor, never another copy of the prefix.
fn value_id(&mut self,mut root:u64,k:u128)->io::Result<u64>{while root!=0{match self.node(root)?{Node::Leaf(v)=>return Ok(v.binary_search_by_key(&k,|x|x.0).ok().map_or(0,|i|v[i].1)),Node::Internal(v)=>{let i=v.partition_point(|x|x.0<k);if i==v.len(){return Ok(0)}root=v[i].1;}}}Ok(0)}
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

#[cfg(test)]
mod packed_tree_tests {
 use super::*;
 #[test] fn splits_ranges_and_branch_roots(){
 let p=std::env::temp_dir().join(format!("chronos-packed-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
 let mut d=DiskIndex::open(&p).unwrap();
 let values:Vec<_>=(0..1000u64).rev().map(|k|(k,k.to_le_bytes())).collect();
 let root=d.put_batch(0,values.iter().map(|(k,v)|(*k,v.as_slice()))).unwrap();
 let branch=d.put(root,500,b"branch").unwrap();
 assert_eq!(d.get(root,500).unwrap(),Some(500u64.to_le_bytes().to_vec()));
 assert_eq!(d.get(branch,500).unwrap(),Some(b"branch".to_vec()));
 let range=d.range(root,100,200).unwrap();assert_eq!(range.len(),101);assert!(range.windows(2).all(|w|w[0].0+1==w[1].0));
 let mut map=std::collections::BTreeMap::new();d.collect(root,true,0,&mut map).unwrap();assert_eq!(map.len(),1000);
 drop(d);let mut d=DiskIndex::open(&p).unwrap();assert_eq!(d.get(branch,500).unwrap(),Some(b"branch".to_vec()));drop(d);std::fs::remove_file(p).unwrap();
 }
}
