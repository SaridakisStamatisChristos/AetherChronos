use crate::pages::{Pages,PAYLOAD};
use std::io;
fn bad()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid disk index")}
fn num(b:&[u8],i:usize)->u64{u64::from_le_bytes(b[i..i+8].try_into().unwrap())}
const FANOUT:usize=160;
use std::sync::Arc;
#[derive(Default,Clone,Copy,Debug)]
pub struct CacheStats{pub hits:u64,pub misses:u64,pub evictions:u64}
struct ClockCache{slots:Vec<Option<(u64,Arc<Node>,bool)>>,map:std::collections::BTreeMap<u64,usize>,hand:usize,stats:CacheStats}
impl ClockCache{
 fn new(cap:usize)->Self{Self{slots:vec![None;cap],map:Default::default(),hand:0,stats:Default::default()}}
 fn get(&mut self,id:u64)->Option<Arc<Node>>{if let Some(&i)=self.map.get(&id){if let Some((_,n,used))=&mut self.slots[i]{*used=true;self.stats.hits+=1;return Some(n.clone())}}self.stats.misses+=1;None}
 fn insert(&mut self,id:u64,n:Arc<Node>){if self.map.contains_key(&id){return}loop{let i=self.hand;self.hand=(i+1)%self.slots.len();match &mut self.slots[i]{Some((_,_,used)) if *used=>{*used=false;continue},_=>{}}if let Some((old,_,_))=self.slots[i].take(){self.map.remove(&old);self.stats.evictions+=1;}self.slots[i]=Some((id,n,true));self.map.insert(id,i);break}}
}

const STAGED:u64=1<<63;
const INLINE:u64=1<<62;
const SLOT:u64=1<<61;
const SMALL:usize=128;
fn inline(v:&[u8])->u64{let mut b=[0u8;8];b[..v.len()].copy_from_slice(v);b[7]=0x40|v.len() as u8;u64::from_le_bytes(b)}
fn inline_bytes(id:u64)->io::Result<Vec<u8>>{let b=id.to_le_bytes();let n=(b[7]&15) as usize;if n>7||b[7]!=(0x40|n as u8)||b[n..7].iter().any(|&x|x!=0){return Err(bad())}Ok(b[..n].to_vec())}
#[derive(Clone,Debug)]
enum Node { Leaf(Vec<(u128,u64)>), Internal(Vec<(u128,u64)>) }
impl Node {
 fn entries(&self)->&[(u128,u64)]{match self{Self::Leaf(v)|Self::Internal(v)=>v}}
 fn max(&self)->io::Result<u128>{self.entries().last().map(|x|x.0).ok_or_else(bad)}
}
pub struct DiskIndex{staged:Vec<Node>,staging:bool,small:Vec<Vec<u8>>,small_ids:Vec<u64>,cache:std::sync::Mutex<ClockCache>,pages:Pages,recovery_pending:bool,checkpoints:std::collections::BTreeMap<(u64,u64),Vec<u64>>}
impl DiskIndex{
pub fn open(path:impl AsRef<std::path::Path>)->io::Result<Self>{let pages=Pages::open(path)?;let recovery_pending=pages.count()!=0;let checkpoints=Default::default();Ok(Self{staged:Vec::new(),staging:false,small:Vec::new(),small_ids:Vec::new(),cache:std::sync::Mutex::new(ClockCache::new(4096)),pages,recovery_pending,checkpoints})}
fn discover_checkpoints(&mut self)->io::Result<()> {if !self.recovery_pending{return Ok(())}for id in 1..=self.pages.count(){if self.pages.kind_hint(id)?!=5{continue}if let Ok((5,b))=self.pages.read(id){if b.len()==24{let root=num(&b,16);if root<id{self.checkpoints.entry((num(&b,0),num(&b,8))).or_default().push(root);}}}}self.recovery_pending=false;Ok(())}
pub fn cache_stats(&self)->CacheStats{self.cache.lock().unwrap().stats}
fn node(&self,id:u64)->io::Result<Node>{
 if id&STAGED!=0{return self.staged.get((id&!STAGED) as usize).cloned().ok_or_else(bad)}
 if let Some(n)=self.cache.lock().unwrap().get(id){return Ok((*n).clone())}
 let(t,b)=self.pages.read(id)?;
 if !matches!(t,7|8)||b.is_empty()||b.len()%24!=0||b.len()/24>FANOUT{return Err(bad())}
 let mut v=Vec::new();for c in b.chunks_exact(24){let k=u128::from_le_bytes(c[..16].try_into().unwrap());let p=num(c,16);if k>>64>2||p==0||(if t==7&&p&INLINE!=0{inline_bytes(p).is_err()}else if t==7&&p&SLOT!=0{let page=(p&!SLOT)>>8;page==0||page>=id}else{p>=id})||v.last().is_some_and(|x:&(u128,u64)|x.0>=k){return Err(bad())}v.push((k,p));}
 let n=if t==7{Node::Leaf(v)}else{Node::Internal(v)};
 self.cache.lock().unwrap().insert(id,Arc::new(n.clone()));Ok(n)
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
pub(crate) fn checkpoint<'a>(&mut self,version:u64,parent:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{let entries:Vec<_>=entries.into_iter().collect();let mut unique=std::collections::BTreeSet::new();if entries.iter().any(|(k,_)|*k>>64>2||!unique.insert(*k)){return Err(bad())}self.discover_checkpoints()?;let candidates=self.checkpoints.get(&(version,parent)).cloned().unwrap_or_default();for root in candidates.into_iter().rev(){if self.matches_delta(parent,root,&entries).unwrap_or(false){return Ok(root)}}let root=self.stage_batch(parent,entries.iter().copied())?;for &(k,v) in &entries{if self.get_ns(root,k)?.as_deref()!=Some(v){return Err(bad())}}let mut b=Vec::new();for n in [version,parent,root]{b.extend(n.to_le_bytes());}self.pages.append_buffered(5,&b)?;self.pages.flush()?;self.checkpoints.entry((version,parent)).or_default().push(root);Ok(root)}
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
pub fn range(&self,root:u64,lo:u64,hi:u64)->io::Result<Vec<(u64,Vec<u8>)>>{
 let mut out=Vec::new();if root==0||lo>hi{return Ok(out)}let mut stack=vec![root];while let Some(id)=stack.pop(){match self.node(id)?{Node::Leaf(v)=>{for(k,p)in v{if k>=lo as u128&&k<=hi as u128{out.push((k as u64,self.load_value(p)?));}}},Node::Internal(v)=>{let first=v.partition_point(|x|x.0<lo as u128);let last=v.partition_point(|x|x.0<hi as u128);if first<v.len(){for &(_,p) in v[first..=last.min(v.len()-1)].iter().rev(){stack.push(p)}}}}}Ok(out)
}
pub fn put(&mut self,root:u64,k:u64,value:&[u8])->io::Result<u64>{self.put_batch(root, std::iter::once((k,value)))}
pub fn put_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u64,&'a [u8])>)->io::Result<u64>{root=self.stage_batch(root,entries.into_iter().map(|(k,v)|(k as u128,v)))?;self.pages.flush()?;Ok(root)}
fn materialize(&mut self,id:u64)->io::Result<u64>{if id&STAGED==0{return Ok(id)}let mut n=self.node(id)?;match &mut n{Node::Internal(v)=>{for(_,p)in v{*p=self.materialize(*p)?;}},Node::Leaf(v)=>{for(_,p)in v{if *p&STAGED!=0{*p=*self.small_ids.get((*p&!STAGED) as usize).ok_or_else(bad)?;}}}}self.save(n)}
fn stage_batch<'a>(&mut self,mut root:u64,entries:impl IntoIterator<Item=(u128,&'a [u8])>)->io::Result<u64>{let entries:std::collections::BTreeMap<_,_>=entries.into_iter().collect();self.staging=true;let result=(||{for(k,v)in entries{root=self.put_buffered(root,k,v)?;}Ok(root)})();self.staging=false;let result=result.and_then(|id|{self.flush_small()?;self.materialize(id)});self.staged.clear();self.small.clear();self.small_ids.clear();result}
// Value descriptors reference immutable older pages. A prefix extension
// writes only the suffix and a descriptor, never another copy of the prefix.
fn value_id(&self,mut root:u64,k:u128)->io::Result<u64>{while root!=0{match self.node(root)?{Node::Leaf(v)=>return Ok(v.binary_search_by_key(&k,|x|x.0).ok().map_or(0,|i|v[i].1)),Node::Internal(v)=>{let i=v.partition_point(|x|x.0<k);if i==v.len(){return Ok(0)}root=v[i].1;}}}Ok(0)}
fn flush_small(&mut self)->io::Result<()> {let mut i=0;while i<self.small.len(){let start=i;let mut size=2;while i<self.small.len()&&i-start<255&&size+4+self.small[i].len()<=PAYLOAD{size+=4+self.small[i].len();i+=1;}let count=i-start;if count==0{return Err(bad())}let mut b=vec![0;2+4*count];b[..2].copy_from_slice(&(count as u16).to_le_bytes());for (j,v) in self.small[start..i].iter().enumerate(){let off=b.len();b[2+4*j..4+4*j].copy_from_slice(&(off as u16).to_le_bytes());b[4+4*j..6+4*j].copy_from_slice(&(v.len() as u16).to_le_bytes());b.extend(v);}let page=self.pages.append_buffered(9,&b)?;if page>=SLOT>>8{return Err(bad())}for j in 0..count{self.small_ids.push(SLOT|(page<<8)|j as u64);}}Ok(())}
fn store_chunks(&mut self,value:&[u8])->io::Result<u64>{let mut next=0;for chunk in value.rchunks(PAYLOAD-8){let mut b=u64::to_le_bytes(next).to_vec();b.extend(chunk);next=self.pages.append_buffered(4,&b)?;}if next==0{next=self.pages.append_buffered(4,&0u64.to_le_bytes())?;}Ok(next)}
fn load_value(&self,id:u64)->io::Result<Vec<u8>>{
 if id&STAGED!=0{return self.small.get((id&!STAGED) as usize).cloned().ok_or_else(bad)}if id&INLINE!=0{return inline_bytes(id)}if id&SLOT!=0{let page=(id&!SLOT)>>8;let slot=(id&255) as usize;let(t,b)=self.pages.read(page)?;if t!=9||b.len()<2{return Err(bad())}let n=u16::from_le_bytes(b[..2].try_into().unwrap()) as usize;if n==0||n>255||slot>=n||2+4*n>b.len(){return Err(bad())}let mut end=2+4*n;let mut result=None;for j in 0..n{let off=u16::from_le_bytes(b[2+4*j..4+4*j].try_into().unwrap()) as usize;let len=u16::from_le_bytes(b[4+4*j..6+4*j].try_into().unwrap()) as usize;if off!=end||len<8||len>SMALL||off+len>b.len(){return Err(bad())}end=off+len;if j==slot{result=Some(b[off..end].to_vec());}}if end!=b.len(){return Err(bad())}return result.ok_or_else(bad)}if id==0{return Err(bad())}let (kind,first)=self.pages.read(id)?;if kind==4&&first.len()>=8&&num(&first,0)==0{return Ok(first[8..].to_vec())}

 // Validate the reachable DAG once before expanding it. Checked lengths prevent
 // tiny malicious descriptor graphs from triggering exponential materialization.
 let mut lengths=std::collections::BTreeMap::<u64,usize>::new();let mut stack=vec![(id,false)];
 while let Some((p,ready))=stack.pop(){if p==0{return Err(bad())}if lengths.contains_key(&p){continue}let(t,b)=self.pages.read(p)?;let (own,children)=match t{4 if b.len()>=8=>{let next=num(&b,0);if next>=p||(next!=0&&b.len()==8){return Err(bad())}(b.len()-8,if next==0{vec![]}else{vec![next]})},6|10 if (t==6&&b.len()==16)||(t==10&&b.len()==32)=>{let a=num(&b,0);let z=num(&b,8);if a==0||z==0||a>=p||z>=p{return Err(bad())}(0,vec![a,z])},_=>return Err(bad())};
 if ready||children.is_empty(){let mut n=own;for c in children{let m=*lengths.get(&c).ok_or_else(bad)?;if matches!(t,6|10)&&m==0{return Err(bad())}n=n.checked_add(m).filter(|n|*n<=64*1024*1024).ok_or_else(bad)?;}lengths.insert(p,n);}else{stack.push((p,true));for c in children{if !lengths.contains_key(&c){stack.push((c,false));}}}}
 let size=*lengths.get(&id).ok_or_else(bad)?;let mut out=Vec::new();out.try_reserve_exact(size).map_err(|_|bad())?;let mut stack=vec![id];while let Some(p)=stack.pop(){let(t,b)=self.pages.read(p)?;match t{4=>{out.extend(&b[8..]);let next=num(&b,0);if next!=0{stack.push(next)}},6|10=>{stack.push(num(&b,8));stack.push(num(&b,0));},_=>return Err(bad())}}if out.len()!=size{return Err(bad())}Ok(out)
}
// Journal replay may use an authenticated parent value and its exact suffix.
pub(crate) fn checkpoint_stored(&mut self,version:u64,parent:u64,entries:&[(u128,Arc<crate::StoredValue>)])->io::Result<u64>{
 self.discover_checkpoints()?;
 if self.checkpoints.contains_key(&(version,parent)){let full:Vec<_>=entries.iter().map(|(k,v)|(*k,v.bytes())).collect();return self.checkpoint(version,parent,full.iter().map(|(k,v)|(*k,v.as_ref())))}
 let mut root=parent;self.staging=true;
 let result=(||->io::Result<u64>{for(k,v)in entries{let old=self.value_id(root,*k)?;if v.prefix.is_some()&&old!=0&&old&(INLINE|SLOT|STAGED)==0{let suffix=self.store_chunks(&v.suffix)?;let mut b=old.to_le_bytes().to_vec();b.extend(suffix.to_le_bytes());let kind=if *k>>64==2{if let Some((lo,hi))=crate::temporal::chunk_bounds(&v.suffix)?{b.extend(lo.to_le_bytes());b.extend(hi.to_le_bytes());10}else{6}}else{6};let next=self.pages.append_buffered(kind,&b)?;root=self.insert(root,*k,next)?;}else{root=self.put_buffered(root,*k,&v.bytes())?;}}Ok(root)})();
 self.staging=false;let result=result.and_then(|id|{self.flush_small()?;self.materialize(id)});self.staged.clear();self.small.clear();self.small_ids.clear();let root=result?;
 let mut b=Vec::new();for n in [version,parent,root]{b.extend(n.to_le_bytes());}self.pages.append_buffered(5,&b)?;self.pages.flush()?;self.checkpoints.entry((version,parent)).or_default().push(root);Ok(root)
}
fn put_buffered(&mut self,root:u64,k:u128,value:&[u8])->io::Result<u64>{if value.len()>64*1024*1024{return Err(bad())}let existing=self.value_id(root,k)?;if existing!=0&&self.load_value(existing)?.as_slice()==value{return Ok(root)}if value.len()<=7{return self.insert(root,k,inline(value))}if value.len()<=SMALL{let id=STAGED|self.small.len() as u64;self.small.push(value.to_vec());return self.insert(root,k,id)}let old=existing;let next=if old!=0&&old&(INLINE|SLOT|STAGED)==0{let previous=self.load_value(old)?;if value==previous.as_slice(){old}else if value.starts_with(&previous){let suffix=self.store_chunks(&value[previous.len()..])?;let mut b=old.to_le_bytes().to_vec();b.extend(suffix.to_le_bytes());self.pages.append_buffered(6,&b)?}else{self.store_chunks(value)?}}else{self.store_chunks(value)?};self.insert(root,k,next)}
fn account_fragment(total: usize, len: usize) -> io::Result<usize> {
    if len == 0 { return Err(bad()); }
    total.checked_add(len).filter(|&n| n <= crate::LIMIT).ok_or_else(bad)
}

pub(crate) fn temporal_at(&self, root: u64, key: u64, time: i64) -> io::Result<Option<Vec<u8>>> {
    let mut id = self.value_id(root, crate::TEMP | key as u128)?;
    if id == 0 { return Ok(None); }
    let mut total = 0;
    // The outer Option distinguishes a matching tombstone from no match.
    let mut hit = None;
    while id & (INLINE | SLOT | STAGED) == 0 {
        let (kind, bytes) = self.pages.read(id)?;
        let expected = match kind {
            6 => 16,
            10 => 32,
            _ => break,
        };
        if bytes.len() != expected { return Err(bad()); }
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
            if matched { hit = Some(value); }
        }
        id = parent;
    }
    let base = self.load_value(id)?;
    // Empty standalone histories are valid, empty descriptor children are not.
    if total != 0 { Self::account_fragment(total, base.len())?; }
    if let Some(value) = hit {
        crate::temporal::validate_bytes(&base)?;
        return Ok(value);
    }
    crate::temporal::valid_bytes(&base, time)
}
pub fn get(&mut self,root:u64,k:u64)->io::Result<Option<Vec<u8>>>{self.get_ns(root,k as u128)}
pub(crate) fn get_ns(&self,root:u64,k:u128)->io::Result<Option<Vec<u8>>>{let id=self.value_id(root,k)?;if id==0{Ok(None)}else{self.load_value(id).map(Some)}}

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

#[cfg(test)]mod slotted_tests{use super::*;#[test]fn packed_small_values(){let p=std::env::temp_dir().join(format!("chronos-slots-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let mut d=DiskIndex::open(&p).unwrap();let values:Vec<_>=(0..500u64).map(|k|(k,vec![k as u8;(k%129) as usize])).collect();let root=d.put_batch(0,values.iter().map(|(k,v)|(*k,v.as_slice()))).unwrap();assert!(d.pages.count()<50);let branch=d.put(root,10,&vec![1;9000]).unwrap();drop(d);let mut d=DiskIndex::open(&p).unwrap();for(k,v)in values{assert_eq!(d.get(root,k).unwrap(),Some(v));}assert_eq!(d.get(branch,10).unwrap(),Some(vec![1;9000]));drop(d);std::fs::remove_file(p).unwrap();}}

#[cfg(test)]mod clock_tests{use super::*;#[test]fn clock_is_bounded_and_counts_hits(){let mut c=ClockCache::new(2);let n=Arc::new(Node::Leaf(vec![(1,1)]));c.insert(1,n.clone());c.insert(2,n.clone());assert!(c.get(1).is_some());c.insert(3,n);assert_eq!(c.map.len(),2);assert_eq!(c.stats.evictions,1);assert_eq!(c.stats.hits,1);assert!(c.get(99).is_none());assert_eq!(c.stats.misses,1);}}

#[cfg(test)]mod coalescing_tests{use super::*;#[test]fn repeated_keys_and_noop_roots(){let p=std::env::temp_dir().join(format!("chronos-coalesce-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));let mut d=DiskIndex::open(&p).unwrap();let a=d.put_batch(0,[(1,b"first".as_slice()),(1,b"last".as_slice())]).unwrap();assert_eq!(d.get(a,1).unwrap(),Some(b"last".to_vec()));let count=d.pages.count();let b=d.put(a,1,b"last").unwrap();assert_eq!(a,b);assert_eq!(count,d.pages.count());drop(d);std::fs::remove_file(p).unwrap();}}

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
            "chronos-empty-child-{}-{}", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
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
            assert_eq!(disk.temporal_at(root, 0, 0).unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        drop(disk);
        std::fs::remove_file(path)
    }
}
