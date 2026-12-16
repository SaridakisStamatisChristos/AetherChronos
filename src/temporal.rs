use crate::{Database,Transaction,Snapshot};
use std::io;
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct Assertion{pub from:i64,pub until:i64,pub value:Option<Vec<u8>>}
fn invalid()->io::Error{io::Error::new(io::ErrorKind::InvalidData,"invalid temporal assertion")}
fn decode(mut b:&[u8])->io::Result<Vec<Assertion>>{let mut out=Vec::new();while !b.is_empty(){if b.len()<21{return Err(invalid())}let from=i64::from_le_bytes(b[..8].try_into().unwrap());let until=i64::from_le_bytes(b[8..16].try_into().unwrap());let tag=b[16];let n=u32::from_le_bytes(b[17..21].try_into().unwrap()) as usize;b=&b[21..];if from>=until||n>b.len()||tag>1||(tag==0&&n!=0){return Err(invalid())}out.push(Assertion{from,until,value:if tag==1{Some(b[..n].to_vec())}else{None}});b=&b[n..];}Ok(out)}
pub fn assert_valid(tx:&mut Transaction,key:u64,a:Assertion)->io::Result<()>{
 if a.from>=a.until{return Err(invalid())}
 let mut b=tx.get(key).map_or_else(Vec::new,|v|v.to_vec());decode(&b)?;
 let v=a.value.as_deref().unwrap_or(&[]);let n=u32::try_from(v.len()).map_err(|_|invalid())?;
 b.extend(a.from.to_le_bytes());b.extend(a.until.to_le_bytes());b.push(u8::from(a.value.is_some()));b.extend(n.to_le_bytes());b.extend(v);tx.put(key,b);Ok(())
}
pub fn assertions(s:&Snapshot,key:u64)->io::Result<Vec<Assertion>>{match s.get(key){Some(b)=>decode(&b),None=>Ok(Vec::new())}}
pub fn valid_at(s:&Snapshot,key:u64,time:i64)->io::Result<Option<Vec<u8>>>{Ok(assertions(s,key)?.into_iter().rev().find(|a|a.from<=time&&time<a.until).and_then(|a|a.value))}
pub fn history(db:&Database,key:u64,from:u64,until:u64)->io::Result<Vec<(u64,Vec<Assertion>)>>{
 if from>until||until>db.latest_id(){return Err(invalid())}
 let mut previous=if from==0{Vec::new()}else{assertions(&db.snapshot(from-1).ok_or_else(invalid)?,key)?};let mut out=Vec::new();
 for id in from..=until{let a=assertions(&db.snapshot(id).ok_or_else(invalid)?,key)?;if a!=previous{out.push((id,a.clone()));previous=a;}}Ok(out)
}

pub fn branch_history(db:&Database,branch:&str,key:u64,from:u64,until:u64)->io::Result<Vec<(u64,Vec<Assertion>)>>{if from>until||until>db.latest_id(){return Err(invalid())}let mut previous=Vec::new();let mut previous_raw=None;let mut out=Vec::new();for id in db.lineage(branch)?{if id>until{break}let snap=db.snapshot(id).ok_or_else(invalid)?;let raw=snap.get(key);if raw==previous_raw{continue}let a=match &raw{Some(v)=>decode(v)?,None=>Vec::new()};if a!=previous&&id>=from{out.push((id,a.clone()));}previous=a;previous_raw=raw;}Ok(out)}

 /// Return disjoint effective intervals, applying later assertions first.
 /// The result preserves tombstones and excludes unasserted gaps.
 pub fn effective_intervals(s:&Snapshot,key:u64,from:i64,until:i64)->io::Result<Vec<Assertion>>{
 if from>=until{return Err(invalid())}let a=assertions(s,key)?;let mut events=std::collections::BTreeMap::<i64,Vec<(bool,usize)>>::new();
 for(i,x)in a.iter().enumerate(){let l=x.from.max(from);let r=x.until.min(until);if l<r{events.entry(l).or_default().push((true,i));events.entry(r).or_default().push((false,i));}}
 let mut active=std::collections::BTreeSet::new();let mut previous=from;let mut out:Vec<Assertion>=Vec::new();
 for(t,changes)in events{if previous<t{if let Some(&i)=active.last(){let x:&Assertion=&a[i];if let Some(last)=out.last_mut(){if last.until==previous&&last.value==x.value{last.until=t;}else{out.push(Assertion{from:previous,until:t,value:x.value.clone()});}}else{out.push(Assertion{from:previous,until:t,value:x.value.clone()});}}}for(add,i)in changes{if add{active.insert(i);}else{active.remove(&i);}}previous=t;}Ok(out)
 }
