import sqlite3,sys,time,os
p=sys.argv[1]
n=int(sys.argv[2]) if len(sys.argv)>2 else 1000000
assert n>0
with open(p,'xb'): pass
d=sqlite3.connect(p)
d.execute('PRAGMA journal_mode=DELETE')
d.execute('PRAGMA synchronous=FULL')
d.execute('CREATE TABLE kv(k INTEGER PRIMARY KEY,v BLOB)')
d.commit()
t=time.perf_counter()
for base in range(0,n,1000):
    with d:
        d.executemany('INSERT INTO kv VALUES (?,?)',((k,k.to_bytes(8,'little')) for k in range(base,min(n,base+1000))))
print('insert_seconds=',time.perf_counter()-t)
t=time.perf_counter()
x=1
for _ in range(min(n,100000)):
    x=(x*6364136223846793005+1)&((1<<64)-1)
    k=x%n
    assert d.execute('SELECT v FROM kv WHERE k=?',(k,)).fetchone()[0]==k.to_bytes(8,'little')
print('lookup_seconds=',time.perf_counter()-t)
print('database_bytes=',os.path.getsize(p))
d.close()
