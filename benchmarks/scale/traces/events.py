# Trace events: one real GPU trace, repeated for 704 GPUs with small random timing changes and one slow GPU.
import json,sys,time,os,urllib.request,urllib.parse,numpy as np,pyarrow as pa,pyarrow.parquet as pq,duckdb
src,out=sys.argv[1],sys.argv[2]; G=704; BAD=333
ev=[e for e in json.load(open(src))["traceEvents"] if e.get("ph")=="X" and "dur" in e]; t0=min(float(e["ts"]) for e in ev); step=max(float(e["ts"]) for e in ev)-t0
ev=[e for e in ev if float(e["ts"])-t0<step/3]                       # one training step
tr={}; rows=[]
for e in sorted(ev,key=lambda e:(str(e["pid"]),str(e["tid"]),float(e["ts"]),-float(e["dur"]))):
    k=(str(e["pid"]),str(e["tid"])); st=tr.setdefault(k,[]); s=float(e["ts"])-t0; d=float(e["dur"])
    while st and s>=st[-1][1]-1e-6: st.pop()
    path=(st[-1][0]+";" if st else "")+e["name"][:80]; r=dict(track=len(tr) if len(st)==0 else st[-1][3],s=s,d=d,name=e["name"][:80],cat=e.get("cat",""),depth=len(st),path=path,kids=0.0); r["track"]=list(tr).index(k)
    if st: st[-1][2]["kids"]+=d
    rows.append(r); st.append((path,s+d,r,r["track"]))
n=len(rows); print(f"{n:,} timed events in one step on one GPU, {len({r['path'] for r in rows}):,} distinct call paths, {len(tr)} tracks; {n*G/1e6:.1f} M events for {G} GPUs")
rng=np.random.default_rng(0); a=lambda k,t:np.array([r[k] for r in rows],t); s,d,kids=a("s","f8"),a("d","f8"),a("kids","f8"); names,ni=np.unique(a("name",object).astype(str),return_inverse=True); cats,ci=np.unique(a("cat",object).astype(str),return_inverse=True); paths,pi=np.unique(a("path",object).astype(str),return_inverse=True)
kern=[i for i,c in enumerate(cats) if "kernel" in c]; big=np.argmax(np.bincount(ni,weights=d*np.isin(ci,kern))); order=np.lexsort((s,a("track","i4")))
t=time.time(); w=None
for g in range(G):
    j=rng.normal(1,.03,n).clip(.8,1.2); j[ni==big]*=2 if g==BAD else 1
    b=pa.record_batch({"gpu":pa.array(np.full(n,g,"u2")),"track":pa.array(a("track","u2")[order]) if g==0 else trk,"start_ns":pa.array(((s*1.0+rng.normal(0,5))*1000).clip(0).astype("u8")[order]),"dur_ns":pa.array((d*j*1000).astype("u4")[order]),"self_ns":pa.array(((d-kids).clip(0)*j*1000).astype("u4")[order]),"depth":pa.array(a("depth","u1")[order]) if g==0 else dep,"name":pa.DictionaryArray.from_arrays(ni[order].astype("i4"),names.astype(object)),"cat":pa.DictionaryArray.from_arrays(ci[order].astype("i4"),cats.astype(object)),"path":pa.DictionaryArray.from_arrays(pi[order].astype("i4"),paths.astype(object))})
    if g==0: trk,dep=b["track"],b["depth"]; w=pq.ParquetWriter(out,b.schema,compression="zstd")
    w.write_table(pa.Table.from_batches([b]),row_group_size=n) if g%1==0 else None
w.close(); z=os.path.getsize(out); print(f"Parquet {z/1e6:.0f} MB, {z/G/1e6:.2f} MB per GPU per step, {z/n/G:.1f} bytes per event, written in {time.time()-t:.1f} s")
bn=names[big].replace("'","''")
def ch(q,body=b""): return urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:18123/?query="+urllib.parse.quote(q),body),timeout=60).read()
Q={"flame graph, all GPUs":"select path, sum(self_ns) x from T group by path order by x desc","slowest GPU for one kernel":f"select gpu, sum(dur_ns) x from T where name='{bn}' group by gpu order by x desc limit 1","flame graph difference, slow GPU against the rest":f"select path, sumIf(self_ns,gpu={BAD}) - sumIf(self_ns,gpu<>{BAD})/{G-1} x from T group by path order by x desc limit 20","timeline of one GPU, events over 1 pixel":f"select track,start_ns,dur_ns,name from T where gpu=5 and dur_ns>={int(step/3*1000/2000)}"}
c=duckdb.connect(); c.execute("set threads=8")
def med(f): 
    v=[]; 
    for _ in range(7): t=time.time(); r=f(); v.append((time.time()-t)*1e3)
    return sorted(v)[3],r
ch("drop table if exists ev"); ch("create table ev(gpu UInt16,track UInt16,start_ns UInt64 codec(Delta,ZSTD),dur_ns UInt32 codec(ZSTD),self_ns UInt32 codec(ZSTD),depth UInt8,name LowCardinality(String),cat LowCardinality(String),path LowCardinality(String)) engine=MergeTree order by (gpu,track,start_ns)")
t=time.time(); ch("insert into ev format Parquet",open(out,"rb").read()); print(f"ClickHouse loaded in {time.time()-t:.1f} s,",ch("select round(sum(bytes_on_disk)/1e6), round(sum(bytes_on_disk)/sum(rows),1) from system.parts where active and table='ev' format TSV").decode().split(),"MB, bytes per event")
for k,q in Q.items():
    dq=q.replace("T ",f"'{out}' ",1).replace("from T","from '"+out+"'"); import re; dq=re.sub(r"sumIf\((\w+),([^)]+)\)",r"sum(\1) filter (where \2)",dq)
    x,r=med(lambda:c.execute(dq).fetchall()); y,rc=med(lambda:ch(q.replace("from T","from ev")+" format TSV")); rc=[l.split("\t") for l in rc.decode().strip().split("\n")]
    same=len(r)==len(rc) and (k!="slowest GPU for one kernel" or (r[0][0]==BAD==int(rc[0][0]))) and (not k.startswith("flame") or r[0][0].replace("\\","")==rc[0][0].replace("\\","")); print(f"{k}: Parquet+DuckDB {x:.0f} ms, ClickHouse {y:.0f} ms, {len(r)} rows, answers agree: {same}")
