// One workload, several stores. 64 writers x 50 metrics x 10,000 steps = 32M values,
// arriving in step order, 100 steps at a time, from 8 threads.
use postgres::{Client, NoTls};
use std::{fs, io::{BufRead, BufReader, Read, Write}, net::TcpStream, os::unix::fs::FileExt, sync::Arc, thread, time::Instant};

mod live;
mod shape;
mod long;
const W: usize = 64; const M: usize = match option_env!("BIG") { None => 50, Some(s) => { let (b, mut i, mut n) = (s.as_bytes(), 0, 0); while i < b.len() { n = n * 10 + (b[i] - b'0') as usize; i += 1; } if n < 50 { 1000 } else { n } } }; /* BIG=1 means 1,000 */ const S: usize = W * M; const T: usize = 10_000;
const BATCH: usize = 100; const SEG: usize = 1000; const K: usize = 10; const NB: usize = T / K; const TH: usize = 8;
const SPIKE: (usize, usize) = (1234, 7777);
type R<X> = Result<X, Box<dyn std::error::Error + Send + Sync>>;
type Chart = Vec<[f32; 2]>; // W*NB of (min,max)

fn val(s: usize, t: usize) -> f32 {
    if (s, t) == SPIKE { return 1000.0; }
    let mut x = (s as u64) << 32 ^ t as u64 ^ 0x9E3779B97F4A7C15;
    x = (x ^ x >> 30).wrapping_mul(0xBF58476D1CE4E5B9); x = (x ^ x >> 27).wrapping_mul(0x94D049BB133111EB); x ^= x >> 31;
    2.0 * (-(t as f32) / 3000.0).exp() + 0.3 * (x as f32 / u64::MAX as f32) + (s % 50) as f32 * 0.01
}
fn truth(m: usize) -> Chart {
    (0..W * NB).map(|i| { let (s, b) = (m * W + i / NB, i % NB);
        (b * K..b * K + K).fold([f32::MAX, f32::MIN], |a, t| { let v = val(s, t); [a[0].min(v), a[1].max(v)] }) }).collect()
}
fn mine(i: usize, nm: usize) -> Vec<usize> { (0..nm * W).filter(|s| (s % W) % TH == i).collect() }

trait Store: Sync + Send {
    fn chart(&self, th: usize, m: usize) -> R<Chart>;
    fn spike(&self) -> R<Vec<(usize, usize)>>;
}
fn queries(name: &str, st: Arc<dyn Store>, nm: usize) -> R<()> {
    st.chart(0, 0)?; // warm up
    for m in 0..nm.min(M) { if m % (M / 10) == 0 || nm < M { assert!(st.chart(0, m)? == truth(m), "wrong answer, metric {m}"); } }
    let mut one: Vec<f64> = (0..20).map(|i| { let t = Instant::now(); st.chart(0, (i * 7) % nm).unwrap(); t.elapsed().as_secs_f64() * 1e3 }).collect();
    one.sort_by(|a, b| a.total_cmp(b));
    let mut d: Vec<f64> = (0..3).map(|_| { let t = Instant::now();
        let h: Vec<_> = (0..TH).map(|i| { let st = st.clone(); thread::spawn(move || for p in (i..50).step_by(TH) { st.chart(i, p % nm).unwrap(); }) }).collect();
        for x in h { x.join().unwrap(); } t.elapsed().as_secs_f64() * 1e3 }).collect();
    d.sort_by(|a, b| a.total_cmp(b));
    let t = Instant::now(); let sp = st.spike()?; let spt = t.elapsed().as_secs_f64() * 1e3;
    if nm == M { assert_eq!(sp, vec![SPIKE]); }
    println!("{name}\tchart p50 {:.1} ms, max {:.1}\t50 charts {:.0} ms\tspike {:.0} ms{}", one[10], one[19], d[1], spt, if nm == M { "" } else { " (partial data)" });
    Ok(())
}
fn ingest(name: &str, nm: usize, vals: usize, f: impl Fn(usize) -> R<()> + Sync) -> R<()> {
    let t = Instant::now();
    thread::scope(|sc| { let h: Vec<_> = (0..TH).map(|i| { let f = &f; sc.spawn(move || f(i)) }).collect(); for x in h { x.join().unwrap()?; } R::Ok(()) })?;
    let e = t.elapsed().as_secs_f64(); println!("{name}\tingest {:.1} s\t{:.2} M/s ({nm} metrics)", e, vals as f64 / e / 1e6); Ok(())
}

// ---- SQL: one row per value, plus a rollup table
struct Sql { c: Vec<std::sync::Mutex<Client>>, q: &'static str, sq: &'static str }
fn conn(url: &str) -> R<Client> { Ok(Client::connect(url, NoTls)?) }
fn copy(c: &mut Client, sql: &str, rows: impl Iterator<Item = [[u8; 4]; 4]>, nf: usize) -> R<()> {
    if std::env::var("INS").is_ok() {
        let (mut a, mut b, mut x, mut y) = (vec![], vec![], vec![], vec![]);
        for r in rows { a.push(i32::from_be_bytes(r[0])); b.push(i32::from_be_bytes(r[1])); x.push(f32::from_be_bytes(r[2])); y.push(f32::from_be_bytes(r[3])); }
        if nf == 3 { let st = c.prepare("insert into v select * from unnest($1::int4[],$2::int4[],$3::float4[])")?; c.execute(&st, &[&a, &b, &x])?; }
        else { let st = c.prepare("insert into r select * from unnest($1::int4[],$2::int4[],$3::float4[],$4::float4[])")?; c.execute(&st, &[&a, &b, &x, &y])?; }
        return Ok(());
    }
    let mut b = Vec::with_capacity(1 << 20); b.extend(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
    for r in rows { b.extend((nf as i16).to_be_bytes()); for f in &r[..nf] { b.extend(4i32.to_be_bytes()); b.extend(f); } }
    b.extend((-1i16).to_be_bytes()); let mut w = c.copy_in(sql)?; w.write_all(&b)?; w.finish()?; Ok(())
}
impl Store for Sql {
    fn chart(&self, th: usize, m: usize) -> R<Chart> {
        let mut c = self.c[th].lock().unwrap(); let (lo, hi) = ((m * W) as i32, (m * W + W - 1) as i32);
        let st = c.prepare(self.q)?; let mut o = vec![[0f32; 2]; W * NB];
        for r in c.query(&st, &[&lo, &hi])? { let (s, b): (i32, i32) = (r.get(0), r.get(1)); o[(s - lo) as usize * NB + b as usize] = [r.get(2), r.get(3)]; }
        Ok(o)
    }
    fn spike(&self) -> R<Vec<(usize, usize)>> { Ok(self.c[0].lock().unwrap().query(self.sq, &[])?.iter().map(|r| (r.get::<_, i32>(0) as usize, r.get::<_, i32>(1) as usize)).collect()) }
}
fn sql_rows(name: &str, url: &str, nm: usize, crdb: bool) -> R<()> {
    let mut c = conn(url)?;
    c.batch_execute(if crdb { "drop table if exists v; drop table if exists r; create table v(series int4, step int4, v float4, primary key(series,step)); create table r(series int4, b int4, mn float4, mx float4, primary key(series,b))" }
        else { "drop table if exists v; drop table if exists r; create table v(series int4 not null, step int4 not null, v float4 not null); create unique index vi on v(series,step) include (v); create table r(series int4, b int4, mn float4, mx float4); create unique index ri on r(series,b) include (mn,mx)" })?;
    ingest(&format!("{name} rows"), nm, nm * W * T, |i| { let mut c = conn(url)?; let ss = mine(i, nm);
        for b in 0..T / BATCH { copy(&mut c, "copy v from stdin binary", (b * BATCH..(b + 1) * BATCH).flat_map(|t| ss.iter().map(move |&s| [(s as i32).to_be_bytes(), (t as i32).to_be_bytes(), val(s, t).to_be_bytes(), [0; 4]])), 3)?; } Ok(()) })?;
    ingest(&format!("{name} rollup"), nm, nm * W * NB, |i| { let mut c = conn(url)?; let ss = mine(i, nm);
        for b in 0..T / BATCH { copy(&mut c, "copy r from stdin binary", (b * BATCH / K..(b + 1) * BATCH / K).flat_map(|k| ss.iter().map(move |&s| {
            let a = (k * K..k * K + K).fold([f32::MAX, f32::MIN], |a, t| { let v = val(s, t); [a[0].min(v), a[1].max(v)] });
            [(s as i32).to_be_bytes(), (k as i32).to_be_bytes(), a[0].to_be_bytes(), a[1].to_be_bytes()] })), 4)?; } Ok(()) })?;
    if !crdb { let t = Instant::now(); c.batch_execute("vacuum analyze v")?; c.batch_execute("vacuum analyze r")?; println!("{name}\tvacuum {:.1} s", t.elapsed().as_secs_f64());
        let r = c.query_one("select pg_total_relation_size('v')::int8, pg_total_relation_size('r')::int8", &[])?; println!("{name}\t{:.1} B/value rows, {:.1} rollup", r.get::<_, i64>(0) as f64 / (nm * W * T) as f64, r.get::<_, i64>(1) as f64 / (nm * W * T) as f64); }
    else { c.batch_execute("analyze v; analyze r")?; }
    let cs = || -> R<Vec<_>> { (0..TH).map(|_| Ok(std::sync::Mutex::new(conn(url)?))).collect() };
    let sq = "select series, step from v where v > 100";
    queries(&format!("{name} raw rows"), Arc::new(Sql { c: cs()?, sq, q: if crdb { "select series, (step//10)::int4, min(v), max(v) from v where series between $1 and $2 group by 1,2" } else { "select series, step/10, min(v), max(v) from v where series between $1 and $2 group by 1,2" } }), nm)?;
    queries(&format!("{name} rollup rows"), Arc::new(Sql { c: cs()?, sq, q: "select series, b, mn, mx from r where series between $1 and $2" }), nm)
}

// ---- Chunks: 1,000 steps of one series, zstd, with its own min/max pyramid
struct Chunk { s: usize, seg: usize, raw: Vec<u8>, pyr: Vec<u8>, mn: f32, mx: f32 }
fn chunk(s: usize, seg: usize) -> Chunk {
    let (mut raw, mut pyr) = (Vec::with_capacity(SEG * 8), Vec::with_capacity(SEG / K * 8)); let (mut mn, mut mx) = (f32::MAX, f32::MIN);
    for t in 0..SEG { raw.extend(1i32.to_le_bytes()); let _ = t; }
    for b in 0..SEG / K { let mut a = [f32::MAX, f32::MIN]; for t in 0..K { let v = val(s, seg * SEG + b * K + t); raw.extend(v.to_le_bytes()); a = [a[0].min(v), a[1].max(v)]; }
        pyr.extend(a[0].to_le_bytes()); pyr.extend(a[1].to_le_bytes()); mn = mn.min(a[0]); mx = mx.max(a[1]); }
    Chunk { s, seg, raw: zstd::bulk::compress(&raw, 1).unwrap(), pyr, mn, mx }
}
fn put(o: &mut Chart, row: usize, seg: usize, p: &[u8]) { for (j, x) in p.chunks_exact(8).enumerate() { o[row * NB + seg * SEG / K + j] = [f32::from_le_bytes(x[..4].try_into().unwrap()), f32::from_le_bytes(x[4..].try_into().unwrap())]; } }
fn hits(s: usize, seg: usize, raw: &[u8]) -> Vec<(usize, usize)> { zstd::bulk::decompress(raw, SEG * 8).unwrap()[SEG * 4..].chunks_exact(4).enumerate().filter(|(_, x)| f32::from_le_bytes((*x).try_into().unwrap()) > 100.0).map(|(t, _)| (s, seg * SEG + t)).collect() }
// Every chunk store gets the same crash-safe log first: one append and fdatasync per 100 steps.
fn log(dir: &str, i: usize) -> R<fs::File> { Ok(fs::File::create(format!("{dir}/log{i}"))?) }
fn log_batch(f: &mut fs::File, ss: &[usize], b: usize) -> R<()> { let mut v = Vec::with_capacity(ss.len() * BATCH * 4); for t in b * BATCH..(b + 1) * BATCH { for &s in ss { v.extend(val(s, t).to_le_bytes()); } } f.write_all(&v)?; f.sync_data()?; Ok(()) }

struct SqlChunks(Vec<std::sync::Mutex<Client>>);
impl Store for SqlChunks {
    fn chart(&self, th: usize, m: usize) -> R<Chart> { let mut c = self.0[th].lock().unwrap(); let lo = (m * W) as i32; let mut o = vec![[0f32; 2]; W * NB]; let st = c.prepare("select series, seg, pyr from c where series between $1 and $2")?;
        for r in c.query(&st, &[&lo, &(lo + W as i32 - 1)])? { put(&mut o, (r.get::<_, i32>(0) - lo) as usize, r.get::<_, i32>(1) as usize, r.get(2)); } Ok(o) }
    fn spike(&self) -> R<Vec<(usize, usize)>> { Ok(self.0[0].lock().unwrap().query("select series, seg, raw from c where mx > 100", &[])?.iter().flat_map(|r| hits(r.get::<_, i32>(0) as usize, r.get::<_, i32>(1) as usize, r.get(2))).collect()) }
}
fn sql_chunks(name: &str, url: &str, dir: &str, pg: bool) -> R<()> {
    let mut c = conn(url)?; c.batch_execute("drop table if exists c; create table c(series int4, seg int4, mn float4, mx float4, pyr bytea, raw bytea, primary key(series,seg))")?;
    if pg { c.batch_execute("alter table c alter column raw set storage external")?; }
    ingest(&format!("{name} chunks"), M, S * T, |i| { let mut c = conn(url)?; let ss = mine(i, M); let mut l = log(dir, i)?;
        for b in 0..T / BATCH { log_batch(&mut l, &ss, b)?; if (b + 1) % (SEG / BATCH) == 0 { let seg = b * BATCH / SEG; let mut tx = c.transaction()?; let st = tx.prepare("insert into c values($1,$2,$3,$4,$5,$6)")?;
            for &s in &ss { let k = chunk(s, seg); tx.execute(&st, &[&(s as i32), &(seg as i32), &k.mn, &k.mx, &k.pyr, &k.raw])?; } tx.commit()?; } } Ok(()) })?;
    if pg { c.batch_execute("vacuum analyze c")?; println!("{name} chunks\t{:.1} B/value", c.query_one("select pg_total_relation_size('c')::int8", &[])?.get::<_, i64>(0) as f64 / (S * T) as f64); }
    queries(&format!("{name} chunks"), Arc::new(SqlChunks((0..TH).map(|_| Ok(std::sync::Mutex::new(conn(url)?))).collect::<R<_>>()?)), M)
}

struct Rocks(rocksdb::DB);
fn key(t: u8, s: usize, seg: usize) -> [u8; 9] { let mut k = [t; 9]; k[1..5].copy_from_slice(&(s as u32).to_be_bytes()); k[5..].copy_from_slice(&(seg as u32).to_be_bytes()); k }
fn unkey(k: &[u8]) -> (usize, usize) { (u32::from_be_bytes(k[1..5].try_into().unwrap()) as usize, u32::from_be_bytes(k[5..9].try_into().unwrap()) as usize) }
impl Store for Rocks {
    fn chart(&self, _: usize, m: usize) -> R<Chart> { let mut o = vec![[0f32; 2]; W * NB];
        for x in self.0.iterator(rocksdb::IteratorMode::From(&key(0, m * W, 0), rocksdb::Direction::Forward)) { let (k, v) = x?; let (s, seg) = unkey(&k); if k[0] != 0 || s >= (m + 1) * W { break; } put(&mut o, s - m * W, seg, &v); } Ok(o) }
    fn spike(&self) -> R<Vec<(usize, usize)>> { let mut o = vec![]; for x in self.0.iterator(rocksdb::IteratorMode::From(&[0], rocksdb::Direction::Forward)) { let (k, v) = x?; if k[0] != 0 { break; } let (s, seg) = unkey(&k);
        if v.chunks_exact(8).any(|x| f32::from_le_bytes(x[4..].try_into().unwrap()) > 100.0) { o.extend(hits(s, seg, &self.0.get(key(1, s, seg))?.unwrap())); } } Ok(o) }
}
fn rocks(dir: &str) -> R<()> {
    let mut op = rocksdb::Options::default(); op.create_if_missing(true); op.set_compression_type(rocksdb::DBCompressionType::Lz4); op.increase_parallelism(8);
    let mut bo = rocksdb::BlockBasedOptions::default(); bo.set_block_cache(&rocksdb::Cache::new_lru_cache(4 << 30)); op.set_block_based_table_factory(&bo);
    let db = rocksdb::DB::open(&op, format!("{dir}/rocks"))?;
    ingest("rocksdb chunks", M, S * T, |i| { let ss = mine(i, M); let mut l = log(dir, i)?;
        for b in 0..T / BATCH { log_batch(&mut l, &ss, b)?; if (b + 1) % (SEG / BATCH) == 0 { let mut wb = rocksdb::WriteBatch::default(); for &s in &ss { let k = chunk(s, b * BATCH / SEG); wb.put(key(0, k.s, k.seg), &k.pyr); wb.put(key(1, k.s, k.seg), &k.raw); } db.write(wb)?; } } Ok(()) })?;
    db.flush()?; queries("rocksdb chunks", Arc::new(Rocks(db)), M)
}

// ---- Plain segment files: per 1,000 steps, all pyramids sorted by metric, then all raw blocks, then an index
pub struct Files { f: Vec<fs::File>, ix: Vec<Vec<(u64, u32, f32)>> }
impl Store for Files {
    fn chart(&self, _: usize, m: usize) -> R<Chart> { let mut o = vec![[0f32; 2]; W * NB]; let n = SEG / K * 8; let mut b = vec![0; n * W];
        for (g, f) in self.f.iter().enumerate() { f.read_exact_at(&mut b, (m * W * n) as u64)?; for (r, p) in b.chunks_exact(n).enumerate() { put(&mut o, r, g, p); } } Ok(o) }
    fn spike(&self) -> R<Vec<(usize, usize)>> { let mut o = vec![]; for (g, ix) in self.ix.iter().enumerate() { for (s, &(off, len, mx)) in ix.iter().enumerate() { if mx > 100.0 { let mut b = vec![0; len as usize]; self.f[g].read_exact_at(&mut b, off)?; o.extend(hits(s, g, &b)); } } } Ok(o) }
}
fn files_open(dir: &str) -> R<Files> { let mut r = Files { f: vec![], ix: vec![] };
    for g in 0..T / SEG { let f = fs::File::open(format!("{dir}/seg{g}"))?; let n = f.metadata()?.len(); let mut b = vec![0; S * 16]; f.read_exact_at(&mut b, n - (S * 16) as u64)?;
        r.ix.push(b.chunks_exact(16).map(|x| (u64::from_le_bytes(x[..8].try_into().unwrap()), u32::from_le_bytes(x[8..12].try_into().unwrap()), f32::from_le_bytes(x[12..].try_into().unwrap()))).collect()); r.f.push(f); } Ok(r) }
fn files(dir: &str) -> R<()> {
    let parts: Vec<std::sync::Mutex<Vec<Chunk>>> = (0..T / SEG).map(|_| Default::default()).collect();
    ingest("files", M, S * T, |i| { let ss = mine(i, M); let mut l = log(dir, i)?;
        for b in 0..T / BATCH { log_batch(&mut l, &ss, b)?; if (b + 1) % (SEG / BATCH) == 0 { let g = b * BATCH / SEG; let ks: Vec<_> = ss.iter().map(|&s| chunk(s, g)).collect(); let mut p = parts[g].lock().unwrap(); p.extend(ks);
            if p.len() == S { p.sort_by_key(|k| k.s); let mut o = Vec::new(); for k in p.iter() { o.extend(&k.pyr); } let mut ix = Vec::new(); for k in p.iter() { ix.extend((o.len() as u64).to_le_bytes()); ix.extend((k.raw.len() as u32).to_le_bytes()); ix.extend(k.mx.to_le_bytes()); o.extend(&k.raw); }
                o.extend(ix); let mut f = fs::File::create(format!("{dir}/seg{g}"))?; f.write_all(&o)?; f.sync_data()?; p.clear(); } } } Ok(()) })?;
    let sz: u64 = (0..T / SEG).map(|g| fs::metadata(format!("{dir}/seg{g}")).unwrap().len()).sum(); println!("files\t{:.1} B/value", sz as f64 / (S * T) as f64);
    queries("files", Arc::new(files_open(dir)?), M)
}

// ---- ClickHouse over HTTP
struct Ch(&'static str);
fn ch(q: &str, body: &[u8]) -> R<Vec<u8>> {
    let mut s = TcpStream::connect("127.0.0.1:18123")?; s.set_nodelay(true)?; let enc: String = q.bytes().map(|b| if b.is_ascii_alphanumeric() { (b as char).to_string() } else { format!("%{b:02X}") }).collect();
    s.write_all(format!("POST /?query={enc} HTTP/1.0\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes())?; s.write_all(body)?;
    let mut r = BufReader::with_capacity(1 << 20, s); let mut l = String::new(); r.read_line(&mut l)?; let ok = l.contains(" 200"); loop { l.clear(); r.read_line(&mut l)?; if l == "\r\n" || l.is_empty() { break; } }
    let mut o = vec![]; r.read_to_end(&mut o)?; if ok { Ok(o) } else { Err(String::from_utf8_lossy(&o).into_owned().into()) }
}
impl Store for Ch {
    fn chart(&self, _: usize, m: usize) -> R<Chart> { let lo = m * W; let b = ch(&self.0.replace("$1", &lo.to_string()).replace("$2", &(lo + W - 1).to_string()), &[])?; let mut o = vec![[0f32; 2]; W * NB];
        for x in b.chunks_exact(16) { let u = |i: usize| u32::from_le_bytes(x[i..i + 4].try_into().unwrap()); o[(u(0) as usize - lo) * NB + u(4) as usize] = [f32::from_bits(u(8)), f32::from_bits(u(12))]; } Ok(o) }
    fn spike(&self) -> R<Vec<(usize, usize)>> { Ok(ch("select series, step from v where v > 100 format RowBinary", &[])?.chunks_exact(8).map(|x| (u32::from_le_bytes(x[..4].try_into().unwrap()) as usize, u32::from_le_bytes(x[4..].try_into().unwrap()) as usize)).collect()) }
}
fn clickhouse() -> R<()> {
    for q in ["drop table if exists v", "drop table if exists r", "create table v(series UInt32 codec(Delta,ZSTD), step UInt32 codec(Delta,ZSTD), v Float32 codec(ZSTD)) engine=MergeTree order by (series,step)", "create table r(series UInt32, b UInt32, mn Float32, mx Float32) engine=MergeTree order by (series,b)"] { ch(q, &[])?; }
    ingest("clickhouse rows", M, S * T, |i| { let ss = mine(i, M); for b in 0..T / BATCH { let mut o = Vec::new(); for t in b * BATCH..(b + 1) * BATCH { for &s in &ss { o.extend((s as u32).to_le_bytes()); o.extend((t as u32).to_le_bytes()); o.extend(val(s, t).to_le_bytes()); } } ch("insert into v format RowBinary", &o)?; } Ok(()) })?;
    ingest("clickhouse rollup", M, S * NB, |i| { let ss = mine(i, M); for b in 0..T / BATCH { let mut o = Vec::new(); for k in b * BATCH / K..(b + 1) * BATCH / K { for &s in &ss { let a = (k * K..k * K + K).fold([f32::MAX, f32::MIN], |a, t| { let v = val(s, t); [a[0].min(v), a[1].max(v)] }); o.extend((s as u32).to_le_bytes()); o.extend((k as u32).to_le_bytes()); o.extend(a[0].to_le_bytes()); o.extend(a[1].to_le_bytes()); } } ch("insert into r format RowBinary", &o)?; } Ok(()) })?;
    println!("clickhouse\tbytes/value v,r: {}", String::from_utf8(ch("select table, round(sum(bytes_on_disk)/32000000,2), count() from system.parts where active and table in ('v','r') group by table format TSV", &[])?)?.replace(['\n', '\t'], " "));
    queries("clickhouse raw rows", Arc::new(Ch("select series, intDiv(step,10) b, min(v), max(v) from v where series between $1 and $2 group by series, b format RowBinary")), M)?;
    queries("clickhouse rollup rows", Arc::new(Ch("select series, b, mn, mx from r where series between $1 and $2 format RowBinary")), M)
}

// ---- Serve the segment files to a browser. /chart?m&buckets -> f32 (min,max) per writer per bucket; /raw?m -> every f32
fn serve(dir: &str, web: &str) -> R<()> {
    let st = Arc::new(files_open(dir)?); let l = std::net::TcpListener::bind("127.0.0.1:18200")?; println!("serving");
    for s in l.incoming() { let (s, st, web) = (s?, st.clone(), web.to_string()); s.set_nodelay(true)?; thread::spawn(move || -> R<()> {
        let mut w = s.try_clone()?; let mut r = BufReader::new(s); let mut l = String::new();
        loop { l.clear(); if r.read_line(&mut l)? == 0 { return Ok(()); } let path = l.split(' ').nth(1).unwrap_or("/").to_string(); loop { l.clear(); r.read_line(&mut l)?; if l == "\r\n" || l.is_empty() { break; } }
            let arg = |k: &str| path.split(['?', '&']).find_map(|x| x.strip_prefix(k)?.strip_prefix('=')).and_then(|x| x.parse::<usize>().ok()); let mut ty = "application/octet-stream"; let mut o: Vec<u8> = Vec::new();
            if path.starts_with("/chart") { let (n, c) = (arg("buckets").unwrap_or(NB).clamp(1, NB), st.chart(0, arg("m").unwrap_or(0) % M)?); o.reserve(W * n * 8);
                for row in c.chunks_exact(NB) { for b in 0..n { let (i, j) = (b * NB / n, ((b + 1) * NB / n).max(b * NB / n + 1)); let a = row[i..j].iter().fold([f32::MAX, f32::MIN], |a, x| [a[0].min(x[0]), a[1].max(x[1])]); o.extend(a[0].to_le_bytes()); o.extend(a[1].to_le_bytes()); } } }
            else if path.starts_with("/raw") { let m = arg("m").unwrap_or(0) % M; for w in 0..W { for t in 0..T { o.extend(val(m * W + w, t).to_le_bytes()); } } }
            else { let p = path.split('?').next().unwrap().trim_start_matches('/'); if p.contains("..") { return Ok(()); } ty = if p.ends_with(".js") { "text/javascript" } else if p.ends_with(".css") { "text/css" } else { "text/html" }; o = fs::read(format!("{web}/{p}")).unwrap_or_default(); }
            w.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {ty}\r\nContent-Length: {}\r\n\r\n", o.len()).as_bytes())?; w.write_all(&o)?; } }); }
    Ok(())
}
// What a relational database really does in a tracker: the runs table and heartbeats
fn meta(name: &str, url: &str) -> R<()> {
    let n = 100_000i32; let mut c = conn(url)?;
    c.batch_execute("drop table if exists runs; create table runs(project int4, id int4, state text, beat int8, loss float8, config jsonb, primary key(project,id)); create index rl on runs(project, loss)")?;
    let t = Instant::now(); let st = c.prepare("insert into runs select * from unnest($1::int4[],$2::int4[],$3::text[],$4::int8[],$5::float8[],$6::text[]::jsonb[])")?;
    for k in 0..n / 1000 { let ids: Vec<i32> = (k * 1000..(k + 1) * 1000).collect();
        let cfg: Vec<String> = ids.iter().map(|i| format!("{{{}}}", (0..50).map(|j| format!("\"key{j}\":{}", (i * 31 + j) % 97)).collect::<Vec<_>>().join(","))).collect();
        c.execute(&st, &[&ids.iter().map(|i| i % 10).collect::<Vec<_>>(), &ids, &vec!["running"; 1000], &vec![0i64; 1000], &ids.iter().map(|&i| val(i as usize, 5) as f64).collect::<Vec<_>>(), &cfg])?; }
    let load = t.elapsed().as_secs_f64(); eprintln!("loaded {load:.1}"); c.batch_execute("analyze runs")?; eprintln!("analyzed {:.1}", t.elapsed().as_secs_f64());
    let q = c.prepare("select id, state, loss, config from runs where project = $1 and (config->>'key3')::int4 < 50 order by loss limit 50")?;
    let q2 = c.prepare("select id, state, loss, config from runs where project = $1 order by loss")?;
    let med = |c: &mut Client, q: &postgres::Statement, k: i32| -> R<f64> { let mut v = vec![]; for p in 0..k { let t = Instant::now(); let r = c.query(q, &[&(p % 10)])?; assert!(r.len() >= 50); v.push(t.elapsed().as_secs_f64() * 1e3); } v.sort_by(|a, b| a.total_cmp(b)); Ok(v[v.len() / 2]) };
    let (a, b) = (med(&mut c, &q, 40)?, med(&mut c, &q2, 10)?);
    eprintln!("reads {a:.1} {b:.1}"); let ops = std::sync::atomic::AtomicUsize::new(0); let t = Instant::now();
    thread::scope(|sc| for i in 0..TH as i32 { let ops = &ops; sc.spawn(move || { let mut c = conn(url).unwrap(); let st = c.prepare("update runs set beat = beat + 1, loss = $3 where project = $1 and id = $2").unwrap(); let mut k = i;
        while t.elapsed().as_secs_f64() < 5.0 { let id = k * 7919 % n; k += TH as i32; k %= 200_000; assert_eq!(c.execute(&st, &[&(id % 10), &id, &(k as f64)]).unwrap(), 1); ops.fetch_add(1, std::sync::atomic::Ordering::Relaxed); } }); });
    println!("{name}\tload 100k runs {load:.1} s\tfiltered page of 50: {a:.1} ms\tall 10,000 runs in a project: {b:.0} ms\tcommitted updates {:.0}/s", ops.into_inner() as f64 / 5.0); Ok(())
}
fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect(); let g = |i: usize| a.get(i).map(|s| s.as_str()).unwrap_or(""); let nm = g(3).parse().unwrap_or(M);
    let (pg, cr) = ("host=127.0.0.1 port=15432 user=postgres password=bench", "host=127.0.0.1 port=26257 user=root dbname=defaultdb");
    match g(1) { "pg" => sql_rows("postgres", pg, nm, false), "crdb" => sql_rows("cockroach", cr, nm, true), "pgc" => sql_chunks("postgres", pg, g(2), true), "crdbc" => sql_chunks("cockroach", cr, g(2), false),
        "rocks" => rocks(g(2)), "pgmeta" => meta("postgres", pg), "crdbmeta" => meta("cockroach", &cr.replace("defaultdb","m2")), "files" => files(g(2)), "marin" => shape::marin(g(2)), "runs" => shape::runs(g(2), pg), "hw" => shape::hw(g(3), g(2)), "long" => long::run(g(2)), "live" => live::run(g(3), g(2)), "ch" => clickhouse(), "serve" => serve(g(2), g(3)), _ => Err("usage".into()) }
}
