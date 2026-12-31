// Charts read while a run is writing. 64 writers x M metrics, 10 steps per batch, every batch on disk before it counts.
// Both stores seal each 1,000 steps into compressed chunks in the background, as the server would.
use super::*;
use rocksdb::{ColumnFamilyDescriptor as Cfd, DBWithThreadMode, MultiThreaded, Options, ReadOptions, WriteBatch, WriteOptions};
use std::{sync::{atomic::{AtomicUsize, Ordering::*}, Mutex, RwLock}, time::Duration};
const WIDE: bool = M > 5000; const PRE: usize = if M > 20_000 { 0 } else if WIDE { 1 } else { 3 }; const SEGS: usize = if WIDE { PRE + 1 } else { 6 }; const PACED: usize = if WIDE { 60 } else { 120 }; const END: usize = if WIDE { PRE * SEG + 160 } else { SEGS * SEG }; const NBS: usize = SEG / K; type P2 = [f32; 2]; type Tail = Vec<P2>;

trait Live: Sync + Send {
    fn write(&self, i: usize, t0: usize, v: &[f32], b: &[P2]) -> R<()>; // v: 10 steps x series, b: min/max per series
    fn seal(&self, i: usize, g: usize) -> R<()>;
    fn chart(&self, m: usize) -> R<Chart>;
}
fn idx(m: usize, w: usize) -> usize { m * (W / TH) + w / TH } // position of a series inside its shard
fn bytes(b: &[P2]) -> Vec<u8> { b.iter().flat_map(|x| [x[0].to_le_bytes(), x[1].to_le_bytes()].concat()).collect() }

#[derive(Default)] struct Shard { segs: Vec<(usize, Arc<fs::File>)>, mem: Vec<(usize, Arc<RwLock<Tail>>)> }
struct LFiles { dir: String, sh: Vec<RwLock<Shard>>, log: Vec<Mutex<fs::File>> }
impl Live for LFiles {
    fn write(&self, i: usize, t0: usize, v: &[f32], b: &[P2]) -> R<()> {
        let raw: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect(); { let mut l = self.log[i].lock().unwrap(); l.write_all(&raw)?; l.sync_data()?; }
        let (g, k) = (t0 / SEG, t0 % SEG / K); let have = self.sh[i].read().unwrap().mem.iter().find(|x| x.0 == g).map(|x| x.1.clone());
        let t = have.unwrap_or_else(|| { let t = Arc::new(RwLock::new(vec![[f32::NAN; 2]; b.len() * NBS])); self.sh[i].write().unwrap().mem.push((g, t.clone())); t });
        let mut t = t.write().unwrap(); for (s, x) in b.iter().enumerate() { t[s * NBS + k] = *x; } Ok(())
    }
    fn seal(&self, i: usize, g: usize) -> R<()> {
        let (mut p, mut raw) = (vec![], vec![]); for s in mine(i, M) { let c = chunk(s, g); p.extend(c.pyr); raw.extend(c.raw); }
        let n = format!("{}/live{i}-{g}", self.dir); let mut f = fs::File::create(&n)?; f.write_all(&p)?; f.write_all(&raw)?; f.sync_data()?;
        let f = Arc::new(fs::File::open(n)?); let mut s = self.sh[i].write().unwrap(); s.segs.push((g, f)); s.mem.retain(|x| x.0 != g); Ok(())
    }
    fn chart(&self, m: usize) -> R<Chart> {
        let mut o = vec![[f32::NAN; 2]; W * NB]; let n = W / TH; let mut b = vec![0; n * NBS * 8];
        for i in 0..TH { let (segs, mem) = { let s = self.sh[i].read().unwrap(); (s.segs.clone(), s.mem.clone()) };
            for (g, f) in segs { f.read_exact_at(&mut b, (idx(m, 0) * NBS * 8) as u64)?; for (r, p) in b.chunks_exact(NBS * 8).enumerate() { put(&mut o, r * TH + i, g, p); } }
            for (g, t) in mem { let t = t.read().unwrap(); for r in 0..n { let a = (idx(m, 0) + r) * NBS; let d = (r * TH + i) * NB + g * NBS; o[d..d + NBS].copy_from_slice(&t[a..a + NBS]); } } }
        Ok(o)
    }
}
struct LRocks { db: DBWithThreadMode<MultiThreaded>, sealed: Vec<AtomicUsize> }
impl LRocks { fn scan(&self, cf: &str, m: usize, mut f: impl FnMut(usize, usize, &[u8])) -> R<()> {
    let mut ro = ReadOptions::default(); ro.set_iterate_upper_bound(key(0, (m + 1) * W, 0).to_vec()); let cf = self.db.cf_handle(cf).unwrap();
    for x in self.db.iterator_cf_opt(&cf, ro, rocksdb::IteratorMode::From(&key(0, m * W, 0), rocksdb::Direction::Forward)) { let (k, v) = x?; let (s, n) = unkey(&k); f(s - m * W, n, &v); } Ok(()) } }
impl Live for LRocks {
    fn write(&self, i: usize, t0: usize, v: &[f32], b: &[P2]) -> R<()> { // one key per series per batch, in a column family per live segment
        let cf = self.db.cf_handle(&format!("live{}", t0 / SEG)).unwrap(); let mut wb = WriteBatch::default(); let ss = mine(i, M); let n = ss.len(); let mut raw = [0u8; K * 4];
        for (j, &s) in ss.iter().enumerate() { for t in 0..K { raw[t * 4..t * 4 + 4].copy_from_slice(&v[t * n + j].to_le_bytes()); } let k = t0 % SEG / K; wb.put_cf(&cf, key(0, s, k), bytes(&b[j..j + 1])); wb.put_cf(&cf, key(1, s, k), raw); }
        let mut wo = WriteOptions::default(); wo.set_sync(true); self.db.write_opt(wb, &wo)?; Ok(())
    }
    fn seal(&self, i: usize, g: usize) -> R<()> {
        let cf = self.db.cf_handle("hist").unwrap(); for ss in mine(i, M).chunks(500) { let mut wb = WriteBatch::default(); for &s in ss { let c = chunk(s, g); wb.put_cf(&cf, key(0, s, g), &c.pyr); wb.put_cf(&cf, key(1, s, g), &c.raw); } self.db.write(wb)?; }
        self.sealed[g].fetch_add(1, SeqCst); Ok(())
    }
    fn chart(&self, m: usize) -> R<Chart> {
        let mut o = vec![[f32::NAN; 2]; W * NB]; let live: Vec<usize> = (0..SEGS).filter(|&g| self.sealed[g].load(SeqCst) < TH).collect();
        self.scan("hist", m, |r, g, v| put(&mut o, r, g, v))?;
        for g in live { self.scan(&format!("live{g}"), m, |r, k, v| o[r * NB + g * NBS + k] = [f32::from_le_bytes(v[..4].try_into().unwrap()), f32::from_le_bytes(v[4..8].try_into().unwrap())])?; } Ok(o)
    }
}
pub fn run(name: &str, dir: &str) -> R<()> {
    let st: Arc<dyn Live> = if name == "files" { Arc::new(LFiles { dir: dir.into(), sh: (0..TH).map(|_| Default::default()).collect(), log: (0..TH).map(|i| Ok(Mutex::new(fs::File::create(format!("{dir}/livelog{i}"))?))).collect::<R<_>>()? }) } else {
        let mut op = Options::default(); op.create_if_missing(true); op.create_missing_column_families(true); op.set_compression_type(rocksdb::DBCompressionType::Lz4); op.increase_parallelism(8); op.set_write_buffer_size(256 << 20); op.set_max_write_buffer_number(4);
        let mut bo = rocksdb::BlockBasedOptions::default(); bo.set_block_cache(&rocksdb::Cache::new_lru_cache(4 << 30)); op.set_block_based_table_factory(&bo);
        let cfs: Vec<_> = (0..SEGS).map(|g| format!("live{g}")).chain(["hist".into()]).map(|n| Cfd::new(n, op.clone())).collect();
        Arc::new(LRocks { db: DBWithThreadMode::open_cf_descriptors(&op, format!("{dir}/liverocks"), cfs)?, sealed: (0..SEGS).map(|_| AtomicUsize::new(0)).collect() }) };
    let t0 = Instant::now(); thread::scope(|sc| { let h: Vec<_> = (0..TH).map(|i| { let st = &st; sc.spawn(move || (0..PRE).try_for_each(|g| st.seal(i, g))) }).collect(); for x in h { x.join().unwrap()?; } R::Ok(()) })?;
    println!("{name}\t{} series\tsealed {} steps in {:.1} s", M * W, PRE * SEG, t0.elapsed().as_secs_f64()); let mem = || fs::read_to_string("/proc/self/statm").unwrap().split(' ').nth(1).unwrap().parse::<f64>().unwrap() * 4096.0 / 1e9;
    // phase 0: no writes, 1: ten steps a second, 2: as fast as possible, 3: done
    let phase = AtomicUsize::new(0); let marks: Vec<AtomicUsize> = (0..TH).map(|_| AtomicUsize::new(PRE * SEG)).collect(); let lat = Mutex::new(vec![vec![]; 3]); let ack = Mutex::new(vec![vec![]; 3]); let mut rate = 0.0; let checked = AtomicUsize::new(0);
    thread::scope(|sc| {
        let rd = sc.spawn(|| { let mut n = 0; while phase.load(SeqCst) < 3 { let p = phase.load(SeqCst); let t = Instant::now(); n += 1;
            thread::scope(|s2| for i in 0..TH { let (st, marks, checked) = (&st, &marks, &checked); s2.spawn(move || for q in (i..50).step_by(TH) { let m = (q * 19 + n * 7) % M; let before: Vec<usize> = marks.iter().map(|x| x.load(SeqCst)).collect();
                let c = st.chart(m).unwrap(); // every value acknowledged before the read must be there and right: newest bucket, plus one older
                for w in 0..W { for b in [(before[w % TH] / K).max(1) - 1, if PRE > 0 { (n * 37 + w) % (PRE * NBS) } else { 0 }] { let e = (b * K..b * K + K).fold([f32::MAX, f32::MIN], |a, t| { let v = val(m * W + w, t); [a[0].min(v), a[1].max(v)] }); if before[w % TH] == 0 { continue; } assert!(c[w * NB + b] == e, "metric {m} writer {w} bucket {b}"); checked.fetch_add(1, Relaxed); } } }); });
            let e = t.elapsed().as_secs_f64() * 1e3; if phase.load(SeqCst) == p { lat.lock().unwrap()[p].push(e); } thread::sleep(Duration::from_millis(20)); } });
        thread::sleep(Duration::from_secs(2));
        let go = |p: usize, from: usize, to: usize| { phase.store(p, SeqCst); let t = Instant::now(); thread::scope(|s2| for i in 0..TH { let (st, marks, ack) = (&st, &marks, &ack); s2.spawn(move || { let ss = mine(i, M); let mut bg: Option<thread::JoinHandle<()>> = None;
            for (n, t0) in (from..to).step_by(K).enumerate() { if p == 1 { let due = Duration::from_millis(n as u64 * 1000 + i as u64 * 125); if let Some(d) = due.checked_sub(t.elapsed()) { thread::sleep(d); } }
                let v: Vec<f32> = (t0..t0 + K).flat_map(|t| ss.iter().map(move |&s| val(s, t))).collect(); let mut b = vec![[f32::MAX, f32::MIN]; ss.len()]; for r in v.chunks_exact(ss.len()) { for (b, x) in b.iter_mut().zip(r) { *b = [b[0].min(*x), b[1].max(*x)]; } }
                let a = Instant::now(); st.write(i, t0, &v, &b).unwrap(); ack.lock().unwrap()[p].push(a.elapsed().as_secs_f64() * 1e3); marks[i].store(t0 + K, SeqCst);
                if (t0 + K) % SEG == 0 { if let Some(h) = bg.take() { h.join().unwrap(); } let st = st.clone(); bg = Some(thread::spawn(move || st.seal(i, t0 / SEG).unwrap())); } }
            if let Some(h) = bg { h.join().unwrap(); } }); }); t.elapsed().as_secs_f64() };
        let live0 = PRE * SEG; go(1, live0, live0 + PACED); let e = go(2, live0 + PACED, END); rate = (M * W * (END - live0 - PACED)) as f64 / e / 1e6; phase.store(3, SeqCst); rd.join().unwrap(); });
    for m in [0, M / 2, M - 1] { let (c, t) = (st.chart(m)?, truth(m)); for w in 0..W { assert!(c[w * NB..w * NB + END / K] == t[w * NB..w * NB + END / K]); } }
    let q = |v: &mut Vec<f64>, p: f64| { v.sort_by(|a, b| a.total_cmp(b)); if v.is_empty() { f64::NAN } else { v[((v.len() - 1) as f64 * p) as usize] } };
    let (mut l, mut a) = (lat.into_inner().unwrap(), ack.into_inner().unwrap());
    for (p, n) in ["no writes", "10 steps/s", "flat out"].iter().enumerate() { println!("{name}\t{n}\t50 charts p50 {:.1} p99 {:.1} max {:.1} ms (n={})\twrite ack p50 {:.0} p99 {:.0} ms", q(&mut l[p], 0.5), q(&mut l[p], 0.99), q(&mut l[p], 1.0), l[p].len(), q(&mut a[p], 0.5), q(&mut a[p], 0.99)); }
    println!("{name}\tflat out {rate:.1} M values/s\t{} buckets checked while live", checked.into_inner()); println!("{name}\tmemory in use {:.1} GB", mem()); Ok(())
}
