// A run shaped like Marin's 535B model: 704 GPUs, 393,216 steps, 50 metrics charted. 13.8 billion values.
// Level files keep min/max per 64, 256 and 1,024 steps, merged into three large segments. Bands hold min/median/max across GPUs.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::*};
const N: usize = 704; const MS: usize = 131_072; const SG: usize = 3; const LT: usize = MS * SG; const LV: [usize; 3] = [64, 256, 1024]; const BLK: usize = 1000;
const ODD: (usize, usize, usize, usize) = (7, 333, 250_000, 250_600); // metric 7: GPU 333 runs slow for 600 steps
#[inline(always)] fn v(m: usize, r: usize, t: usize) -> f32 {
    let mut x = (t as u32).wrapping_mul(0x9E37_79B1) ^ ((m * N + r) as u32).wrapping_mul(0x85EB_CA77); x = (x ^ x >> 15).wrapping_mul(0xC2B2_AE3D); x = (x ^ x >> 13).wrapping_mul(0x27D4_EB2F); x ^= x >> 16;
    let s = if m == ODD.0 && r == ODD.1 && t >= ODD.2 && t < ODD.3 { 2.0 } else { 0.0 }; 1.0 + (x >> 8) as f32 * (0.3 / 16_777_216.0) + s
}
fn mm(it: impl Iterator<Item = [f32; 2]>) -> [f32; 2] { it.fold([f32::MAX, f32::MIN], |a, x| [a[0].min(x[0]), a[1].max(x[1])]) }
fn raw(b: &[[f32; 2]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() * 8);
    for &[a, c] in b {
        out.extend_from_slice(&a.to_ne_bytes());
        out.extend_from_slice(&c.to_ne_bytes());
    }
    out
}
fn band(rows: &[[f32; 2]], nb: usize) -> Vec<[f32; 3]> { // rows: GPU x bucket
    let mut c = vec![0f32; N]; (0..nb).map(|b| { let (mut lo, mut hi) = (f32::MAX, f32::MIN); for r in 0..N { let x = rows[r * nb + b]; lo = lo.min(x[0]); hi = hi.max(x[1]); c[r] = x[1]; } [lo, *c.select_nth_unstable_by(N / 2, |a, b| a.total_cmp(b)).1, hi] }).collect() }
fn par(n: usize, th: usize, f: impl Fn(usize) + Sync) { let k = AtomicUsize::new(0); thread::scope(|s| for _ in 0..th { s.spawn(|| loop { let i = k.fetch_add(1, SeqCst); if i >= n { break; } f(i) }); }) }
struct Long { f: Vec<Vec<fs::File>>, bands: Vec<Vec<Vec<Vec<[f32; 3]>>>> } // [level][seg]; bands[level][metric][seg]
impl Long {
    fn level(from: usize, to: usize) -> usize { (0..3).rev().find(|&l| (to - from) / LV[l] >= 1000).unwrap_or(0) }
    fn rows(&self, m: usize, l: usize, g: usize) -> Vec<[f32; 2]> { let nb = MS / LV[l]; let n = N * nb * 8; let mut buf = vec![0u8; n];
        self.f[l][g].read_exact_at(&mut buf, (m * n) as u64).unwrap();
        buf.chunks_exact(8).map(|c| [f32::from_ne_bytes(c[0..4].try_into().unwrap()), f32::from_ne_bytes(c[4..8].try_into().unwrap())]).collect() }
    fn read(&self, m: usize, from: usize, to: usize, ready: bool) -> Vec<[f32; 3]> { let l = Self::level(from, to); let mut o = vec![];
        for g in from / MS..=(to - 1) / MS { let nb = MS / LV[l]; let (a, b) = (from.max(g * MS) - g * MS, to.min((g + 1) * MS) - g * MS); let (a, b) = (a / LV[l], b.div_ceil(LV[l]));
            if ready { o.extend_from_slice(&self.bands[l][m][g][a..b]); } else { o.extend_from_slice(&band(&self.rows(m, l, g), nb)[a..b]); } } o }
}
fn med(n: usize, mut f: impl FnMut()) -> (f64, f64) { let mut v: Vec<f64> = (0..n).map(|_| { let t = Instant::now(); f(); t.elapsed().as_secs_f64() * 1e3 }).collect(); v.sort_by(|a, b| a.total_cmp(b)); (v[n / 2], v[n - 1]) }
pub fn run(dir: &str) -> R<()> {
    let t = Instant::now(); const MM: usize = 50;
    let f: Vec<Vec<fs::File>> = LV.iter().map(|l| (0..SG).map(|g| fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(format!("{dir}/long{l}-{g}")).unwrap()).collect()).collect();
    let out: Vec<std::sync::Mutex<Vec<Vec<[f32; 3]>>>> = (0..MM * SG).map(|_| Default::default()).collect();
    par(MM * SG, 16, |i| { let (m, g) = (i % MM, i / MM); let mut a: Vec<[f32; 2]> = Vec::with_capacity(N * MS / 64);
        for r in 0..N { for b in 0..MS / 64 { let t0 = g * MS + b * 64; let (mut lo, mut hi) = (f32::MAX, f32::MIN); for t in t0..t0 + 64 { let x = v(m, r, t); lo = lo.min(x); hi = hi.max(x); } a.push([lo, hi]); } }
        let mut bs = vec![]; for l in 0..3 { if l > 0 { a = a.chunks_exact(4).map(|c| mm(c.iter().copied())).collect(); } f[l][g].write_all_at(&raw(&a), (m * a.len() * 8) as u64).unwrap(); bs.push(band(&a, MS / LV[l])); } *out[i].lock().unwrap() = bs; });
    let bands = (0..3).map(|l| (0..MM).map(|m| (0..SG).map(|g| out[g * MM + m].lock().unwrap()[l].clone()).collect()).collect()).collect(); let st = Long { f, bands };
    let sz: u64 = st.f.iter().flatten().map(|f| f.metadata().unwrap().len()).sum(); println!("built {:.1} s\t{:.1} G values\tchart files {:.2} GB = {:.3} B/value", t.elapsed().as_secs_f64(), (MM * N * LT) as f64 / 1e9, sz as f64 / 1e9, sz as f64 / (MM * N * LT) as f64);
    // answers checked against the generator
    for (m, from, to) in [(0, 0, LT), (7, 0, LT), (31, 123_457, 223_457)] { let (a, b) = (st.read(m, from, to, true), st.read(m, from, to, false)); assert_eq!(a, b); let l = LV[Long::level(from, to)]; for k in (0..a.len()).step_by(97) { let b0 = (from / l + k) * l; let rows: Vec<[f32; 2]> = (0..N).map(|r| mm((b0..b0 + l).map(|t| [v(m, r, t); 2]))).collect(); assert_eq!(band(&rows, 1)[0], a[k]); } }
    for (n, from, to) in [("whole run", 0, LT), ("100,000-step zoom", 123_457, 223_457)] { for ready in [false, true] {
        let one = med(9, || { st.read(3, from, to, ready); }); let d = med(5, || par(50, TH, |m| { std::hint::black_box(st.read(m, from, to, ready)); }));
        println!("{n}, bands {}\tone chart {:.2} ms\t50 charts {:.1} ms (max {:.1})\t{} buckets", if ready { "precomputed" } else { "computed on read" }, one.0, d.0, d.1, st.read(0, from, to, true).len()); } }
    // which GPU was slow? scan every metric's whole-run bands, then the one metric's rows
    let t = Instant::now(); let mut hit = vec![]; for m in 0..MM { if st.bands[2][m].iter().flatten().any(|b| b[2] > b[1] * 1.5) { for g in 0..SG { let rows = st.rows(m, 2, g); let nb = MS / 1024; for r in 0..N { if rows[r * nb..(r + 1) * nb].iter().any(|x| x[1] > 2.5) { hit.push((m, r)); } } } } } hit.dedup();
    println!("odd GPU found {:?} in {:.1} ms", hit, t.elapsed().as_secs_f64() * 1e3); assert_eq!(hit, vec![(ODD.0, ODD.1)]);
    let h = med(9, || { std::hint::black_box((0..SG).map(|g| st.rows(7, 1, g)).collect::<Vec<_>>()); }); println!("heatmap, 704 GPUs x 1,536 buckets\t{:.1} ms", h.0);
    // exact values for one metric, all GPUs, close zoom that crosses a block edge
    let t = Instant::now(); let blocks: Vec<std::sync::Mutex<Vec<(u64, u32)>>> = (0..LT / BLK).map(|_| Default::default()).collect(); let rf = fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(format!("{dir}/longraw"))?; let end = std::sync::atomic::AtomicU64::new(0);
    par(LT / BLK, 16, |k| { let mut o = vec![]; let mut ix = vec![]; for r in 0..N { let b: Vec<u8> = (k * BLK..(k + 1) * BLK).flat_map(|t| v(0, r, t).to_le_bytes()).collect(); let z = zstd::bulk::compress(&b, 1).unwrap(); ix.push((o.len() as u64, z.len() as u32)); o.extend(z); } let at = end.fetch_add(o.len() as u64, SeqCst); rf.write_all_at(&o, at).unwrap(); for x in ix.iter_mut() { x.0 += at; } *blocks[k].lock().unwrap() = ix; });
    println!("exact values, one metric: {:.1} s, {:.2} B/value", t.elapsed().as_secs_f64(), end.load(SeqCst) as f64 / (N * LT) as f64);
    let zoom = |from: usize| -> Vec<f32> { let mut o = vec![0f32; N * 1000]; for k in from / BLK..=(from + 999) / BLK { let ix = blocks[k].lock().unwrap(); let (a, z) = (ix[0].0, ix[N - 1]); let mut b = vec![0; (z.0 + z.1 as u64 - a) as usize]; rf.read_exact_at(&mut b, a).unwrap();
        for r in 0..N { let (p, n) = ix[r]; let x = zstd::bulk::decompress(&b[(p - a) as usize..(p - a) as usize + n as usize], BLK * 4).unwrap(); for t in from.max(k * BLK)..(from + 1000).min((k + 1) * BLK) { o[r * 1000 + t - from] = f32::from_le_bytes(x[(t - k * BLK) * 4..][..4].try_into().unwrap()); } } } o };
    let z = zoom(200_500); assert!((0..N).all(|r| (0..1000).all(|t| z[r * 1000 + t] == v(0, r, 200_500 + t)))); println!("close zoom, 704 GPUs x 1,000 exact steps\t{:.1} ms on one thread", med(9, || { zoom(200_500); }).0);
    rewinds(); Ok(())
}
// Restarts that rewind to unaligned steps. Each attempt owns every bucket from its resume step on. Its first bucket at each level
// also folds in the surviving steps before it, so old buckets never leak abandoned steps into the chart.
fn rewinds() {
    let att: [(usize, usize); 12] = [(0, 41_003), (40_500, 90_777), (90_001, 150_123), (150_000, 214_999), (214_321, 257_013), (257_000, 312_169), (311_987, 312_367), (312_002, 352_561), (352_321, 372_058), (372_000, 382_854), (382_801, 390_249), (390_001, 393_216)];
    let av = |a: usize, r: usize, t: usize| v(60 + a, r, t) + if att.get(a + 1).is_some_and(|n| t >= n.0) { 50.0 } else { 0.0 }; // abandoned steps are obvious
    let owner = |t: usize| (0..12).rev().find(|&a| att[a].0 <= t).unwrap(); let mut naive_bad = 0; let mut n = 0;
    for l in [64usize, 256, 1024] { for r in [0, 333, 703] {
        let files: Vec<(usize, Vec<[f32; 2]>, Vec<[f32; 2]>)> = (0..12).map(|a| { let (s, e) = att[a]; let b0 = s / l; let mk = |seam: bool| (b0..e.div_ceil(l)).map(|b| mm((b * l..((b + 1) * l).min(e)).filter_map(|t| if t >= s { Some([av(a, r, t); 2]) } else if seam { Some([av(owner(t), r, t); 2]) } else { None }))).collect(); (b0, mk(true), mk(false)) }).collect();
        for b in 0..LT / l { let truth = mm((b * l..(b + 1) * l).map(|t| [av(owner(t), r, t); 2])); let a = owner((b + 1) * l - 1); assert_eq!(files[a].1[b - files[a].0], truth); n += 1;
            let any = mm((0..12).filter_map(|a| files[a].2.get(b.wrapping_sub(files[a].0)).copied())); if any != truth { naive_bad += 1; } } } }
    println!("rewinds: 12 attempts, {n} buckets all correct with seam buckets; simply merging attempts gets {naive_bad} wrong");
}
