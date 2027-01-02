// Tests at the sizes found in Marin's public projects: real metric groups, histograms, 127,114 runs, and hardware samples.
use super::*;
use std::sync::{atomic::{AtomicU64, AtomicUsize, Ordering::*}, Mutex};
type P2 = [f32; 2];
fn par(n: usize, th: usize, f: impl Fn(usize) + Sync) { let k = AtomicUsize::new(0); thread::scope(|s| for _ in 0..th { s.spawn(|| loop { let i = k.fetch_add(1, SeqCst); if i >= n { break; } f(i) }); }) }
fn med(n: usize, mut f: impl FnMut()) -> String { let mut v: Vec<f64> = (0..n).map(|_| { let t = Instant::now(); f(); t.elapsed().as_secs_f64() * 1e3 }).collect(); v.sort_by(|a, b| a.total_cmp(b)); format!("{:.1} ms (max {:.1})", v[n / 2], v[n - 1]) }
fn h32(a: u32, b: u32) -> u32 { let mut x = a.wrapping_mul(0x9E37_79B1) ^ b.wrapping_mul(0x85EB_CA77); x = (x ^ x >> 15).wrapping_mul(0xC2B2_AE3D); x = (x ^ x >> 13).wrapping_mul(0x27D4_EB2F); x ^ x >> 16 }
fn u(a: u32, b: u32) -> f32 { (h32(a, b) >> 8) as f32 / 16_777_216.0 }
fn file(p: String) -> fs::File { fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(p).unwrap() }
fn asb_p2(b: &[P2]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() * 8);
    for &[a, c] in b {
        out.extend_from_slice(&a.to_ne_bytes());
        out.extend_from_slice(&c.to_ne_bytes());
    }
    out
}
fn asb_u32(b: &[u32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() * 4);
    for &x in b {
        out.extend_from_slice(&x.to_ne_bytes());
    }
    out
}
fn asb_f32(b: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() * 4);
    for &x in b {
        out.extend_from_slice(&x.to_ne_bytes());
    }
    out
}
fn asb_pair(b: &[(u32, f32)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() * 8);
    for &(k, v) in b {
        out.extend_from_slice(&k.to_ne_bytes());
        out.extend_from_slice(&v.to_ne_bytes());
    }
    out
}
fn rd_p2(f: &fs::File, at: usize, n: usize) -> Vec<P2> {
    let mut raw = vec![0u8; n * 8];
    f.read_exact_at(&mut raw, (at * 8) as u64).unwrap();
    raw.chunks_exact(8)
        .map(|c| [f32::from_ne_bytes(c[0..4].try_into().unwrap()), f32::from_ne_bytes(c[4..8].try_into().unwrap())])
        .collect()
}
fn rd_u32(f: &fs::File, at: usize, n: usize) -> Vec<u32> {
    let mut raw = vec![0u8; n * 4];
    f.read_exact_at(&mut raw, (at * 4) as u64).unwrap();
    raw.chunks_exact(4).map(|c| u32::from_ne_bytes(c.try_into().unwrap())).collect()
}
fn rd_pair(f: &fs::File, at: usize, n: usize) -> Vec<(u32, f32)> {
    let mut raw = vec![0u8; n * 8];
    f.read_exact_at(&mut raw, (at * 8) as u64).unwrap();
    raw.chunks_exact(8)
        .map(|c| (u32::from_ne_bytes(c[0..4].try_into().unwrap()), f32::from_ne_bytes(c[4..8].try_into().unwrap())))
        .collect()
}
fn mm(c: &[P2]) -> P2 { c.iter().fold([f32::MAX, f32::MIN], |a, x| [a[0].min(x[0]), a[1].max(x[1])]) }
// Minimum, median and maximum across n series, per bucket
fn band(r: &[P2], n: usize, nb: usize) -> Vec<[f32; 3]> { let mut c = vec![0f32; n]; (0..nb).map(|b| { let (mut lo, mut hi) = (f32::MAX, f32::MIN); for i in 0..n { let x = r[i * nb + b]; lo = lo.min(x[0]); hi = hi.max(x[1]); c[i] = x[1]; } [lo, *c.select_nth_unstable_by(n / 2, |a, b| a.total_cmp(b)).1, hi] }).collect() }

// ---- one whole hero run: every real metric group, 140 hardware readings from 176 hosts, 48 histograms of 384 bins
pub fn marin(dir: &str) -> R<()> {
    const ST: usize = 393_216; const NB: usize = ST / 256; const BINS: usize = 384;
    let g: Vec<(usize, &str)> = include_str!("marin-groups.txt").lines().map(|l| { let (n, s) = l.split_once(' ').unwrap(); (n.parse().unwrap(), s) }).collect();
    let train: usize = g.iter().map(|x| x.0).sum(); let hw = 140 * 176; let total = train + hw; let every = |s: usize| if s < train && s % 4 != 0 { 10 } else { 1 }; // about 3 in 4 are norms, logged every 10 steps
    let odd = (train + 77 * 176 + 5, 300_000usize); let t = Instant::now(); let f = file(format!("{dir}/m256")); let f1 = file(format!("{dir}/m1024")); let hf = file(format!("{dir}/hist")); let vals = AtomicUsize::new(0);
    par(total, 16, |s| {
        let e = every(s); let mut a: Vec<P2> = Vec::with_capacity(NB); let mut n = 0;
        for b in 0..NB { let (mut lo, mut hi) = (f32::MAX, f32::MIN); let mut k = (b * 256).next_multiple_of(e); while k < (b + 1) * 256 { let mut x = 1.0 + 0.3 * u(s as u32, k as u32); if (s, k) == odd { x = 99.0; } lo = lo.min(x); hi = hi.max(x); n += 1; k += e; } a.push([lo, hi]); }
        vals.fetch_add(n, Relaxed); f.write_all_at(&asb_p2(&a), (s * NB * 8) as u64).unwrap(); let c: Vec<P2> = a.chunks_exact(4).map(mm).collect(); f1.write_all_at(&asb_p2(&c), (s * NB / 4 * 8) as u64).unwrap(); });
    par(48, 16, |l| { let mut o = vec![0u32; NB * BINS]; for b in 0..NB { for k in 0..256 { for i in 0..BINS { o[b * BINS + i] += h32((l * BINS + i) as u32, (b * 256 + k) as u32) & 1023; } } } hf.write_all_at(&asb_u32(&o), (l * NB * BINS * 4) as u64).unwrap(); });
    println!("built {:.1} s\t{train} series in {} groups + {hw} hardware\t{:.1} G values + {:.1} G histogram counts\tchart files {:.2} GB", t.elapsed().as_secs_f64(), g.len(), vals.into_inner() as f64 / 1e9, (48 * BINS * ST) as f64 / 1e9, [&f, &f1, &hf].iter().map(|x| x.metadata().unwrap().len()).sum::<u64>() as f64 / 1e9);
    let mut at = 0; let off: Vec<(usize, usize)> = g.iter().map(|x| { let o = at; at += x.0; (o, x.0) }).collect(); let show = |o: usize, n: usize| { std::hint::black_box(band(&rd_p2(&f, o * NB, n * NB), n, NB)); };
    println!("all {} groups as bands, whole run\t{}", g.len(), med(7, || par(g.len(), TH, |i| show(off[i].0, off[i].1))));
    println!("50 largest groups\t{}", med(7, || par(50, TH, |i| show(off[i].0, off[i].1))));
    println!("50 hardware charts, 176 hosts each\t{}", med(7, || par(50, TH, |i| show(train + i * 176, 176))));
    println!("48 histogram heatmaps, whole run\t{}", med(7, || par(48, TH, |l| { std::hint::black_box(rd_u32(&hf, l * NB * BINS, NB * BINS)); })));
    let hit = Mutex::new(vec![]); println!("scan all {total} series for a one-step spike\t{}", med(5, || par(total.div_ceil(512), TH, |c| { let n = 512.min(total - c * 512); for (i, x) in rd_p2(&f1, c * 512 * NB / 4, n * NB / 4).iter().enumerate() { if x[1] > 50.0 { hit.lock().unwrap().push((c * 512 + i / (NB / 4), i % (NB / 4))); } } })));
    let h = hit.into_inner().unwrap(); assert!(!h.is_empty() && h.iter().all(|x| *x == (odd.0, odd.1 / 1024))); Ok(())
}

// ---- the runs table at 127,114 runs with uneven, wide summaries
const RUNS: usize = 127_114; const KEYS: usize = 3860;
fn nkeys(r: usize) -> usize { match h32(r as u32, 9) % 100 { 0..=49 => 8 + (h32(r as u32, 3) % 52) as usize, 50..=89 => 270 + (h32(r as u32, 3) % 200) as usize, 90..=97 => 1008, _ => KEYS } }
fn sv(r: usize, k: usize) -> f32 { (u(r as u32, k as u32) * 1e4).round() / 1e4 + if k == 0 { r as f32 * 1e-6 } else { 0.0 } }
fn top(mut v: Vec<(f32, u32)>) -> Vec<u32> { v.sort_by(|a, b| a.0.total_cmp(&b.0)); v.truncate(50); v.into_iter().map(|x| x.1).collect() }
pub fn runs(dir: &str, url: &str) -> R<()> {
    let cells: usize = (0..RUNS).map(nkeys).sum(); println!("{RUNS} runs, {:.1} M summary values, {:.0} per run", cells as f64 / 1e6, cells as f64 / RUNS as f64);
    let want = top((0..RUNS).filter(|&r| nkeys(r) > 5 && sv(r, 5) > 0.5).map(|r| (sv(r, 0), r as u32)).collect());
    // column files: one sorted (run, value) list per metric
    let t = Instant::now(); let f = file(format!("{dir}/cols")); let mut ix = vec![(0usize, 0usize); KEYS]; let mut at = 0; for (k, x) in ix.iter_mut().enumerate() { let n = (0..RUNS).filter(|&r| nkeys(r) > k).count(); *x = (at, n); at += n; }
    par(KEYS, 8, |k| { let c: Vec<(u32, f32)> = (0..RUNS).filter(|&r| nkeys(r) > k).map(|r| (r as u32, sv(r, k))).collect(); f.write_all_at(&asb_pair(&c), (ix[k].0 * 8) as u64).unwrap(); });
    println!("column files\tbuilt {:.1} s, {:.2} GB", t.elapsed().as_secs_f64(), f.metadata()?.len() as f64 / 1e9);
    let q = || { let b = rd_pair(&f, ix[5].0, ix[5].1); let mut ok = vec![false; RUNS]; for (r, v) in b { ok[r as usize] = v > 0.5; } top(rd_pair(&f, ix[0].0, ix[0].1).into_iter().filter(|x| ok[x.0 as usize]).map(|x| (x.1, x.0)).collect()) };
    assert_eq!(q(), want); println!("column files\tfilter + sort, first 50 of {RUNS}\t{}", med(11, || { q(); }));
    let ids = |c: &mut Client, s: &str| -> Vec<u32> { c.query(s, &[]).unwrap().iter().map(|r| r.get::<_, i32>(0) as u32).collect() };
    let mut c = conn(url)?; c.batch_execute("drop table if exists rs; drop table if exists sv; create table rs(id int4 primary key, summary jsonb); create table sv(key int4, run int4, v float4)")?;
    let t = Instant::now(); par(RUNS.div_ceil(500), TH, |a| { use std::fmt::Write as _; let a = a * 500; let mut o = String::new();
        for r in a..(a + 500).min(RUNS) { write!(o, "{r}\t{{").unwrap(); for k in 0..nkeys(r) { write!(o, "{}\"grad/norm/blocks.{}.k{k}\":{}", if k > 0 { "," } else { "" }, k % 48, sv(r, k)).unwrap(); } o.push_str("}\n"); }
        let mut c = conn(url).unwrap(); let mut w = c.copy_in("copy rs from stdin").unwrap(); w.write_all(o.as_bytes()).unwrap(); w.finish().unwrap(); });
    c.batch_execute("vacuum analyze rs")?; println!("postgres, one JSON per run\tloaded {:.1} s, {:.2} GB", t.elapsed().as_secs_f64(), c.query_one("select pg_total_relation_size('rs')::int8", &[])?.get::<_, i64>(0) as f64 / 1e9);
    let sql = "select id from rs where (summary->>'grad/norm/blocks.5.k5')::float4 > 0.5 order by (summary->>'grad/norm/blocks.0.k0')::float4 limit 50";
    assert_eq!(ids(&mut c, sql), want); println!("postgres, one JSON per run\tfilter + sort\t{}", med(3, || { ids(&mut c, sql); })); c.batch_execute("drop table rs")?;
    let t = Instant::now(); par(KEYS.div_ceil(20), TH, |a| { let a = a * 20; let mut c = conn(url).unwrap(); copy(&mut c, "copy sv from stdin binary", (a..(a + 20).min(KEYS)).flat_map(|k| (0..RUNS).filter(move |&r| nkeys(r) > k).map(move |r| [(k as i32).to_be_bytes(), (r as i32).to_be_bytes(), sv(r, k).to_be_bytes(), [0; 4]])), 3).unwrap(); });
    c.batch_execute("set maintenance_work_mem='2GB'")?; c.batch_execute("create unique index on sv(key,run) include (v)")?; c.batch_execute("vacuum analyze sv")?; println!("postgres, one row per value\tloaded {:.1} s, {:.2} GB", t.elapsed().as_secs_f64(), c.query_one("select pg_total_relation_size('sv')::int8", &[])?.get::<_, i64>(0) as f64 / 1e9);
    let sql = "select a.run from sv a join sv b on b.run = a.run and b.key = 5 and b.v > 0.5 where a.key = 0 order by a.v limit 50";
    assert_eq!(ids(&mut c, sql), want); println!("postgres, one row per value\tfilter + sort\t{}", med(7, || { ids(&mut c, sql); })); c.batch_execute("drop table sv")?; Ok(())
}

// ---- hardware samples keyed by time: 28 readings x 176 hosts every 15 s for a week = 197M samples
const HM: usize = 28; const HH: usize = 176; const HS: usize = 40_000; const BK: usize = 40; const HB: usize = HS / BK; const SP: (usize, usize, usize) = (7, 99, 31_007);
fn hv(m: usize, h: usize, t: usize) -> f32 { if (m, h, t) == SP { 999.0 } else { (400.0 + 500.0 * u((m * HH + h) as u32, t as u32)).round() / 10.0 } }
fn http(port: u16, path: &str, body: &[u8]) -> R<Vec<u8>> {
    let mut s = TcpStream::connect(("127.0.0.1", port))?; s.set_nodelay(true)?; s.write_all(format!("POST {path} HTTP/1.0\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes())?; s.write_all(body)?;
    let mut o = vec![]; s.read_to_end(&mut o)?; let i = o.windows(4).position(|w| w == b"\r\n\r\n").ok_or("no header")?;
    if !o.starts_with(b"HTTP/1.0 2") && !o.starts_with(b"HTTP/1.1 2") { return Err(String::from_utf8_lossy(&o[..o.len().min(400)]).into_owned().into()); } Ok(o[i + 4..].to_vec())
}
fn enc(q: &str) -> String { q.bytes().map(|b| if b.is_ascii_alphanumeric() { (b as char).to_string() } else { format!("%{b:02X}") }).collect() }
fn dash(name: &str, f: impl Fn(usize) + Sync) { println!("{name}\tone chart {}\t50 charts {}", med(7, || f(3)), med(3, || par(50, TH, |i| f(i % HM)))); }
pub fn hw(which: &str, dir: &str) -> R<()> {
    let n = (HM * HH * HS) as f64;
    let load = |name: &str, f: &(dyn Fn(usize, usize) + Sync)| { let t = Instant::now(); par(TH, TH, |i| for b in 0..HS / 1000 { f(i, b * 1000) }); let e = t.elapsed().as_secs_f64(); println!("{name}\tloaded {:.0} M samples in {e:.1} s, {:.1} M/s", n / 1e6, n / e / 1e6); };
    if which == "vm" {
        use std::fmt::Write as _; let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs() as usize; let t0 = (now - HS * 15 - 3600) / 600 * 600;
        load("victoriametrics", &|i, b| { let mut o = String::with_capacity(7 << 20); for t in b..b + 1000 { for h in (i..HH).step_by(TH) { write!(o, "hw,host={h} ").unwrap(); for m in 0..HM { write!(o, "{}m{m}={}", if m > 0 { "," } else { "" }, hv(m, h, t)).unwrap(); } writeln!(o, " {}", (t0 + t * 15) * 1000).unwrap(); } } http(18428, "/write?precision=ms", o.as_bytes()).unwrap(); });
        http(18428, "/internal/force_flush", &[])?; let (a, b) = (t0 + 600, t0 + HS * 15);
        let q = |m: usize, x: &str| String::from_utf8(http(18428, &format!("/api/v1/query_range?nocache=1&start={a}&end={b}&step=600&query={}", enc(&x.replace('#', &format!("hw_m{m}[600s]")))), &[]).unwrap()).unwrap();
        assert!(q(7, "max(max_over_time(#))").contains("\"999\"")); dash("victoriametrics", |m| for x in ["min(min_over_time(#))", "quantile(0.5, max_over_time(#))", "max(max_over_time(#))"] { std::hint::black_box(q(m, x)); });
        println!("victoriametrics\tfind the host with the spike: {}", med(5, || { let r = String::from_utf8(http(18428, &format!("/api/v1/query?nocache=1&time={b}&query={}", enc("max_over_time({__name__=~\"hw_.*\"}[7d]) > 500")), &[]).unwrap()).unwrap(); assert!(r.contains("\"host\":\"99\""), "{r}"); }));
    } else if which == "ch" {
        for q in ["drop table if exists hw", "drop table if exists hwr", "create table hw(m UInt8, h UInt16, t UInt32 codec(Delta,ZSTD), v Float32 codec(ZSTD)) engine=MergeTree order by (m,h,t)", "create table hwr(m UInt8, b UInt32, h UInt16, mn Float32, mx Float32) engine=MergeTree order by (m,b,h)"] { ch(q, &[])?; }
        load("clickhouse", &|i, b| { let mut o = Vec::with_capacity(7 << 20); for t in b..b + 1000 { for h in (i..HH).step_by(TH) { for m in 0..HM { o.push(m as u8); o.extend((h as u16).to_le_bytes()); o.extend((t as u32).to_le_bytes()); o.extend(hv(m, h, t).to_le_bytes()); } } } ch("insert into hw format RowBinary", &o).unwrap(); });
        dash("clickhouse, every sample", |m| { let r = ch(&format!("select b, min(mn), quantileExact(0.5)(mx), max(mx) from (select h, intDiv(t,{BK}) b, min(v) mn, max(v) mx from hw where m={m} group by h,b) group by b order by b format RowBinary"), &[]).unwrap(); assert!(r.len() >= HB * 16); });
        let t = Instant::now(); ch(&format!("insert into hwr select m, intDiv(t,{BK}) b, h, min(v), max(v) from hw group by m,b,h"), &[])?; println!("clickhouse\trollup built in {:.1} s", t.elapsed().as_secs_f64());
        dash("clickhouse, rollup", |m| { let r = ch(&format!("select b, min(mn), quantileExact(0.5)(mx), max(mx) from hwr where m={m} group by b order by b format RowBinary"), &[]).unwrap(); assert!(r.len() >= HB * 16); });
        println!("clickhouse\tfind the host with the spike: {}", med(5, || assert_eq!(ch("select m, h from hw where v > 500 format TSV", &[]).unwrap(), b"7\t99\n")));
        println!("clickhouse\tbytes per sample: {}", String::from_utf8(ch("select table, round(sum(bytes_on_disk)/197120000,2) from system.parts where active and table in ('hw','hwr') group by table format TSV", &[])?)?.replace(['\n', '\t'], " "));
    } else {
        let f = file(format!("{dir}/hw")); let at = AtomicU64::new(0); let rf = file(format!("{dir}/hwraw")); let t = Instant::now();
        par(HM * HH, TH, |s| { let (m, h) = (s / HH, s % HH); let v: Vec<f32> = (0..HS).map(|t| hv(m, h, t)).collect(); let a: Vec<P2> = v.chunks_exact(BK).map(|c| c.iter().fold([f32::MAX, f32::MIN], |a, x| [a[0].min(*x), a[1].max(*x)])).collect(); f.write_all_at(&asb_p2(&a), (s * HB * 8) as u64).unwrap(); for c in v.chunks(1000) { let z = zstd::bulk::compress(&asb_f32(c), 1).unwrap(); rf.write_all_at(&z, at.fetch_add(z.len() as u64, SeqCst)).unwrap(); } });
        f.sync_all()?; rf.sync_all()?; let e = t.elapsed().as_secs_f64(); println!("files\tpacked in {e:.1} s, {:.1} M/s\t{:.2} bytes per sample + {:.2} chart files", n / e / 1e6, at.into_inner() as f64 / n, (HM * HH * HB * 8) as f64 / n);
        let b = |m: usize| band(&rd_p2(&f, m * HH * HB, HH * HB), HH, HB); assert_eq!(b(7)[SP.2 / BK][2], 999.0); dash("files", |m| { std::hint::black_box(b(m)); });
        println!("files\tfind the host with the spike: {}", med(5, || { let r = rd_p2(&f, 0, HM * HH * HB); let i = r.iter().position(|x| x[1] > 500.0).unwrap() / HB; assert_eq!((i / HH, i % HH), (7, 99)); }));
    }
    Ok(())
}
