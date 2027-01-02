//! `TRKB`: the 8-byte-aligned binary columnar ingest frame (`spec/api.md`, section 3).
//!
//! ```text
//! header (48 B)  "TRKB" version:u16 layout:u8 flags:u8 attempt:i32 writer:i32 seq:i64
//!                n_items:u32 n_points:u32 digest:[u8;16]
//! layout 1       step:i64 time_ms:i64 source_step:i64 val_kind:u8 pad:[u8;7]
//!                metric_ids:[i32;n]+pad values:[f64|f32;n]+pad
//! layout 0       n × { metric:i32 count:u32 start_step:i64 stride:i64 kind:u8 flags:u8 pad:[u8;6]
//!                      [steps] [times_ms] [source_steps]  values | schema:u32 placement:u32 width:u32 pad:u32 counts }
//! ```
//!
//! The digest is BLAKE3 over the frame as sent, with the digest field zeroed. The first 16 bytes
//! travel in the header; a header digest of all zeros means the client did not compute one.

#[cfg(feature = "arrow")]
use crate::{BatchV4, ScalarView};
use crate::{Counts, Error, FixedCountsBatch, FixedCountsSeries, NULL, Result, ScalarColumns, float::fits_f32};
use std::collections::HashMap;

pub const CONTENT_TYPE: &str = "application/vnd.trk.batch.v1";
pub const MAGIC: [u8; 4] = *b"TRKB";
pub const VERSION: u16 = 1;
pub const HEADER_LEN: usize = 48;
pub const MAX_BODY: usize = 16 << 20;
pub const MAX_POINTS: usize = 1 << 20;
/// Older versions acknowledged batches whose frames came out larger than they accept themselves.
const MAX_STORED_BODY: usize = 256 << 20;
pub const FLAG_ZSTD: u8 = 1;

const SERIES: u8 = 0;
const WIDE: u8 = 1;
const HAS_TIMES: u8 = 1;
const HAS_SOURCE: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Key {
    pub attempt: i32,
    pub writer: i32,
    pub seq: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Frame {
    pub key: Key,
    pub digest: [u8; 32],
    pub scalars: ScalarColumns,
    pub counts: FixedCountsBatch,
}

// ---------------------------------------------------------------------------------------- encode

struct Out(Vec<u8>);

impl Out {
    fn i32(&mut self, v: i32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn i64(&mut self, v: i64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn i64s(&mut self, v: impl Iterator<Item = i64>) {
        v.for_each(|x| self.i64(x));
    }
    fn pad(&mut self) {
        self.0.resize(self.0.len().next_multiple_of(8), 0);
    }
    fn floats(&mut self, v: impl Iterator<Item = f64>, single: bool) {
        if single {
            v.for_each(|x| self.0.extend_from_slice(&(x as f32).to_le_bytes()));
        } else {
            v.for_each(|x| self.0.extend_from_slice(&x.to_le_bytes()));
        }
        self.pad();
    }
}

fn step_to_wire(step: i64) -> i64 {
    if step == NULL { -1 } else { step }
}
fn step_from_wire(step: i64) -> i64 {
    if step == -1 { NULL } else { step }
}

fn header(key: Key, layout: u8, n_items: usize, n_points: usize, capacity: usize) -> Out {
    let mut out = Out(Vec::with_capacity(HEADER_LEN + capacity));
    out.0.extend_from_slice(&MAGIC);
    out.0.extend_from_slice(&VERSION.to_le_bytes());
    out.0.extend_from_slice(&[layout, 0]);
    out.i32(key.attempt);
    out.i32(key.writer);
    out.i64(key.seq);
    out.u32(n_items as u32);
    out.u32(n_points as u32);
    out.0.extend_from_slice(&[0; 16]);
    out
}

fn digest(frame: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(&frame[..32]).update(&[0; 16]).update(&frame[HEADER_LEN..]);
    *h.finalize().as_bytes()
}

/// Fills in the header digest and returns the full one.
fn seal(mut frame: Vec<u8>) -> (Vec<u8>, [u8; 32]) {
    let full = digest(&frame);
    frame[32..48].copy_from_slice(&full[..16]);
    (frame, full)
}

/// Encodes a batch, choosing the wide layout when every scalar shares one step and time.
pub fn encode(key: Key, scalars: &ScalarColumns, counts: &FixedCountsBatch) -> (Vec<u8>, [u8; 32]) {
    let c = scalars;
    let n = c.len();
    let shared = n > 0
        && counts.series.is_empty()
        && [&c.step, &c.time_ms, &c.source_step].iter().all(|v| v.iter().all(|x| *x == v[0]));
    if shared {
        let single = c.value.iter().all(|v| fits_f32(*v));
        let mut out = header(key, WIDE, n, n, 32 + n * 12 + 16);
        out.i64(step_to_wire(c.step[0]));
        out.i64(c.time_ms[0]);
        out.i64(step_to_wire(c.source_step[0]));
        out.0.extend_from_slice(&[u8::from(single), 0, 0, 0, 0, 0, 0, 0]);
        c.metric.iter().for_each(|m| out.i32(*m));
        out.pad();
        out.floats(c.value.iter().copied(), single);
        return seal(out.0);
    }

    // Group rows by metric in first-seen order. Order within a metric is kept, because a later row
    // at the same step replaces an earlier one.
    let mut order: Vec<i32> = Vec::new();
    let mut rows: HashMap<i32, Vec<usize>> = HashMap::new();
    for (i, m) in c.metric.iter().enumerate() {
        rows.entry(*m)
            .or_insert_with(|| {
                order.push(*m);
                Vec::new()
            })
            .push(i);
    }
    let points = n + counts.series.iter().map(|s| s.steps.len()).sum::<usize>();
    let mut out = header(key, SERIES, order.len() + counts.series.len(), points, n * 16 + 1024);
    for metric in order {
        let idx = &rows[&metric];
        let pick = |v: &[i64]| idx.iter().map(|&i| v[i]).collect::<Vec<_>>();
        let (steps, times, source) = (pick(&c.step), pick(&c.time_ms), pick(&c.source_step));
        let single = idx.iter().all(|&i| fits_f32(c.value[i]));
        let source = source.iter().any(|s| *s != NULL).then_some(source);
        series_header(&mut out, metric, &steps, &times, source.as_deref(), u8::from(single));
        out.floats(idx.iter().map(|&i| c.value[i]), single);
    }
    for s in &counts.series {
        let kind = match s.counts {
            Counts::U32(_) => 2,
            Counts::U64(_) => 3,
        };
        series_header(&mut out, s.metric, &s.steps, &s.times_ms, None, kind);
        for v in [s.schema_id, s.placement_id, s.width, 0] {
            out.u32(v);
        }
        match &s.counts {
            Counts::U32(v) => v.iter().for_each(|x| out.u32(*x)),
            Counts::U64(v) => v.iter().for_each(|x| out.0.extend_from_slice(&x.to_le_bytes())),
        }
        out.pad();
    }
    seal(out.0)
}

fn series_header(out: &mut Out, metric: i32, steps: &[i64], times: &[i64], source: Option<&[i64]>, kind: u8) {
    let stride = match steps {
        _ if steps.iter().all(|s| *s == NULL) => -1,
        [_] => 1,
        [a, b, ..] if *a != NULL && b > a && steps.windows(2).all(|w| w[1].wrapping_sub(w[0]) == b - a) => b - a,
        _ => 0,
    };
    let has_times = times.iter().any(|t| *t != NULL);
    out.i32(metric);
    out.u32(steps.len() as u32);
    out.i64(if stride > 0 { steps[0] } else { -1 });
    out.i64(stride);
    let flags = if has_times { HAS_TIMES } else { 0 } | if source.is_some() { HAS_SOURCE } else { 0 };
    out.0.extend_from_slice(&[kind, flags, 0, 0, 0, 0, 0, 0]);
    if stride == 0 {
        out.i64s(steps.iter().map(|s| step_to_wire(*s)));
    }
    if has_times {
        out.i64s(times.iter().copied());
    }
    if let Some(source) = source {
        out.i64s(source.iter().map(|s| step_to_wire(*s)));
    }
}

/// The canonical frame for a batch that arrived as JSON or Arrow.
#[cfg(feature = "arrow")]
pub fn encode_batch(b: &BatchV4) -> Result<(Vec<u8>, [u8; 32])> {
    let scalars = match &b.scalars {
        Some(s) => ScalarView::new(s)?.to_columns(),
        None => ScalarColumns::default(),
    };
    let empty = FixedCountsBatch::default();
    let key = Key { attempt: b.attempt.0, writer: b.writer.0, seq: b.seq };
    Ok(encode(key, &scalars, b.fixed_counts.as_ref().unwrap_or(&empty)))
}

// ---------------------------------------------------------------------------------------- decode

struct In<'a> {
    buf: &'a [u8],
    pos: usize,
}

fn le<const N: usize>(b: &[u8]) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&b[..N]);
    out
}

impl<'a> In<'a> {
    /// Takes `count * size` bytes plus padding to the next 8-byte boundary.
    fn take(&mut self, count: usize, size: usize) -> Result<&'a [u8]> {
        let len = count.checked_mul(size).ok_or_else(|| Error::invalid("frame length overflows"))?;
        let end = self.pos.checked_add(len).filter(|end| *end <= self.buf.len());
        let end = end.ok_or_else(|| Error::invalid("frame is truncated"))?;
        let out = &self.buf[self.pos..end];
        self.pos = end.next_multiple_of(8);
        if self.pos > self.buf.len() {
            return Err(Error::invalid("frame is missing trailing padding"));
        }
        Ok(out)
    }
    fn i64s(&mut self, n: usize) -> Result<impl Iterator<Item = i64> + 'a> {
        Ok(self.take(n, 8)?.as_chunks::<8>().0.iter().map(|b| i64::from_le_bytes(le(b))))
    }
    fn floats(&mut self, n: usize, single: bool, out: &mut Vec<f64>) -> Result<()> {
        if single {
            out.extend(self.take(n, 4)?.as_chunks::<4>().0.iter().map(|b| f64::from(f32::from_le_bytes(le(b)))));
        } else {
            out.extend(self.take(n, 8)?.as_chunks::<8>().0.iter().map(|b| f64::from_le_bytes(le(b))));
        }
        Ok(())
    }
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(le(&b[at..]))
}
fn i64_at(b: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(le(&b[at..]))
}

#[cfg(feature = "zstd")]
fn unzstd(body: &[u8]) -> Result<Vec<u8>> {
    use std::io::Read;
    let mut out = Vec::new();
    zstd::stream::read::Decoder::new(body)
        .and_then(|d| d.take(MAX_BODY as u64 + 1).read_to_end(&mut out))
        .map_err(|_| Error::invalid("frame body is not valid zstd"))?;
    if out.len() > MAX_BODY {
        return Err(Error::TooLarge("frame body is over 16 MiB once decompressed".into()));
    }
    Ok(out)
}
#[cfg(not(feature = "zstd"))]
fn unzstd(_: &[u8]) -> Result<Vec<u8>> {
    Err(Error::Unsupported("this build cannot read zstd frames".into()))
}

/// How many items and points a frame has, if it is no larger than allowed.
fn sizes(frame: &[u8], max_body: usize, max_points: usize) -> Result<(usize, usize)> {
    if frame.len() > HEADER_LEN + max_body {
        return Err(Error::TooLarge(format!("a batch takes at most {} MiB as a frame", max_body >> 20)));
    }
    let (n_items, n_points) = (u32_at(frame, 24) as usize, u32_at(frame, 28) as usize);
    if n_points > max_points || n_items > max_points {
        return Err(Error::TooLarge(format!("a batch holds at most {max_points} points")));
    }
    Ok((n_items, n_points))
}

/// Whether [`decode`] accepts an encoded frame of this size. JSON and Arrow can carry more in a
/// request than fits, and what is logged must be readable after a restart.
pub fn check_size(frame: &[u8]) -> Result<()> {
    sizes(frame, MAX_BODY, MAX_POINTS).map(drop)
}

/// Reads a frame from a client.
pub fn decode(frame: &[u8]) -> Result<Frame> {
    decode_within(frame, MAX_BODY, MAX_POINTS)
}

/// Reads a frame back from a log. It was acknowledged, so it may be as large as an older version
/// could make it. A point takes at least four bytes, which bounds what is allocated.
pub fn decode_stored(frame: &[u8]) -> Result<Frame> {
    decode_within(frame, MAX_STORED_BODY, MAX_POINTS.max(frame.len() / 4))
}

fn decode_within(frame: &[u8], max_body: usize, max_points: usize) -> Result<Frame> {
    if frame.len() < HEADER_LEN || frame[..4] != MAGIC {
        return Err(Error::invalid("not a TRKB frame"));
    }
    let (n_items, n_points) = sizes(frame, max_body, max_points)?;
    let version = u16::from_le_bytes(le(&frame[4..]));
    if version != VERSION {
        return Err(Error::Unsupported(format!("TRKB version {version}")));
    }
    let (layout, flags) = (frame[6], frame[7]);
    if flags & !FLAG_ZSTD != 0 {
        return Err(Error::Unsupported(format!("TRKB flags {flags:#x}")));
    }
    let key = Key { attempt: u32_at(frame, 8) as i32, writer: u32_at(frame, 12) as i32, seq: i64_at(frame, 16) };
    let full = digest(frame);
    let sent = &frame[32..48];
    if sent != [0; 16] && *sent != full[..16] {
        return Err(Error::invalid("frame digest does not match its contents"));
    }

    let inflated;
    let body = if flags & FLAG_ZSTD != 0 {
        inflated = unzstd(&frame[HEADER_LEN..])?;
        &inflated[..]
    } else {
        &frame[HEADER_LEN..]
    };
    let mut r = In { buf: body, pos: 0 };
    let mut c = ScalarColumns::default();
    let mut counts = FixedCountsBatch::default();
    match layout {
        WIDE => {
            if n_items != n_points {
                return Err(Error::invalid("a wide frame has one point per metric"));
            }
            let h = r.take(32, 1)?;
            let single = match h[24] {
                0 => false,
                1 => true,
                k => return Err(Error::Invalid(format!("unknown value kind {k}"))),
            };
            c.metric.extend(r.take(n_items, 4)?.as_chunks::<4>().0.iter().map(|b| i32::from_le_bytes(le(b))));
            r.floats(n_items, single, &mut c.value)?;
            c.step = vec![step_from_wire(i64_at(h, 0)); n_items];
            c.time_ms = vec![i64_at(h, 8); n_items];
            c.source_step = vec![step_from_wire(i64_at(h, 16)); n_items];
        }
        SERIES => {
            let mut seen = 0;
            for _ in 0..n_items {
                let h = r.take(32, 1)?;
                let (metric, n) = (u32_at(h, 0) as i32, u32_at(h, 4) as usize);
                let (start, stride, kind, flags) = (i64_at(h, 8), i64_at(h, 16), h[24], h[25]);
                seen += n;
                // Checked before anything is allocated: `n` comes off the wire.
                if seen > n_points {
                    return Err(Error::invalid("series hold more points than the header says"));
                }
                let steps: Vec<i64> = match stride {
                    0 => r.i64s(n)?.map(step_from_wire).collect(),
                    -1 => vec![NULL; n],
                    1.. => {
                        let last = (n as i64 - 1).max(0).checked_mul(stride).and_then(|d| start.checked_add(d));
                        last.ok_or_else(|| Error::invalid("series steps overflow"))?;
                        (0..n as i64).map(|i| start + i * stride).collect()
                    }
                    _ => return Err(Error::Invalid(format!("bad stride {stride}"))),
                };
                let times: Vec<i64> = if flags & HAS_TIMES != 0 { r.i64s(n)?.collect() } else { vec![NULL; n] };
                let source: Vec<i64> =
                    if flags & HAS_SOURCE != 0 { r.i64s(n)?.map(step_from_wire).collect() } else { vec![NULL; n] };
                match kind {
                    0 | 1 => {
                        r.floats(n, kind == 1, &mut c.value)?;
                        c.metric.resize(c.metric.len() + n, metric);
                        c.step.extend(steps);
                        c.time_ms.extend(times);
                        c.source_step.extend(source);
                    }
                    2 | 3 => {
                        let h = r.take(16, 1)?;
                        let width = u32_at(h, 8);
                        let total = n.checked_mul(width as usize).filter(|_| width > 0);
                        let total = total.ok_or_else(|| Error::invalid("bad fixed-counts width"))?;
                        let counts_of = if kind == 2 {
                            Counts::U32(
                                r.take(total, 4)?
                                    .as_chunks::<4>()
                                    .0
                                    .iter()
                                    .map(|b| u32::from_le_bytes(le(b)))
                                    .collect(),
                            )
                        } else {
                            Counts::U64(
                                r.take(total, 8)?
                                    .as_chunks::<8>()
                                    .0
                                    .iter()
                                    .map(|b| u64::from_le_bytes(le(b)))
                                    .collect(),
                            )
                        };
                        counts.series.push(FixedCountsSeries {
                            metric,
                            schema_id: u32_at(h, 0),
                            placement_id: u32_at(h, 4),
                            width,
                            steps,
                            times_ms: times,
                            counts: counts_of,
                        });
                    }
                    k => return Err(Error::Invalid(format!("unknown series kind {k}"))),
                }
            }
            if seen != n_points {
                return Err(Error::invalid("series hold fewer points than the header says"));
            }
        }
        other => return Err(Error::Unsupported(format!("TRKB layout {other}"))),
    }
    if r.pos != body.len() {
        return Err(Error::invalid("frame has trailing bytes"));
    }
    Ok(Frame { key, digest: full, scalars: c, counts })
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: Key = Key { attempt: 3, writer: 7, seq: 42 };

    fn same(a: &Frame, scalars: &ScalarColumns, counts: &FixedCountsBatch) {
        assert_eq!(a.key, KEY);
        assert_eq!(&a.counts, counts);
        assert_eq!(a.scalars.metric, scalars.metric);
        assert_eq!(a.scalars.step, scalars.step);
        assert_eq!(a.scalars.time_ms, scalars.time_ms);
        assert_eq!(a.scalars.source_step, scalars.source_step);
        for (x, y) in a.scalars.value.iter().zip(&scalars.value) {
            assert!(x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()), "{x} != {y}");
        }
    }

    fn wide(n: i32, value: impl Fn(i32) -> f64) -> ScalarColumns {
        let mut c = ScalarColumns::default();
        (0..n).for_each(|m| c.push(m, Some(9), Some(1_700_000_000_000), None, value(m)));
        c
    }

    #[test]
    fn wide_frames_round_trip_and_stay_small() {
        let f64s = wide(1001, |m| if m == 5 { f64::NAN } else { f64::from(m) * 0.1 });
        let (bytes, digest) = encode(KEY, &f64s, &FixedCountsBatch::default());
        assert_eq!(bytes.len() % 8, 0);
        assert_eq!(bytes[6], WIDE);
        let frame = decode(&bytes).unwrap();
        same(&frame, &f64s, &FixedCountsBatch::default());
        assert_eq!(frame.digest, digest);

        // 1,000 f32 metrics cost about 8 bytes each: a 4-byte id and a 4-byte value.
        let (bytes, _) = encode(KEY, &wide(1000, |m| f64::from(m) * 0.5), &FixedCountsBatch::default());
        assert!(bytes.len() <= 8_000 + HEADER_LEN + 32, "{}", bytes.len());
    }

    #[test]
    fn series_frames_round_trip_every_shape() {
        let mut c = ScalarColumns::default();
        for s in 0..100 {
            c.push(1, Some(s * 10), None, None, s as f64); // regular stride, f32
        }
        for s in [5, 3, 3, 900] {
            c.push(2, Some(s), Some(s * 7), Some(s + 1), 0.1 * s as f64); // explicit steps, f64
        }
        c.push(3, None, Some(-5), None, f64::NEG_INFINITY); // wall time only
        c.push(3, None, Some(6), None, f64::NAN);
        let counts = FixedCountsBatch {
            series: vec![
                FixedCountsSeries {
                    metric: 9,
                    schema_id: 1,
                    placement_id: 2,
                    width: 3,
                    steps: vec![0, 256],
                    times_ms: vec![NULL; 2],
                    counts: Counts::U32(vec![1, 2, 3, 4, 5, u32::MAX]),
                },
                FixedCountsSeries {
                    metric: 10,
                    schema_id: 1,
                    placement_id: 0,
                    width: 1,
                    steps: vec![7],
                    times_ms: vec![8],
                    counts: Counts::U64(vec![u64::MAX]),
                },
            ],
        };
        let (bytes, _) = encode(KEY, &c, &counts);
        assert_eq!(bytes[6], SERIES);
        same(&decode(&bytes).unwrap(), &c, &counts);
    }

    #[test]
    fn damaged_frames_are_errors_not_panics() {
        let (good, _) = encode(KEY, &wide(9, f64::from), &FixedCountsBatch::default());
        for cut in 0..good.len() {
            assert!(decode(&good[..cut]).is_err());
        }
        // Flip each byte with the digest cleared, so the structural checks have to cope alone.
        let counts = FixedCountsBatch {
            series: vec![FixedCountsSeries {
                metric: 9,
                schema_id: 1,
                placement_id: 2,
                width: 3,
                steps: vec![0, 5],
                times_ms: vec![NULL; 2],
                counts: Counts::U32(vec![1; 6]),
            }],
        };
        let (series, _) = encode(KEY, &ScalarColumns::default(), &counts);
        for base in [good, series] {
            for i in 0..base.len() {
                for bit in [1, 0x80, 0xff] {
                    let mut bad = base.clone();
                    bad[i] ^= bit;
                    if !(32..48).contains(&i) {
                        assert!(decode(&bad).is_err(), "digest missed byte {i}");
                    }
                    bad[32..48].fill(0);
                    let _ = decode(&bad);
                }
            }
        }
    }

    #[test]
    fn what_is_too_large_to_send_can_be_read_back_from_a_log() {
        let series = |rows: usize, width: u32| FixedCountsBatch {
            series: vec![FixedCountsSeries {
                metric: 9,
                schema_id: 1,
                placement_id: 0,
                width,
                steps: (0..rows as i64).collect(),
                times_ms: vec![NULL; rows],
                counts: Counts::U32(vec![1; rows * width as usize]),
            }],
        };
        // The largest body that fits, then one row more, then one point more than a batch may have.
        let fits = (MAX_BODY - 48) / (4 * 384);
        for (counts, accepted) in [(series(fits, 384), true), (series(fits + 1, 384), false)] {
            let (bytes, _) = encode(KEY, &ScalarColumns::default(), &counts);
            assert_eq!(check_size(&bytes).is_ok(), accepted);
            assert_eq!(decode(&bytes).is_ok(), accepted);
            same(&decode_stored(&bytes).unwrap(), &ScalarColumns::default(), &counts);
        }
        let (bytes, _) = encode(KEY, &ScalarColumns::default(), &series(MAX_POINTS + 1, 1));
        assert!(matches!((check_size(&bytes), decode(&bytes)), (Err(Error::TooLarge(_)), Err(Error::TooLarge(_)))));
        assert_eq!(decode_stored(&bytes).unwrap().counts.series[0].steps.len(), MAX_POINTS + 1);
        // A header that promises more points than its bytes can hold is refused before allocating.
        let mut liar = encode(KEY, &ScalarColumns::default(), &series(2, 1)).0;
        for at in [28, HEADER_LEN + 4] {
            liar[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        }
        assert!(matches!(decode_stored(&seal(liar).0), Err(Error::TooLarge(_))));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_bodies_decode_within_bounds() {
        let c = wide(100, |m| f64::from(m) * 0.1);
        let (plain, _) = encode(KEY, &c, &FixedCountsBatch::default());
        let pack = |body: &[u8]| {
            let mut z = plain[..HEADER_LEN].to_vec();
            z[7] = FLAG_ZSTD;
            z.extend(zstd::bulk::compress(body, 1).unwrap());
            seal(z).0
        };
        same(&decode(&pack(&plain[HEADER_LEN..])).unwrap(), &c, &FixedCountsBatch::default());
        let bomb = pack(&vec![0; MAX_BODY + 1]);
        assert!(matches!(decode(&bomb), Err(Error::TooLarge(_))));
    }
}
