//! `.trkp`: the disposable companion of a Parquet segment.
//!
//! It holds the series index (which rows belong to which series, with totals) and the pyramid.
//! Everything in it follows from the Parquet file, so a missing, damaged or outdated sidecar is
//! rebuilt in memory rather than treated as data loss.
//!
//! ```text
//! chunk*            zstd(columnar cells), addressed from the index
//! index             zstd(metrics, series, chunk directory, routing blocks)
//! index_offset:u64  index_len:u64  parquet_len:u64  crc32c(index):u32  version:u32  "TRKP"
//! ```

use super::rows::Cell;
use crate::wire::{Get, Put, crc32c};
use bytes::Bytes;
use std::ops::Range;
use trk_core::{Clock, Error, Result};

pub const FOOTER: u64 = 32;
const MAGIC: [u8; 4] = *b"TRKP";
const VERSION: u32 = 1;

/// One series inside a segment: a run of consecutive rows sorted by `(at, seq)`.
#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub metric: i32,
    pub writer: i32,
    pub start: u64,
    pub rows: u64,
    pub first: i64,
    pub last: i64,
    /// Constant distance between samples, or 0. With it, a step converts straight to a row.
    pub stride: i64,
    pub rev_max: i64,
    /// Some step appears more than once.
    pub superseded: bool,
    /// Aggregate of the winning samples.
    pub total: Cell,
}

impl Series {
    pub fn row_range(&self) -> Range<u64> {
        self.start..self.start + self.rows
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Chunk {
    /// `bucket / (width × buckets per chunk)`.
    pub no: i64,
    pub offset: u64,
    pub len: u64,
    pub crc: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Level {
    pub width: i64,
    pub band: bool,
    pub chunks: Vec<Chunk>,
}

impl Level {
    /// Chunks with buckets in `lo..hi`. Samples may lie very far apart, so only these may be walked,
    /// never the numbers between them.
    pub fn within(&self, lo: i64, hi: i64) -> &[Chunk] {
        let span = chunk_span(self.width, self.band);
        let from = self.chunks.partition_point(|c| c.no < lo.div_euclid(span));
        let to = self.chunks.partition_point(|c| c.no <= (hi - 1).div_euclid(span));
        &self.chunks[from..to.max(from)]
    }
}

/// Buckets per chunk. Band chunks hold one value per bucket, writer chunks one per rank.
pub fn chunk_span(width: i64, band: bool) -> i64 {
    width.saturating_mul(if band { 8192 } else { 1024 })
}

/// Cumulative routing counts at aligned step boundaries, for one stretch of constant placement.
#[derive(Clone, Debug, PartialEq)]
pub struct Blocks {
    /// Ordinal of the series in [`Index::series`].
    pub series: u32,
    pub placement_id: u32,
    pub width: u32,
    pub first: i64,
    pub last: i64,
    /// Steps per block: 256 × 2^k.
    pub block: i64,
    /// Sum `i` covers every winning sample of the stretch before step `from + i × block`. One more
    /// sum after those covers the whole stretch.
    pub from: i64,
    pub boundaries: u32,
    pub offset: u64,
}

impl Blocks {
    /// Bytes per sum: one `u64` per expert, the number of samples, and a CRC32C.
    pub fn entry(&self) -> u64 {
        (u64::from(self.width) + 1) * 8 + 4
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Metric {
    pub id: i32,
    pub clock: Clock,
    pub series: Range<u32>,
    pub first: i64,
    pub last: i64,
    pub rev_max: i64,
    pub levels: Vec<Level>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Index {
    /// Ordered by metric id.
    pub metrics: Vec<Metric>,
    /// Ordered by `(metric, writer)`.
    pub series: Vec<Series>,
    pub blocks: Vec<Blocks>,
}

impl Index {
    pub fn metric(&self, id: i32) -> Option<&Metric> {
        self.metrics.binary_search_by_key(&id, |m| m.id).ok().map(|i| &self.metrics[i])
    }
    pub fn series_of(&self, m: &Metric) -> &[Series] {
        &self.series[m.series.start as usize..m.series.end as usize]
    }
    pub fn rows(&self) -> u64 {
        self.series.last().map_or(0, |s| s.start + s.rows)
    }

    /// Adds a series and folds it into its metric's extent.
    pub fn push(&mut self, clock: Clock, s: Series) {
        let n = self.series.len() as u32;
        match self.metrics.last_mut() {
            Some(m) if m.id == s.metric => {
                m.series.end = n + 1;
                (m.first, m.last, m.rev_max) = (m.first.min(s.first), m.last.max(s.last), m.rev_max.max(s.rev_max));
            }
            _ => self.metrics.push(Metric {
                id: s.metric,
                clock,
                series: n..n + 1,
                first: s.first,
                last: s.last,
                rev_max: s.rev_max,
                levels: vec![],
            }),
        }
        self.series.push(s);
    }

    fn encode(&self) -> Vec<u8> {
        let mut p = Put::default();
        p.u32(self.metrics.len() as u32);
        for m in &self.metrics {
            p.i32(m.id);
            p.u8(u8::from(m.clock == Clock::WallTime));
            p.u32(m.series.len() as u32);
            p.u8(m.levels.len() as u8);
            for l in &m.levels {
                p.u8(l.width.trailing_zeros() as u8);
                p.u8(u8::from(l.band));
                p.u32(l.chunks.len() as u32);
                for c in &l.chunks {
                    p.i64(c.no);
                    p.u64(c.offset);
                    p.u64(c.len);
                    p.u32(c.crc);
                }
            }
        }
        p.u32(self.series.len() as u32);
        for s in &self.series {
            p.i32(s.metric);
            p.i32(s.writer);
            p.u64(s.rows);
            p.i64(s.first);
            p.i64(s.last);
            p.i64(s.stride);
            p.i64(s.rev_max);
            p.u8(u8::from(s.superseded));
            let t = &s.total;
            [t.min, t.max, t.last].iter().for_each(|v| p.f64(*v));
            [t.max_at, t.last_at, t.last_seq, t.count, t.nan].iter().for_each(|v| p.i64(*v));
        }
        p.u32(self.blocks.len() as u32);
        for b in &self.blocks {
            [b.series, b.placement_id, b.width, b.boundaries].iter().for_each(|v| p.u32(*v));
            [b.first, b.last, b.block, b.from].iter().for_each(|v| p.i64(*v));
            p.u64(b.offset);
        }
        p.0
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let mut g = Get(data);
        let mut heads = vec![];
        for _ in 0..g.count(10)? {
            let (id, clock) = (g.i32()?, if g.u8()? == 1 { Clock::WallTime } else { Clock::Step });
            let n = g.u32()?;
            let mut levels = vec![];
            for _ in 0..g.u8()? {
                let shift = g.u8()?;
                if shift > 62 {
                    return Err(Error::Corrupt("pyramid level is out of range".into()));
                }
                let band = g.u8()? == 1;
                let mut chunks = Vec::with_capacity(g.count(28)?);
                for _ in 0..chunks.capacity() {
                    chunks.push(Chunk { no: g.i64()?, offset: g.u64()?, len: g.u64()?, crc: g.u32()? });
                }
                levels.push(Level { width: 1 << shift, band, chunks });
            }
            heads.push((id, clock, n, levels));
        }
        let mut out = Self::default();
        let mut start = 0;
        let mut series = vec![];
        for _ in 0..g.count(113)? {
            let (metric, writer, rows) = (g.i32()?, g.i32()?, g.u64()?);
            let (first, last, stride, rev_max) = (g.i64()?, g.i64()?, g.i64()?, g.i64()?);
            let superseded = g.u8()? == 1;
            let (min, max, last_value) = (g.f64()?, g.f64()?, g.f64()?);
            let total = Cell {
                min,
                max,
                last: last_value,
                max_at: g.i64()?,
                last_at: g.i64()?,
                last_seq: g.i64()?,
                count: g.i64()?,
                nan: g.i64()?,
            };
            series.push(Series { metric, writer, start, rows, first, last, stride, rev_max, superseded, total });
            start += rows;
        }
        let mut series = series.into_iter();
        for (id, clock, n, levels) in heads {
            for _ in 0..n {
                match series.next() {
                    Some(s) if s.metric == id => out.push(clock, s),
                    _ => return Err(Error::Corrupt("series do not match their metrics".into())),
                }
            }
            match out.metrics.last_mut() {
                Some(m) if m.id == id => m.levels = levels,
                _ => return Err(Error::Corrupt("a metric without series".into())),
            }
        }
        for _ in 0..g.count(56)? {
            let [series, placement_id, width, boundaries] = [g.u32()?, g.u32()?, g.u32()?, g.u32()?];
            let [first, last, block, from] = [g.i64()?, g.i64()?, g.i64()?, g.i64()?];
            let offset = g.u64()?;
            if series as usize >= out.series.len() || block <= 0 || block.count_ones() != 1 {
                return Err(Error::Corrupt("routing block is out of range".into()));
            }
            out.blocks.push(Blocks { series, placement_id, width, first, last, block, from, boundaries, offset });
        }
        Ok(out)
    }
}

/// Where a chunk's bytes come from.
#[derive(Clone)]
pub enum Body {
    File(String),
    Memory(Bytes),
}

/// Appends chunks, then the index.
#[derive(Default)]
pub struct Builder {
    pub out: Vec<u8>,
}

impl Builder {
    /// Returns `(offset, len, crc)`.
    pub fn chunk(&mut self, data: &[u8]) -> (u64, u64, u32) {
        let at = self.out.len() as u64;
        self.out.extend_from_slice(data);
        (at, data.len() as u64, crc32c(0, data))
    }

    pub fn finish(mut self, index: &Index, parquet_len: u64) -> Result<Vec<u8>> {
        let blob = compress(&index.encode())?;
        let mut p = Put(std::mem::take(&mut self.out));
        let at = p.0.len() as u64;
        p.bytes(&blob);
        p.u64(at);
        p.u64(blob.len() as u64);
        p.u64(parquet_len);
        p.u32(crc32c(0, &blob));
        // 4 bytes for both keeps the footer at 32.
        p.bytes(&[MAGIC[0], MAGIC[1], MAGIC[2], VERSION as u8]);
        Ok(p.0)
    }
}

pub fn compress(data: &[u8]) -> Result<Vec<u8>> {
    let mut out = zstd::bulk::compress(data, 1).map_err(crate::io_err("compress"))?;
    out.splice(0..0, (data.len() as u32).to_le_bytes());
    Ok(out)
}

pub fn decompress(data: &[u8]) -> Result<Vec<u8>> {
    let mut g = Get(data);
    let len = g.u32()? as usize;
    // zstd cannot expand past about 2^15 on data we write; refuse sizes a damaged header invents.
    if len > (1 << 30) {
        return Err(Error::Corrupt("compressed block is too large".into()));
    }
    let out = zstd::bulk::decompress(g.0, len).map_err(|_| Error::Corrupt("compressed block is damaged".into()))?;
    if out.len() != len {
        return Err(Error::Corrupt("compressed block has the wrong size".into()));
    }
    Ok(out)
}

/// Footer fields: `(index offset, index length, crc)`.
pub fn footer(data: &[u8], parquet_len: u64) -> Result<(u64, u64, u32)> {
    let mut g = Get(data);
    let (at, len, parquet, crc) = (g.u64()?, g.u64()?, g.u64()?, g.u32()?);
    if g.array::<4>()? != [MAGIC[0], MAGIC[1], MAGIC[2], VERSION as u8] {
        return Err(Error::Corrupt("sidecar has another version".into()));
    }
    if parquet != parquet_len {
        return Err(Error::Corrupt("sidecar belongs to another segment".into()));
    }
    Ok((at, len, crc))
}

pub fn index(blob: &[u8], crc: u32) -> Result<Index> {
    if crc32c(0, blob) != crc {
        return Err(Error::Corrupt("sidecar index is damaged".into()));
    }
    Index::decode(&decompress(blob)?)
}

// ------------------------------------------------------------------------------------- tiles

/// Decoded cells of one metric, level and stretch of buckets.
#[derive(Debug, Default, PartialEq)]
pub struct Tiles {
    /// `(series ordinal, cells)`, ordered by ordinal. A band chunk has the single ordinal `u32::MAX`.
    pub series: Vec<(u32, Range<u32>)>,
    pub cells: Vec<(i64, Cell)>,
    /// Band chunks only: lower median of the writers' last values, and the writer of `max`.
    pub band: Vec<(f64, i32)>,
}

impl Tiles {
    pub fn cells_of(&self, ordinal: u32) -> &[(i64, Cell)] {
        match self.series.binary_search_by_key(&ordinal, |s| s.0) {
            Ok(i) => &self.cells[self.series[i].1.start as usize..self.series[i].1.end as usize],
            Err(_) => &[],
        }
    }
    pub fn weight(&self) -> usize {
        self.series.len() * 12 + self.cells.len() * size_of::<(i64, Cell)>() + self.band.len() * 16 + 64
    }

    /// Byte planes of fixed-width columns, then zstd: neighbouring cells share their high bytes.
    pub fn encode(&self, width: i64) -> Result<Vec<u8>> {
        let mut p = Put::default();
        let single = self.cells.iter().all(|(_, c)| [c.min, c.max, c.last].into_iter().all(trk_core::float::fits_f32))
            && self.band.iter().all(|(m, _)| trk_core::float::fits_f32(*m));
        // Offsets inside a bucket, and therefore counts, fit 32 bits up to this width.
        let narrow = width <= 1 << 32;
        let origin = self.cells.iter().map(|(b, _)| *b).min().unwrap_or(0);
        p.u8(u8::from(single) | u8::from(narrow) << 1 | u8::from(!self.band.is_empty()) << 2);
        p.i64(origin);
        p.u32(self.series.len() as u32);
        p.u32(self.cells.len() as u32);
        for (ordinal, r) in &self.series {
            p.u32(*ordinal);
            p.u32(r.len() as u32);
        }
        let cells = || self.cells.iter().map(|(_, c)| c);
        planes(&mut p, self.cells.iter().map(|(b, _)| ((b - origin) / width) as u32), u32::to_le_bytes);
        for f in [|c: &Cell| c.min, |c: &Cell| c.max, |c: &Cell| c.last] {
            floats(&mut p, single, cells().map(f));
        }
        planes(&mut p, cells().map(|c| c.last_seq), i64::to_le_bytes);
        let ints: [Box<dyn Fn(&(i64, Cell)) -> i64>; 4] = [
            // An all-NaN bucket has no maximum: one past the bucket says so.
            Box::new(move |(b, c)| if c.count == c.nan { width } else { c.max_at - b }),
            Box::new(|(b, c)| c.last_at - b),
            Box::new(|(_, c)| c.count),
            Box::new(|(_, c)| c.nan),
        ];
        for f in ints {
            if narrow {
                // `width` itself may be 2^32, which wraps to 0; keep it apart by saturating.
                planes(&mut p, self.cells.iter().map(|x| f(x).min(i64::from(u32::MAX)) as u32), u32::to_le_bytes);
            } else {
                planes(&mut p, self.cells.iter().map(f), i64::to_le_bytes);
            }
        }
        if !self.band.is_empty() {
            floats(&mut p, single, self.band.iter().map(|b| b.0));
            planes(&mut p, self.band.iter().map(|b| b.1), i32::to_le_bytes);
        }
        compress(&p.0)
    }

    pub fn decode(data: &[u8], width: i64) -> Result<Self> {
        let data = decompress(data)?;
        let mut g = Get(&data);
        let flags = g.u8()?;
        let (single, narrow, band) = (flags & 1 != 0, flags & 2 != 0, flags & 4 != 0);
        let origin = g.i64()?;
        let n_series = g.count(8)?;
        let n = g.u32()? as usize;
        let mut series = Vec::with_capacity(n_series);
        let mut at = 0u32;
        for _ in 0..n_series {
            let (ordinal, len) = (g.u32()?, g.u32()?);
            let end = at.checked_add(len).filter(|e| *e as usize <= n);
            let end = end.ok_or_else(|| Error::Corrupt("tile chunk is inconsistent".into()))?;
            series.push((ordinal, at..end));
            at = end;
        }
        let buckets = unplane(&mut g, n, u32::from_le_bytes)?;
        let (min, max, last) = (unfloat(&mut g, n, single)?, unfloat(&mut g, n, single)?, unfloat(&mut g, n, single)?);
        let seq = unplane(&mut g, n, i64::from_le_bytes)?;
        let mut int = || -> Result<Vec<i64>> {
            Ok(if narrow {
                unplane(&mut g, n, u32::from_le_bytes)?.into_iter().map(i64::from).collect()
            } else {
                unplane(&mut g, n, i64::from_le_bytes)?
            })
        };
        let (max_at, last_at, count, nan) = (int()?, int()?, int()?, int()?);
        let cells = (0..n).map(|i| {
            let b = origin + i64::from(buckets[i]) * width;
            let max_at = if count[i] == nan[i] { -1 } else { b + max_at[i] };
            let cell = Cell {
                min: min[i],
                max: max[i],
                last: last[i],
                max_at,
                last_at: b + last_at[i],
                last_seq: seq[i],
                count: count[i],
                nan: nan[i],
            };
            (b, cell)
        });
        let cells = cells.collect();
        let band = if band {
            let median = unfloat(&mut g, n, single)?;
            median.into_iter().zip(unplane(&mut g, n, i32::from_le_bytes)?).collect()
        } else {
            vec![]
        };
        Ok(Self { series, cells, band })
    }
}

fn planes<T: Copy, const N: usize>(p: &mut Put, values: impl ExactSizeIterator<Item = T>, bytes: fn(T) -> [u8; N]) {
    let n = values.len();
    let at = p.0.len();
    p.0.resize(at + n * N, 0);
    let out = &mut p.0[at..];
    for (i, v) in values.enumerate() {
        for (k, b) in bytes(v).into_iter().enumerate() {
            out[k * n + i] = b;
        }
    }
}

fn unplane<T, const N: usize>(g: &mut Get<'_>, n: usize, value: fn([u8; N]) -> T) -> Result<Vec<T>> {
    let data = g.take(n.saturating_mul(N))?;
    Ok((0..n).map(|i| value(std::array::from_fn(|k| data[k * n + i]))).collect())
}

fn floats(p: &mut Put, single: bool, values: impl ExactSizeIterator<Item = f64>) {
    if single {
        planes(p, values.map(|v| v as f32), f32::to_le_bytes);
    } else {
        planes(p, values, f64::to_le_bytes);
    }
}

fn unfloat(g: &mut Get<'_>, n: usize, single: bool) -> Result<Vec<f64>> {
    Ok(if single {
        unplane(g, n, f32::from_le_bytes)?.into_iter().map(f64::from).collect()
    } else {
        unplane(g, n, f64::from_le_bytes)?
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::rows::push_rows;

    fn cells(width: i64, scale: f64) -> Vec<(i64, Cell)> {
        let at: Vec<i64> = (0..4096).map(|i| i * 3 - 5000).collect();
        let val: Vec<f64> =
            at.iter().map(|a| if *a % 500 < 40 { f64::NAN } else { (*a % 97) as f64 * scale }).collect();
        let seq: Vec<i64> = (0..4096).collect();
        let mut out = vec![];
        push_rows(&mut out, &at, &seq, &val, width);
        out
    }

    fn same(a: &Tiles, b: &Tiles) {
        // NaN != NaN, so compare the printed form.
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
    }

    #[test]
    fn tiles_round_trip_in_both_precisions_and_widths() {
        for (width, scale) in [(16, 0.5), (16, 0.1), (1 << 34, 0.5)] {
            let cells = cells(width, scale);
            let n = cells.len() as u32;
            let mut t = Tiles { series: vec![(3, 0..n / 2), (9, n / 2..n)], cells, band: vec![] };
            same(&Tiles::decode(&t.encode(width).unwrap(), width).unwrap(), &t);
            t.band = (0..n).map(|i| (f64::from(i) * scale, i as i32)).collect();
            same(&Tiles::decode(&t.encode(width).unwrap(), width).unwrap(), &t);
            assert!(t.cells_of(4).is_empty());
            assert_eq!(t.cells_of(9).len() as u32, n - n / 2);
        }
    }

    #[test]
    fn damage_is_reported_not_trusted() {
        let mut index = Index::default();
        let total = cells(1 << 40, 1.0)[0].1;
        for writer in [1, 2] {
            index.push(
                Clock::Step,
                Series {
                    metric: 7,
                    writer,
                    start: index.rows(),
                    rows: 10,
                    first: 0,
                    last: 9,
                    stride: 1,
                    rev_max: 4,
                    superseded: false,
                    total,
                },
            );
        }
        index.metrics[0].levels =
            vec![Level { width: 16, band: true, chunks: vec![Chunk { no: 0, offset: 0, len: 3, crc: 1 }] }];
        let file = Builder { out: vec![1, 2, 3] }.finish(&index, 99).unwrap();
        let foot = &file[file.len() - FOOTER as usize..];
        let (at, len, crc) = footer(foot, 99).unwrap();
        let blob = &file[at as usize..(at + len) as usize];
        assert_eq!(format!("{:?}", super::index(blob, crc).unwrap()), format!("{index:?}"));
        assert!(footer(foot, 98).is_err(), "belongs to another parquet file");
        let mut bad = blob.to_vec();
        bad[10] ^= 1;
        assert!(super::index(&bad, crc).is_err());
        for cut in 0..blob.len() {
            let _ = decompress(&blob[..cut]);
        }
        let raw = index.encode();
        for cut in 0..raw.len() {
            assert!(Index::decode(&raw[..cut]).is_err(), "cut at {cut}");
        }
    }
}
