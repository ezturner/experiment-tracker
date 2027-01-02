//! Fixed-width count vectors (MoE routing, histograms): Parquet rows plus cumulative `u64` sums.

use super::{
    io::SegmentIo,
    rows::Cell,
    segment::{self, Opened, Segment, extend_i64},
    sidecar::{Blocks, Builder, Index, Series},
    write::{ParquetOut, Written},
};
use crate::{
    io_err,
    wire::{Get, crc32c},
};
use arrow_array::{ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, cast::AsArray, types::Int32Type};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::{
    arrow::arrow_reader::ArrowReaderMetadata,
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::KeyValue,
        properties::{EnabledStatistics, WriterProperties},
    },
    schema::types::ColumnPath,
};
use rayon::prelude::*;
use std::{ops::Range, path::Path, sync::Arc};
use trk_core::{Clock, Error, NULL, Result, bucket::floor_to};

const ROW_GROUP: usize = 4096;
const PAGE: usize = 64;
/// Sum blocks start at 256 steps and widen until each covers about this many samples, so sparse
/// logging does not pay for sums that save nothing.
const MIN_PER_BLOCK: i64 = 64;
const WINDOW_BYTES: usize = 256 << 20;

/// One count vector.
#[derive(Clone, Debug, PartialEq)]
pub struct CountRow {
    pub at: i64,
    pub time_ms: i64,
    pub seq: i64,
    pub rev: i64,
    pub schema_id: u32,
    pub placement_id: u32,
    pub width: u32,
    /// Little-endian `u32` or `u64` per slot; the length says which.
    pub data: Bytes,
}

impl CountRow {
    /// Adds this row to a sum of the same width.
    pub fn add_to(&self, sum: &mut [u64]) -> Result<()> {
        let n = self.width as usize;
        if sum.len() < n || (self.data.len() != n * 4 && self.data.len() != n * 8) {
            return Err(Error::Corrupt("count vector has the wrong width".into()));
        }
        if self.data.len() == n * 4 {
            for (s, v) in sum.iter_mut().zip(self.data.as_chunks::<4>().0) {
                *s = s.wrapping_add(u64::from(u32::from_le_bytes(*v)));
            }
        } else {
            for (s, v) in sum.iter_mut().zip(self.data.as_chunks::<8>().0) {
                *s = s.wrapping_add(u64::from_le_bytes(*v));
            }
        }
        Ok(())
    }
    pub fn weight(&self) -> usize {
        size_of::<Self>() + self.data.len()
    }
}

/// Orders by `(at, seq)` and keeps the winner of each step.
pub fn keep_winners(rows: &mut Vec<CountRow>) {
    rows.sort_by_key(|r| (r.at, r.seq));
    let mut i = 0;
    let next: Vec<i64> = rows.iter().skip(1).map(|r| r.at).chain([i64::MIN]).collect();
    rows.retain(|r| {
        i += 1;
        next[i - 1] != r.at
    });
}

pub trait CountSource: Sync {
    /// `(metric, writer, approximate bytes)` in `(metric, writer)` order.
    fn specs(&self) -> &[(i32, i32, usize)];
    /// Rows sorted by `(at, seq)`, one list per series of the range.
    fn load(&self, range: Range<usize>) -> Result<Vec<Vec<CountRow>>>;
}

fn schema() -> Arc<Schema> {
    let int = |name: &str, ty: DataType| Field::new(name, ty, false);
    Arc::new(Schema::new(vec![
        int("metric", DataType::Int32),
        int("writer", DataType::Int32),
        int("step", DataType::Int64),
        Field::new("time_ms", DataType::Int64, true),
        int("seq", DataType::Int64),
        int("revision", DataType::Int64),
        int("schema_id", DataType::Int32),
        int("placement_id", DataType::Int32),
        int("width", DataType::Int32),
        int("counts", DataType::Binary),
    ]))
}

fn properties() -> Result<WriterProperties> {
    let zstd = ZstdLevel::try_new(1).map_err(io_err("configure zstd"))?;
    let mut p = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("counts"), EnabledStatistics::None)
        .set_max_row_group_row_count(Some(ROW_GROUP))
        .set_data_page_row_count_limit(PAGE)
        .set_write_batch_size(PAGE)
        .set_created_by("trk".into())
        .set_key_value_metadata(Some(vec![KeyValue::new("trk.format".into(), "parquet_v1".to_owned())]));
    for name in ["metric", "writer", "step", "time_ms", "seq", "revision", "schema_id", "placement_id", "width"] {
        p = p.set_column_encoding(ColumnPath::from(name), Encoding::DELTA_BINARY_PACKED);
    }
    Ok(p.build())
}

/// Index entry and sums of one series.
struct Digest {
    series: Series,
    /// Blocks with offsets relative to the bytes next to them.
    blocks: Vec<Blocks>,
    sums: Vec<u8>,
}

fn digest(metric: i32, writer: i32, rows: &[CountRow]) -> Result<Digest> {
    let at: Vec<i64> = rows.iter().map(|r| r.at).collect();
    let superseded = at.windows(2).any(|w| w[0] == w[1]);
    let d = at.get(1).map_or(1, |b| b - at[0]);
    let stride = if d > 0 && at.windows(2).all(|w| w[1] - w[0] == d) { d } else { 0 };
    let winners: Vec<&CountRow> =
        (0..rows.len()).filter(|i| rows.get(i + 1).is_none_or(|n| n.at != rows[*i].at)).map(|i| &rows[i]).collect();
    let mut total = Cell::EMPTY;
    total.count = winners.len() as i64;
    let (first, last) = (at.first().copied().unwrap_or(0), at.last().copied().unwrap_or(0));
    let mut out = Digest {
        series: Series {
            metric,
            writer,
            start: 0,
            rows: rows.len() as u64,
            first,
            last,
            stride,
            rev_max: rows.iter().map(|r| r.rev).max().unwrap_or(0),
            superseded,
            total,
        },
        blocks: vec![],
        sums: vec![],
    };
    let key = |r: &CountRow| (r.schema_id, r.placement_id, r.width);
    for run in winners.chunk_by(|a, b| key(a) == key(b)) {
        let (Some(a), Some(b)) = (run.first(), run.last()) else { continue };
        let mut block = 256;
        while (b.at - a.at) / block * MIN_PER_BLOCK > run.len() as i64 {
            block *= 2;
        }
        let from = floor_to(a.at, block) + block;
        let mut sum = vec![0u64; a.width as usize];
        let offset = out.sums.len() as u64;
        let mut entry = |sum: &[u64], n: u64| {
            let start = out.sums.len();
            sum.iter().chain([&n]).for_each(|v| out.sums.extend_from_slice(&v.to_le_bytes()));
            let crc = crc32c(0, &out.sums[start..]);
            out.sums.extend_from_slice(&crc.to_le_bytes());
        };
        let (mut next, mut boundaries, mut n) = (from, 0, 0);
        for r in run {
            while r.at >= next {
                entry(&sum, n);
                (next, boundaries) = (next + block, boundaries + 1);
            }
            r.add_to(&mut sum)?;
            n += 1;
        }
        entry(&sum, n);
        out.blocks.push(Blocks {
            series: 0,
            placement_id: a.placement_id,
            width: a.width,
            first: a.at,
            last: b.at,
            block,
            from,
            boundaries,
            offset,
        });
    }
    Ok(out)
}

fn columns(rows: &[(i32, i32, &CountRow)]) -> Vec<ArrayRef> {
    let i32s = |f: &dyn Fn(&(i32, i32, &CountRow)) -> i32| -> ArrayRef {
        Arc::new(Int32Array::from_iter_values(rows.iter().map(f)))
    };
    let i64s = |f: &dyn Fn(&CountRow) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| f(r.2))))
    };
    vec![
        i32s(&|r| r.0),
        i32s(&|r| r.1),
        i64s(&|r| r.at),
        Arc::new(rows.iter().map(|r| (r.2.time_ms != NULL).then_some(r.2.time_ms)).collect::<Int64Array>()),
        i64s(&|r| r.seq),
        i64s(&|r| r.rev),
        i32s(&|r| r.2.schema_id as i32),
        i32s(&|r| r.2.placement_id as i32),
        i32s(&|r| r.2.width as i32),
        Arc::new(BinaryArray::from_iter_values(rows.iter().map(|r| &r.2.data[..]))),
    ]
}

pub fn write_counts(path: &Path, source: &dyn CountSource, compact: bool) -> Result<Written> {
    let mut out = ParquetOut::create(path, schema(), properties()?)?;
    let mut w = Written { rev_lo: i64::MAX, rev_hi: i64::MIN, ..Written::default() };
    let (mut side, mut index) = (Builder::default(), Index::default());
    let specs = source.specs();
    let mut next = 0;
    while next < specs.len() {
        let (from, mut budget) = (next, WINDOW_BYTES);
        while next < specs.len() && (next == from || specs[next].2 <= budget) {
            budget = budget.saturating_sub(specs[next].2);
            next += 1;
        }
        let loaded: Vec<(i32, i32, Vec<CountRow>, Digest)> = specs[from..next]
            .par_iter()
            .zip(source.load(from..next)?)
            .map(|((metric, writer, _), mut rows)| {
                if compact {
                    keep_winners(&mut rows);
                }
                let d = digest(*metric, *writer, &rows)?;
                Ok((*metric, *writer, rows, d))
            })
            .collect::<Result<_>>()?;
        for (_, _, rows, d) in &loaded {
            let (Some(a), Some(b)) = (rows.first(), rows.last()) else { continue };
            w.rev_lo = rows.iter().map(|r| r.rev).fold(w.rev_lo, i64::min);
            w.rev_hi = w.rev_hi.max(d.series.rev_max);
            let s = w.steps.get_or_insert([a.at, b.at]);
            *s = [s[0].min(a.at), s[1].max(b.at)];
            add(&mut side, &mut index, d);
        }
        let rows: Vec<(i32, i32, &CountRow)> =
            loaded.iter().flat_map(|(m, wr, rows, _)| rows.iter().map(|r| (*m, *wr, r))).collect();
        let groups: Vec<&[(i32, i32, &CountRow)]> = rows.chunks(ROW_GROUP).collect();
        out.append(groups.len(), |g| Ok(columns(groups[g])))?;
    }
    w.rows = index.rows();
    (w.bytes, w.crc32c) = out.finish()?;
    w.sidecar = Some(side.finish(&index, w.bytes)?);
    Ok(w)
}

fn add(side: &mut Builder, index: &mut Index, d: &Digest) {
    let at = side.out.len() as u64;
    side.out.extend_from_slice(&d.sums);
    let series = index.series.len() as u32;
    index.blocks.extend(d.blocks.iter().map(|b| Blocks { series, offset: at + b.offset, ..b.clone() }));
    index.push(Clock::Step, Series { start: index.rows(), ..d.series.clone() });
}

fn decode(batches: &[RecordBatch]) -> Result<Vec<(i32, i32, CountRow)>> {
    let bad = || Error::Corrupt("count segment has an unexpected schema".into());
    let mut out = vec![];
    for b in batches {
        let c = b.columns();
        if c.len() != 10 {
            return Err(bad());
        }
        let small = |i: usize| c[i].as_primitive_opt::<Int32Type>().map(|c| c.values()).ok_or_else(bad);
        let long = |i: usize| {
            let mut v = Vec::with_capacity(b.num_rows());
            extend_i64(&mut v, &c[i]).map(|()| v)
        };
        let (metric, writer, schema, placement, width) = (small(0)?, small(1)?, small(6)?, small(7)?, small(8)?);
        let (at, time, seq, rev) = (long(2)?, long(3)?, long(4)?, long(5)?);
        let data = c[9].as_binary_opt::<i32>().ok_or_else(bad)?;
        // Share the decoded buffer between rows instead of copying each vector.
        let values = Bytes::from_owner(data.values().clone());
        for i in 0..b.num_rows() {
            let (from, to) = (data.value_offsets()[i] as usize, data.value_offsets()[i + 1] as usize);
            let row = CountRow {
                at: at[i],
                time_ms: time[i],
                seq: seq[i],
                rev: rev[i],
                schema_id: schema[i] as u32,
                placement_id: placement[i] as u32,
                width: width[i] as u32,
                data: values.slice(from..to),
            };
            out.push((metric[i], writer[i], row));
        }
    }
    Ok(out)
}

/// Reads row ranges (any order, may overlap) and returns the rows of each.
pub fn read(seg: &Segment, o: &Opened, ranges: &[Range<u64>]) -> Result<Vec<Vec<CountRow>>> {
    let mut sorted: Vec<Range<u64>> = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
    sorted.sort_unstable_by_key(|r| r.start);
    let mut spans: Vec<Range<u64>> = vec![];
    for r in sorted {
        match spans.last_mut() {
            Some(l) if r.start <= l.end => l.end = l.end.max(r.end),
            _ => spans.push(r),
        }
    }
    if spans.is_empty() {
        return Ok(vec![vec![]; ranges.len()]);
    }
    let rows = decode(&seg.batches(o, spans.clone(), |_| true)?)?;
    let mut starts = vec![];
    let mut at = 0;
    for s in &spans {
        starts.push(at);
        at += (s.end - s.start) as usize;
    }
    let pick = |r: &Range<u64>| {
        if r.is_empty() {
            return vec![];
        }
        let i = spans.partition_point(|s| s.start <= r.start) - 1;
        let from = starts[i] + (r.start - spans[i].start) as usize;
        rows[from..from + (r.end - r.start) as usize].iter().map(|r| r.2.clone()).collect()
    };
    Ok(ranges.iter().map(pick).collect())
}

/// One stored sum: totals per slot and the number of samples in them.
pub fn read_sums(seg: &Segment, o: &Opened, wanted: &[(&Blocks, u32)]) -> Result<Vec<(Vec<u64>, u64)>> {
    let place = |(b, i): &(&Blocks, u32)| {
        let at = b.offset + u64::from(*i) * b.entry();
        at..at + b.entry()
    };
    let blobs = seg.body(o, &wanted.iter().map(place).collect::<Vec<_>>())?;
    let parse = |blob: &Bytes| {
        let mut g = Get(blob);
        let body = g.take(blob.len().saturating_sub(4))?;
        if g.u32()? != crc32c(0, body) {
            return Err(Error::Corrupt("a routing sum is damaged".into()));
        }
        let mut sums: Vec<u64> = body.as_chunks::<8>().0.iter().map(|v| u64::from_le_bytes(*v)).collect();
        let n = sums.pop().ok_or_else(|| Error::Corrupt("a routing sum is empty".into()))?;
        Ok((sums, n))
    };
    blobs.iter().map(parse).collect()
}

pub(super) fn rebuild(io: &dyn SegmentIo, path: &str, meta: &ArrowReaderMetadata, size: u64) -> Result<(Index, Bytes)> {
    let n = meta.metadata().file_metadata().num_rows() as u64;
    let rows = decode(&segment::read_rows(io, path, meta, size, &[0..n], |_| true)?)?;
    let (mut side, mut index) = (Builder::default(), Index::default());
    for run in rows.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1)) {
        let own: Vec<CountRow> = run.iter().map(|r| r.2.clone()).collect();
        add(&mut side, &mut index, &digest(run[0].0, run[0].1, &own)?);
    }
    Ok((index, side.out.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_grow_with_the_samples_and_not_with_the_gap_between_them() {
        let data = Bytes::from_static(&[1, 0, 0, 0]);
        let row = |at| {
            let data = data.clone();
            CountRow { at, time_ms: NULL, seq: 1, rev: 1, schema_id: 1, placement_id: 0, width: 1, data }
        };
        for far in [1 << 20, 1 << 40, (1 << 60) - 1] {
            let d = digest(1, 1, &[row(0), row(far)]).unwrap();
            assert!(d.sums.len() < 1024, "{} bytes for a gap of {far}", d.sums.len());
        }
    }
}
