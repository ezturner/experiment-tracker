//! Writes scalar segments: metric-clustered Parquet plus its pyramid.
//!
//! Sealing, compaction and the seeder all stream through here. Series are loaded, encoded and
//! summarized in parallel, one bounded window at a time, so a segment can be larger than memory.

use super::{
    rows::{Cells, Rows, coarsen, push_cell, push_rows},
    sidecar::{Builder, Chunk, Index, Level, Series, Tiles, chunk_span},
};
use crate::{io_err, wire::crc32c};
use arrow_array::{ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::{
        ArrowSchemaConverter,
        arrow_writer::{ArrowRowGroupWriterFactory, compute_leaves},
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::KeyValue,
        properties::{EnabledStatistics, WriterProperties},
        writer::SerializedFileWriter,
    },
    schema::types::ColumnPath,
};
use rayon::prelude::*;
use std::{fs::File, io::BufWriter, ops::Range, path::Path, sync::Arc};
use trk_core::{
    Clock, Error, NULL, Result,
    bucket::{floor_to, lower_median},
    float::fits_f32,
};

/// Parquet footer entry listing the metrics whose rows are ordered by `time_ms` instead of `step`.
pub const WALL_TIME_KEY: &str = "trk.wall_time_metrics";
pub const ROW_GROUP: usize = 128 << 10;
pub const PAGE: usize = 4096;
/// Rows held in memory at a time while streaming.
const WINDOW: usize = 12 << 20;
/// Metrics smaller than this are read raw faster than through tiles.
const MIN_TILED: usize = 4096;
/// Coarsest tiles: 2^40 ms is 35 years.
const MAX_WIDTH: i64 = 1 << 40;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SeriesSpec {
    pub metric: i32,
    pub writer: i32,
    pub clock: Clock,
    /// Upper bound, used to size windows.
    pub rows: usize,
}

/// Series in `(metric, writer)` order. `load` returns samples sorted by `(at, seq)`, one entry per
/// series of the range.
pub trait SeriesSource: Sync {
    fn specs(&self) -> &[SeriesSpec];
    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>>;
    /// Every value fits `f32`. Checked again while writing.
    fn single(&self) -> bool;
    fn has_source_steps(&self) -> bool;
}

/// What the manifest needs to know about a finished file.
#[derive(Clone, Debug, Default)]
pub struct Written {
    pub rows: u64,
    pub bytes: u64,
    pub crc32c: u32,
    pub rev_lo: i64,
    pub rev_hi: i64,
    pub steps: Option<[i64; 2]>,
    /// Encoded sidecar, or `None` when the segment is too small to need one.
    pub sidecar: Option<Vec<u8>>,
}

pub fn schema(single: bool, source_steps: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("metric", DataType::Int32, false),
        Field::new("writer", DataType::Int32, false),
        Field::new("step", DataType::Int64, true),
        Field::new("time_ms", DataType::Int64, true),
        Field::new("seq", DataType::Int64, false),
        Field::new("revision", DataType::Int64, false),
        Field::new("value", if single { DataType::Float32 } else { DataType::Float64 }, true),
        Field::new("is_nan", DataType::Boolean, false),
    ];
    if source_steps {
        fields.push(Field::new("source_step", DataType::Int64, true));
    }
    Arc::new(Schema::new(fields))
}

pub fn properties(schema: &Schema) -> Result<WriterProperties> {
    let zstd = ZstdLevel::try_new(1).map_err(io_err("configure zstd"))?;
    let mut p = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(ROW_GROUP))
        .set_data_page_row_count_limit(PAGE)
        .set_write_batch_size(PAGE)
        .set_created_by("trk".into())
        .set_key_value_metadata(Some(vec![KeyValue::new("trk.format".into(), "parquet_v1".to_owned())]));
    for f in schema.fields() {
        let encoding = match f.data_type() {
            DataType::Int32 | DataType::Int64 => Encoding::DELTA_BINARY_PACKED,
            DataType::Float32 | DataType::Float64 => Encoding::BYTE_STREAM_SPLIT,
            _ => continue,
        };
        p = p.set_column_encoding(ColumnPath::from(f.name().as_str()), encoding);
    }
    Ok(p.build())
}

/// A stretch of one loaded series inside a row group.
struct Slice<'a> {
    metric: i32,
    writer: i32,
    clock: Clock,
    rows: &'a Rows,
    range: Range<usize>,
}

fn nullable(values: Vec<i64>) -> ArrayRef {
    let nulls =
        values.contains(&NULL).then(|| NullBuffer::new(BooleanBuffer::from_iter(values.iter().map(|v| *v != NULL))));
    Arc::new(Int64Array::new(values.into(), nulls))
}

/// Builds and encodes the columns of one row group in parallel.
fn columns(parts: &[Slice<'_>], n: usize, single: bool, source_steps: bool) -> Result<Vec<ArrayRef>> {
    let ids = |f: fn(&Slice<'_>) -> i32| -> ArrayRef {
        let mut v = Vec::with_capacity(n);
        parts.iter().for_each(|s| v.resize(v.len() + s.range.len(), f(s)));
        Arc::new(Int32Array::from(v))
    };
    let gather = |f: &dyn Fn(&Slice<'_>, &mut Vec<i64>)| {
        let mut v = Vec::with_capacity(n);
        parts.iter().for_each(|s| f(s, &mut v));
        v
    };
    let clock = |want: Clock| {
        gather(&|s, v| {
            v.extend_from_slice(&(if s.clock == want { &s.rows.at } else { &s.rows.other })[s.range.clone()])
        })
    };
    let mut value = Vec::with_capacity(n);
    parts.iter().for_each(|s| value.extend_from_slice(&s.rows.val[s.range.clone()]));
    let is_nan = BooleanBuffer::from_iter(value.iter().map(|v| v.is_nan()));
    // NaN is stored as NULL plus `is_nan`, so SQL engines never compare against it.
    let nulls = (is_nan.count_set_bits() > 0).then(|| NullBuffer::new(!&is_nan));
    let value: ArrayRef = if single {
        if !value.iter().all(|v| fits_f32(*v)) {
            return Err(Error::Corrupt("an f64 value reached an f32 segment".into()));
        }
        let v: Vec<f32> = value.iter().map(|v| if v.is_nan() { 0.0 } else { *v as f32 }).collect();
        Arc::new(Float32Array::new(v.into(), nulls))
    } else {
        value.iter_mut().filter(|v| v.is_nan()).for_each(|v| *v = 0.0);
        Arc::new(Float64Array::new(value.into(), nulls))
    };
    let mut out = vec![
        ids(|s| s.metric),
        ids(|s| s.writer),
        nullable(clock(Clock::Step)),
        nullable(clock(Clock::WallTime)),
        Arc::new(Int64Array::from(gather(&|s, v| v.extend_from_slice(&s.rows.seq[s.range.clone()])))),
        Arc::new(Int64Array::from(gather(&|s, v| v.extend_from_slice(&s.rows.rev[s.range.clone()])))),
        value,
        Arc::new(BooleanArray::new(is_nan, None)),
    ];
    if source_steps {
        out.push(nullable(gather(&|s, v| v.extend(s.range.clone().map(|i| s.rows.src(i))))));
    }
    Ok(out)
}

fn pq(e: parquet::errors::ParquetError) -> Error {
    io_err("encode a segment")(e)
}

/// Checksums a file while it is written.
struct Summed {
    file: File,
    bytes: u64,
    crc: u32,
}

impl std::io::Write for Summed {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(data)?;
        self.bytes += n as u64;
        self.crc = crc32c(self.crc, &data[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// A Parquet file whose row groups are encoded in parallel and appended in order.
pub struct ParquetOut {
    file: SerializedFileWriter<BufWriter<Summed>>,
    factory: ArrowRowGroupWriterFactory,
    schema: Arc<Schema>,
    groups: usize,
}

impl ParquetOut {
    pub fn create(path: &Path, schema: Arc<Schema>, props: WriterProperties) -> Result<Self> {
        let file = File::create(path).map_err(io_err("create segment"))?;
        let out = BufWriter::with_capacity(1 << 20, Summed { file, bytes: 0, crc: 0 });
        let parquet_schema = ArrowSchemaConverter::new().convert(&schema).map_err(pq)?;
        let file = SerializedFileWriter::new(out, parquet_schema.root_schema_ptr(), Arc::new(props)).map_err(pq)?;
        let factory = ArrowRowGroupWriterFactory::try_new(&file, schema.clone()).map_err(pq)?;
        Ok(Self { file, factory, schema, groups: 0 })
    }

    /// `build(i)` returns the columns of the `i`-th new row group.
    pub fn append(&mut self, n: usize, build: impl Fn(usize) -> Result<Vec<ArrayRef>> + Sync) -> Result<()> {
        let encoded: Vec<_> = (0..n)
            .into_par_iter()
            .map(|i| {
                let columns = build(i)?;
                let writers = self.factory.create_column_writers(self.groups + i).map_err(pq)?;
                writers
                    .into_par_iter()
                    .zip(columns)
                    .zip(self.schema.fields().par_iter())
                    .map(|((mut w, column), field)| {
                        for leaf in compute_leaves(field, &column).map_err(pq)? {
                            w.write(&leaf).map_err(pq)?;
                        }
                        w.close().map_err(pq)
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<_>>()?;
        for group in encoded {
            let mut out = self.file.next_row_group().map_err(pq)?;
            for chunk in group {
                chunk.append_to_row_group(&mut out).map_err(pq)?;
            }
            out.close().map_err(pq)?;
        }
        self.groups += n;
        Ok(())
    }

    pub fn note(&mut self, key: &str, value: String) {
        self.file.append_key_value_metadata(KeyValue::new(key.to_owned(), value));
    }

    /// Writes the footer and returns the file's size and CRC32C. Syncing is the caller's job.
    pub fn finish(self) -> Result<(u64, u32)> {
        let out = self.file.into_inner().map_err(pq)?;
        let out = out.into_inner().map_err(|e| io_err("write segment")(e.into_error()))?;
        Ok((out.bytes, out.crc))
    }
}

/// Splits items of the given sizes into consecutive groups of `size` rows, the last one shorter.
pub fn slices(sizes: impl Iterator<Item = usize>, size: usize) -> Vec<Vec<(usize, Range<usize>)>> {
    let mut out = vec![];
    let (mut group, mut room) = (vec![], size);
    for (i, n) in sizes.enumerate() {
        let mut at = 0;
        while at < n {
            let take = room.min(n - at);
            group.push((i, at..at + take));
            (at, room) = (at + take, room - take);
            if room == 0 {
                out.push(std::mem::take(&mut group));
                room = size;
            }
        }
    }
    if !group.is_empty() {
        out.push(group);
    }
    out
}

/// Index entry and finest cells of one series.
struct Digest {
    clock: Clock,
    series: Series,
    base: Cells,
    rev_min: i64,
    steps: Option<[i64; 2]>,
}

pub(super) const BASE: i64 = 16;

fn digest(spec: &SeriesSpec, rows: &Rows, tiled: bool) -> Digest {
    let superseded = rows.has_superseded();
    let winners;
    let w = if superseded {
        let mut r = rows.clone();
        r.keep_winners();
        winners = r;
        &winners
    } else {
        rows
    };
    let mut base = Cells::new();
    push_rows(&mut base, &w.at, &w.seq, &w.val, if tiled { BASE } else { 1 << 62 });
    let mut total = super::rows::Cell::EMPTY;
    base.iter().for_each(|(_, c)| total.merge(c));
    if !tiled {
        base.clear();
    }
    Digest {
        clock: spec.clock,
        series: Series {
            metric: spec.metric,
            writer: spec.writer,
            start: 0,
            rows: rows.len() as u64,
            first: rows.at.first().copied().unwrap_or(0),
            last: rows.at.last().copied().unwrap_or(0),
            stride: rows.stride(),
            rev_max: rows.rev.iter().copied().max().unwrap_or(0),
            superseded,
            total,
        },
        base,
        rev_min: rows.rev.iter().copied().min().unwrap_or(0),
        steps: rows.at.first().zip(rows.at.last()).filter(|_| spec.clock == Clock::Step).map(|(a, b)| [*a, *b]),
    }
}

/// One metric whose last writer has been read: its series and their finest cells.
struct Closed {
    metric: usize,
    first_ordinal: u32,
    writers: Vec<i32>,
    base: Vec<Cells>,
}

/// An encoded level that has no place in the sidecar yet.
struct Loose {
    width: i64,
    band: bool,
    /// Chunk number and contents.
    chunks: Vec<(i64, Vec<u8>)>,
}

impl Loose {
    fn store(self, out: &mut Builder) -> Level {
        let chunks = self.chunks.iter().map(|(no, blob)| {
            let (offset, len, crc) = out.chunk(blob);
            Chunk { no: *no, offset, len, crc }
        });
        Level { width: self.width, band: self.band, chunks: chunks.collect() }
    }
}

/// Builds the pyramid of one metric from its writers' finest cells.
///
/// Band tiles summarize all writers of this segment, so a reader may use one only where no other
/// segment touches the bucket. Medians come from the writers' cells at that very level.
fn build_levels(first_ordinal: u32, writers: &[i32], mut base: Vec<Cells>) -> Result<Vec<Loose>> {
    let samples: i64 = base.iter().flatten().map(|(_, c)| c.count).sum();
    if (samples as usize) < MIN_TILED {
        return Ok(vec![]);
    }
    let count = |c: &[Cells]| c.iter().map(Vec::len).sum::<usize>();
    let mut width = BASE;
    // Tiles averaging under 4 samples would only repeat the raw rows.
    while (samples as usize) < 4 * count(&base) && width < MAX_WIDTH {
        width *= 4;
        base = base.par_iter().map(|c| coarsen(c, width)).collect();
    }
    let mut levels = vec![];
    let encode = |tiles: Vec<Tiles>, width: i64, band: bool| -> Result<Loose> {
        let blob = |t: Tiles| {
            let no = t.cells.first().map_or(0, |(b, _)| b.div_euclid(chunk_span(width, band)));
            Ok((no, t.encode(width)?))
        };
        Ok(Loose { width, band, chunks: tiles.into_par_iter().map(blob).collect::<Result<_>>()? })
    };
    let mut even = true;
    loop {
        if even {
            levels.push(encode(writer_chunks(first_ordinal, &base, width), width, false)?);
        }
        if writers.len() > 1 {
            levels.push(encode(band_chunks(writers, &base, width), width, true)?);
        }
        let longest = base.iter().map(Vec::len).max().unwrap_or(0);
        if longest <= 4 || width >= MAX_WIDTH {
            return Ok(levels);
        }
        width *= 2;
        even = !even;
        base = base.par_iter().map(|c| coarsen(c, width)).collect();
    }
}

fn chunk_numbers(base: &[Cells], span: i64) -> Vec<i64> {
    let mut nos: Vec<i64> = vec![];
    for cells in base {
        let mut last = None;
        for (b, _) in cells {
            let no = b.div_euclid(span);
            if last != Some(no) {
                nos.push(no);
                last = Some(no);
            }
        }
    }
    nos.sort_unstable();
    nos.dedup();
    nos
}

fn within(cells: &Cells, no: i64, span: i64) -> &[(i64, super::rows::Cell)] {
    let at = no.saturating_mul(span);
    let end = at.saturating_add(span);
    &cells[cells.partition_point(|c| c.0 < at)..cells.partition_point(|c| c.0 < end)]
}

fn writer_chunks(first_ordinal: u32, base: &[Cells], width: i64) -> Vec<Tiles> {
    let span = chunk_span(width, false);
    let build = |no: &i64| {
        let mut t = Tiles::default();
        for (i, cells) in base.iter().enumerate() {
            let cells = within(cells, *no, span);
            if !cells.is_empty() {
                let at = t.cells.len() as u32;
                t.cells.extend_from_slice(cells);
                t.series.push((first_ordinal + i as u32, at..t.cells.len() as u32));
            }
        }
        t
    };
    chunk_numbers(base, span).par_iter().map(build).collect()
}

fn band_chunks(writers: &[i32], base: &[Cells], width: i64) -> Vec<Tiles> {
    let span = chunk_span(width, true);
    let build = |no: &i64| {
        let parts: Vec<_> = base.iter().map(|c| within(c, *no, span)).collect();
        band(writers, &parts, no.saturating_mul(span), width)
    };
    chunk_numbers(base, span).par_iter().map(build).collect()
}

/// Merges writers bucket by bucket. `writers` ascend, and ties on the maximum go to the earlier
/// step, then the lower writer.
pub fn band(writers: &[i32], parts: &[&[(i64, super::rows::Cell)]], origin: i64, width: i64) -> Tiles {
    let slot = |b: i64| ((b - origin) / width) as usize;
    let n = parts.iter().filter_map(|p| p.last()).map(|(b, _)| slot(*b) + 1).max().unwrap_or(0);
    // Numbers the buckets in use. They may lie very far apart, and then a table of all between them
    // would be mostly empty or not even fit into memory.
    let buckets = || parts.iter().flat_map(|p| p.iter()).map(|(b, _)| *b);
    let (mut dense, mut used) = (vec![], vec![]);
    if n <= 4 * buckets().count() + 1024 {
        dense.resize(n, 0u32);
        buckets().for_each(|b| dense[slot(b)] = 1);
        for (i, d) in dense.iter_mut().enumerate().filter(|(_, d)| **d == 1) {
            *d = used.len() as u32;
            used.push(origin + i as i64 * width);
        }
    } else {
        used.extend(buckets());
        used.sort_unstable();
        used.dedup();
    }
    let number = |b: i64| if dense.is_empty() { used.partition_point(|u| *u < b) } else { dense[slot(b)] as usize };
    let mut acc = vec![(super::rows::Cell::EMPTY, -1, 0u32); used.len()];
    let mut lasts = vec![0.0; used.len() * parts.len()];
    for (writer, part) in writers.iter().zip(parts) {
        for (b, c) in *part {
            let i = number(*b);
            let (cell, max_writer, k) = &mut acc[i];
            let before = (cell.max.to_bits(), cell.max_at);
            cell.merge(c);
            if (cell.max.to_bits(), cell.max_at) != before {
                *max_writer = *writer;
            }
            if !c.last.is_nan() {
                lasts[i * parts.len() + *k as usize] = c.last;
                *k += 1;
            }
        }
    }
    let mut t = Tiles { series: vec![(u32::MAX, 0..used.len() as u32)], ..Tiles::default() };
    for (i, (bucket, (cell, writer, k))) in used.into_iter().zip(acc).enumerate() {
        let from = i * parts.len();
        t.cells.push((bucket, cell));
        t.band.push((lower_median(&mut lasts[from..from + k as usize]), writer));
    }
    t
}

/// Streams `source` into `path` and returns the manifest facts. `compact` drops samples that a
/// later one with a higher `seq` replaced.
pub fn write_scalars(path: &Path, source: &dyn SeriesSource, compact: bool) -> Result<Written> {
    let (single, source_steps) = (source.single(), source.has_source_steps());
    let schema = schema(single, source_steps);
    let mut out = ParquetOut::create(path, schema.clone(), properties(&schema)?)?;
    let specs = source.specs();
    let mut metric_rows = rustc_hash::FxHashMap::<i32, usize>::default();
    specs.iter().for_each(|s| *metric_rows.entry(s.metric).or_default() += s.rows);

    let mut side = Builder::default();
    let mut index = Index::default();
    let mut written = Written { rev_lo: i64::MAX, rev_hi: i64::MIN, ..Written::default() };
    // Series of the metric still being read, waiting for its last writer.
    let mut open: Vec<Cells> = vec![];
    let mut held: Vec<(SeriesSpec, Rows)> = vec![];
    let mut next = 0;
    while next < specs.len() || !held.is_empty() {
        let mut closed = vec![];
        let mut budget = WINDOW;
        let from = next;
        while next < specs.len() && (next == from || specs[next].rows <= budget) {
            budget = budget.saturating_sub(specs[next].rows);
            next += 1;
        }
        let loaded: Vec<(SeriesSpec, Rows, Digest)> = specs[from..next]
            .par_iter()
            .zip(source.load(from..next)?)
            .map(|(spec, mut rows)| {
                debug_assert!(rows.is_sorted());
                if compact {
                    rows.keep_winners();
                }
                let digest = digest(spec, &rows, metric_rows[&spec.metric] >= MIN_TILED);
                (*spec, rows, digest)
            })
            .collect();
        for (spec, rows, mut d) in loaded {
            if rows.is_empty() {
                continue;
            }
            if index.metrics.last().is_some_and(|m| m.id != spec.metric) {
                closed.extend(close_metric(&index, &mut open));
            }
            d.series.start = index.rows();
            written.rev_lo = written.rev_lo.min(d.rev_min);
            written.rev_hi = written.rev_hi.max(d.series.rev_max);
            if let Some([a, b]) = d.steps {
                let s = written.steps.get_or_insert([a, b]);
                *s = [s[0].min(a), s[1].max(b)];
            }
            index.push(d.clock, d.series);
            open.push(d.base);
            held.push((spec, rows));
        }
        // Full row groups go out now; a remainder waits for the next window.
        let mut groups = slices(held.iter().map(|h| h.1.len()), ROW_GROUP);
        let done = next == specs.len();
        let rest =
            if done { None } else { groups.pop_if(|g| g.iter().map(|(_, r)| r.len()).sum::<usize>() < ROW_GROUP) };
        if done {
            closed.extend(close_metric(&index, &mut open));
        }
        let group = |g: usize| {
            let parts: Vec<Slice<'_>> = groups[g]
                .iter()
                .map(|(i, range)| {
                    let (spec, rows) = &held[*i];
                    Slice { metric: spec.metric, writer: spec.writer, clock: spec.clock, rows, range: range.clone() }
                })
                .collect();
            columns(&parts, parts.iter().map(|p| p.range.len()).sum(), single, source_steps)
        };
        let (appended, tiled) = rayon::join(|| out.append(groups.len(), group), || pyramids(closed));
        appended?;
        for (metric, levels) in tiled? {
            index.metrics[metric].levels = levels.into_iter().map(|l| l.store(&mut side)).collect();
        }
        held = rest
            .unwrap_or_default()
            .into_iter()
            .map(|(i, range)| {
                let (spec, rows) = &held[i];
                (*spec, slice(rows, range))
            })
            .collect();
        if done {
            break;
        }
    }
    written.rows = index.rows();
    let wall = index.metrics.iter().filter(|m| m.clock == Clock::WallTime).map(|m| m.id.to_string());
    out.note(WALL_TIME_KEY, wall.collect::<Vec<_>>().join(","));
    (written.bytes, written.crc32c) = out.finish()?;
    if index.metrics.iter().any(|m| !m.levels.is_empty()) || index.series.len() > 1024 {
        written.sidecar = Some(side.finish(&index, written.bytes)?);
    }
    Ok(written)
}

fn slice(r: &Rows, range: Range<usize>) -> Rows {
    Rows {
        at: r.at[range.clone()].to_vec(),
        other: r.other[range.clone()].to_vec(),
        src: if r.src.is_empty() { vec![] } else { r.src[range.clone()].to_vec() },
        seq: r.seq[range.clone()].to_vec(),
        rev: r.rev[range.clone()].to_vec(),
        val: r.val[range].to_vec(),
    }
}

/// Takes the newest metric's cells, now that all its series are in `open`.
fn close_metric(index: &Index, open: &mut Vec<Cells>) -> Option<Closed> {
    let base = std::mem::take(open);
    let m = index.metrics.last()?;
    let writers = index.series_of(m).iter().map(|s| s.writer).collect();
    Some(Closed { metric: index.metrics.len() - 1, first_ordinal: m.series.start, writers, base })
}

fn pyramids(closed: Vec<Closed>) -> Result<Vec<(usize, Vec<Loose>)>> {
    closed.into_par_iter().map(|c| Ok((c.metric, build_levels(c.first_ordinal, &c.writers, c.base)?))).collect()
}

/// Rebuilds the sidecar of a segment whose own copy is missing or damaged, or that never had one.
pub fn rebuild(metrics: Vec<(SeriesSpec, Rows)>) -> Result<(Index, bytes::Bytes)> {
    let mut side = Builder::default();
    let mut index = Index::default();
    let (mut open, mut closed) = (vec![], vec![]);
    let mut per_metric = rustc_hash::FxHashMap::<i32, usize>::default();
    metrics.iter().for_each(|(s, r)| *per_metric.entry(s.metric).or_default() += r.len());
    let digests: Vec<Digest> =
        metrics.par_iter().map(|(s, r)| digest(s, r, per_metric[&s.metric] >= MIN_TILED)).collect();
    for mut d in digests {
        if index.metrics.last().is_some_and(|m| m.id != d.series.metric) {
            closed.extend(close_metric(&index, &mut open));
        }
        d.series.start = index.rows();
        index.push(d.clock, d.series);
        open.push(d.base);
    }
    closed.extend(close_metric(&index, &mut open));
    for (metric, levels) in pyramids(closed)? {
        index.metrics[metric].levels = levels.into_iter().map(|l| l.store(&mut side)).collect();
    }
    let tiles = std::mem::take(&mut side.out);
    Ok((index, tiles.into()))
}

/// Buckets of a sorted cell list that intersect `lo..hi`.
pub fn cells_in(cells: &[(i64, super::rows::Cell)], lo: i64, hi: i64) -> &[(i64, super::rows::Cell)] {
    &cells[cells.partition_point(|c| c.0 < lo)..cells.partition_point(|c| c.0 < hi)]
}

/// Merges sorted cells into coarser buckets of `width`.
pub fn fold_into(out: &mut Cells, cells: &[(i64, super::rows::Cell)], width: i64) {
    for (b, c) in cells {
        push_cell(out, floor_to(*b, width), c);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_band_does_not_depend_on_how_far_apart_its_buckets_are() {
        let cells = |writer: i64, far: i64| {
            let mut out = Cells::new();
            let at = [0, 3, 4 + writer, far + writer, far + 9];
            push_rows(&mut out, &at, &[], &at.map(|s| (s % 7) as f64), 4);
            out
        };
        // The bucket without the gap, and what it holds.
        let bands = |far: i64| -> Vec<(i64, u64, f64, (f64, i32))> {
            let t = band(&[5, 8], &[&cells(0, far), &cells(1, far)], 0, 4);
            let near = |b: i64| if b < far { b } else { b - far + 100 };
            t.cells.iter().zip(&t.band).map(|((b, c), m)| (near(*b), c.count as u64, c.max, *m)).collect()
        };
        // Both are multiples of 28, which keeps buckets and values as they are.
        let close = bands(28 << 2);
        assert_eq!(close.iter().map(|b| (b.0, b.1)).collect::<Vec<_>>(), [(0, 4), (4, 2), (100, 2), (108, 2)]);
        assert_eq!(bands(28 << 50), close);
    }
}
