//! Query results as typed columns: bands, per-rank charts, layer grids, routing sums and anomalies.
//!
//! Values stay `f64`, because hover readouts must show exactly what was logged. Drawing narrows them.

use crate::{client::Meta, columns::Columns};
use arrow_array::{Array, BooleanArray, RecordBatch};
use std::ops::Range;
use trk_core::{Error, Result};

/// Min, median and max across ranks, bucket by bucket, for one metric (and attempt).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Band {
    pub metric: i32,
    /// Set in the `all_attempts` view, where attempts overlap.
    pub attempt: Option<i32>,
    /// First step of each bucket, ascending. Buckets without samples are absent.
    pub bucket: Vec<i64>,
    /// NaN where the bucket holds only NaNs, as are `max` and `median`.
    pub min: Vec<f64>,
    pub max: Vec<f64>,
    pub median: Vec<f64>,
    pub count: Vec<i64>,
    pub nan_count: Vec<i64>,
    pub max_step: Vec<i64>,
    pub max_writer: Vec<i32>,
}

impl Band {
    pub fn len(&self) -> usize {
        self.bucket.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bucket.is_empty()
    }
    /// The bucket that covers `step`, or the nearest one with data.
    pub fn at(&self, step: i64) -> Option<usize> {
        nearest(&self.bucket, step)
    }
    fn truncate(&mut self, n: usize) {
        self.bucket.truncate(n);
        self.min.truncate(n);
        self.max.truncate(n);
        self.median.truncate(n);
        self.count.truncate(n);
        self.nan_count.truncate(n);
        self.max_step.truncate(n);
        self.max_writer.truncate(n);
    }
    fn extend(&mut self, new: &Self, rows: Range<usize>) {
        self.bucket.extend_from_slice(&new.bucket[rows.clone()]);
        self.min.extend_from_slice(&new.min[rows.clone()]);
        self.max.extend_from_slice(&new.max[rows.clone()]);
        self.median.extend_from_slice(&new.median[rows.clone()]);
        self.count.extend_from_slice(&new.count[rows.clone()]);
        self.nan_count.extend_from_slice(&new.nan_count[rows.clone()]);
        self.max_step.extend_from_slice(&new.max_step[rows.clone()]);
        self.max_writer.extend_from_slice(&new.max_writer[rows]);
    }
}

/// Index of the last bucket at or before `step`; the first one if all come later.
fn nearest(buckets: &[i64], step: i64) -> Option<usize> {
    (!buckets.is_empty()).then(|| buckets.partition_point(|b| *b <= step).saturating_sub(1))
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Bands {
    pub width: i64,
    /// By metric, then attempt.
    pub series: Vec<Band>,
}

/// Consecutive rows with equal keys.
fn stretches<K: PartialEq>(rows: usize, key: impl Fn(usize) -> K) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = vec![];
    for r in 0..rows {
        match out.last_mut() {
            Some(last) if key(last.start) == key(r) => last.end = r + 1,
            _ => out.push(r..r + 1),
        }
    }
    out
}

impl Bands {
    pub fn decode(b: &RecordBatch, meta: &Meta) -> Result<Self> {
        let c = Columns(b);
        let metric = c.i32("metric")?;
        let attempt = c.optional_i32("attempt");
        let (min, max, median) = (c.floats("min")?, c.floats("max")?, c.floats("median")?);
        let (bucket, count, nan_count) = (c.i64("bucket")?, c.i64("count")?, c.i64("nan_count")?);
        let (max_step, max_writer) = (c.i64("max_step")?, c.i32("max_writer")?);
        let series = stretches(b.num_rows(), |r| (metric[r], attempt.map(|a| a[r]))).into_iter().map(|r| Band {
            metric: metric[r.start],
            attempt: attempt.map(|a| a[r.start]),
            bucket: bucket[r.clone()].to_vec(),
            min: min[r.clone()].to_vec(),
            max: max[r.clone()].to_vec(),
            median: median[r.clone()].to_vec(),
            count: count[r.clone()].to_vec(),
            nan_count: nan_count[r.clone()].to_vec(),
            max_step: max_step[r.clone()].to_vec(),
            max_writer: max_writer[r].to_vec(),
        });
        Ok(Self { width: meta.width.max(1), series: series.collect() })
    }

    pub fn of(&self, metric: i32) -> impl Iterator<Item = &Band> {
        self.series.iter().filter(move |b| b.metric == metric)
    }

    /// Applies a `since_snapshot` answer: its buckets replace the ones they cover. One that names a
    /// step to truncate from is not an update but everything in view after the history changed, so
    /// it replaces all of them. `false` means the bucket width changed and everything has to be
    /// fetched again.
    pub fn merge(&mut self, delta: &Self, truncate_from: Option<i64>) -> bool {
        if truncate_from.is_some() {
            *self = delta.clone();
            return true;
        }
        if delta.series.iter().all(Band::is_empty) {
            return true;
        }
        if delta.width != self.width {
            return false;
        }
        for new in delta.series.iter().filter(|s| !s.is_empty()) {
            let Some(old) = self.series.iter_mut().find(|s| (s.metric, s.attempt) == (new.metric, new.attempt)) else {
                self.series.push(new.clone());
                continue;
            };
            let from = old.bucket.partition_point(|b| *b < new.bucket[0]);
            let last = new.bucket[new.len() - 1];
            let tail = old.clone();
            let keep = tail.bucket.partition_point(|b| *b <= last);
            old.truncate(from);
            old.extend(new, 0..new.len());
            old.extend(&tail, keep..tail.len());
        }
        self.series.sort_by_key(|s| (s.metric, s.attempt));
        true
    }
}

/// One rank's line for one metric (and attempt): a range of rows in [`Ranks`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankLine {
    pub metric: i32,
    pub writer: i32,
    pub attempt: Option<i32>,
    pub rows: Range<usize>,
}

/// Every rank's own min, max and last value per bucket.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ranks {
    pub width: i64,
    pub lines: Vec<RankLine>,
    pub bucket: Vec<i64>,
    pub min: Vec<f64>,
    pub max: Vec<f64>,
    pub last: Vec<f64>,
    /// Step of `last`.
    pub last_step: Vec<i64>,
    pub nan_count: Vec<i64>,
}

impl Ranks {
    pub fn decode(b: &RecordBatch, meta: &Meta) -> Result<Self> {
        let c = Columns(b);
        let (metric, writer, attempt) = (c.i32("metric")?, c.i32("writer")?, c.optional_i32("attempt"));
        let mut lines: Vec<RankLine> = stretches(b.num_rows(), |r| (metric[r], writer[r], attempt.map(|a| a[r])))
            .into_iter()
            .map(|rows| RankLine {
                metric: metric[rows.start],
                writer: writer[rows.start],
                attempt: attempt.map(|a| a[rows.start]),
                rows,
            })
            .collect();
        lines.sort_by_key(|l| (l.metric, l.writer, l.attempt));
        Ok(Self {
            width: meta.width.max(1),
            lines,
            bucket: c.i64("bucket")?.to_vec(),
            min: c.floats("min")?,
            max: c.floats("max")?,
            last: c.floats("last")?,
            last_step: c.i64("last_step")?.to_vec(),
            nan_count: c.i64("nan_count")?.to_vec(),
        })
    }
    pub fn of(&self, metric: i32) -> &[RankLine] {
        let from = self.lines.partition_point(|l| l.metric < metric);
        let to = self.lines.partition_point(|l| l.metric <= metric);
        &self.lines[from..to]
    }
    /// The row of `line` that covers `step`.
    pub fn at(&self, line: &RankLine, step: i64) -> Option<usize> {
        nearest(&self.bucket[line.rows.clone()], step).map(|i| i + line.rows.start)
    }
}

/// A dense `layers × buckets` grid of the largest value in each cell.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LayerGrid {
    pub width: i64,
    pub layers: Vec<i32>,
    /// First step of the first column.
    pub first: i64,
    pub columns: usize,
    /// Row major. NaN where the cell has no finite sample.
    pub values: Vec<f64>,
    /// Row major: samples, and how many of them were NaN.
    pub count: Vec<i64>,
    pub nan_count: Vec<i64>,
    /// For each column, the one whose sample stands for it. Empty: every column for itself.
    pub held: Vec<u32>,
}

impl LayerGrid {
    pub fn decode(b: &RecordBatch, meta: &Meta) -> Result<Self> {
        let c = Columns(b);
        let (layer, bucket, max) = (c.i32("layer")?, c.i64("bucket")?, c.floats("max")?);
        let (count, nan_count) = (c.i64("count")?, c.i64("nan_count")?);
        let width = meta.width.max(1);
        let mut layers = layer.to_vec();
        layers.dedup();
        if !layers.is_sorted_by(|a, b| a < b) {
            return Err(Error::Corrupt("heatmap rows are out of order".into()));
        }
        let (Some(first), Some(last)) = (bucket.iter().min().copied(), bucket.iter().max().copied()) else {
            return Ok(Self { width, ..Self::default() });
        };
        let columns = ((last - first) / width + 1) as usize;
        let cells = layers.len().checked_mul(columns).filter(|n| *n <= 1 << 26);
        let cells = cells.ok_or_else(|| Error::Corrupt("the heatmap is too large".into()))?;
        let mut out = Self {
            width,
            first,
            columns,
            values: vec![f64::NAN; cells],
            count: vec![0; cells],
            nan_count: vec![0; cells],
            layers,
            held: vec![],
        };
        let mut row = 0;
        for i in 0..b.num_rows() {
            while out.layers[row] != layer[i] {
                row += 1;
            }
            let at = row * columns + ((bucket[i] - first) / width) as usize;
            (out.values[at], out.count[at], out.nan_count[at]) = (max[i], count[i], nan_count[i]);
        }
        out.hold();
        Ok(out)
    }

    /// Lets a sample stand until the next one where a metric is logged every so many steps.
    /// Only a gap that is longer than the usual distance between samples is one.
    pub fn hold(&mut self) {
        let sampled = |c: usize| (0..self.layers.len()).any(|r| self.count[r * self.columns + c] > 0);
        let with: Vec<usize> = (0..self.columns).filter(|c| sampled(*c)).collect();
        let apart: Vec<usize> = with.windows(2).map(|w| w[1] - w[0] - 1).collect();
        self.held = (0..self.columns as u32).collect();
        for (i, empty) in apart.iter().enumerate() {
            let near = [i.checked_sub(1), Some(i + 1)].into_iter().flatten().filter_map(|n| apart.get(n));
            if *empty <= 2 * near.max().copied().unwrap_or(0) {
                self.held[with[i]..=with[i] + empty].fill(with[i] as u32);
            }
        }
    }
    /// The column that holds what `column` shows.
    pub fn shown(&self, column: usize) -> usize {
        self.held.get(column).map_or(column, |c| *c as usize)
    }
    pub fn column(&self, step: i64) -> Option<usize> {
        let c = (step - self.first).div_euclid(self.width);
        (c >= 0 && (c as usize) < self.columns).then_some(c as usize)
    }
    pub fn cell(&self, row: usize, column: usize) -> usize {
        row * self.columns + column
    }
    /// Median over the layers in one column, ignoring NaNs.
    pub fn median(&self, column: usize) -> Option<f64> {
        median(&mut (0..self.layers.len()).map(|r| self.values[self.cell(r, column)]).collect())
    }
}

/// The upper median of the finite values, as the server computes bands.
pub fn median(v: &mut Vec<f64>) -> Option<f64> {
    v.retain(|x| !x.is_nan());
    let mid = v.len() / 2;
    (!v.is_empty()).then(|| *v.select_nth_unstable_by(mid, f64::total_cmp).1)
}

/// Where one placement of experts begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Placement {
    pub first_step: i64,
    pub run: i64,
    pub id: u32,
}

/// Exact token counts per layer and logical expert over a window of steps.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Routing {
    pub layers: Vec<i32>,
    pub experts: usize,
    /// Row major.
    pub counts: Vec<u64>,
    pub observed_steps: i64,
    pub missing_layers: Vec<i32>,
    pub placements: Vec<Placement>,
}

impl Routing {
    pub fn decode(b: &RecordBatch, metadata: &[(String, String)]) -> Result<Self> {
        let c = Columns(b);
        let (layer, expert, count) = (c.i32("layer")?, c.i32("expert")?, c.u64("count")?);
        let observed = c.i64("observed_steps")?;
        let experts = expert.iter().max().map_or(0, |e| *e as usize + 1);
        let mut out = Self { experts, observed_steps: observed.iter().copied().max().unwrap_or(0), ..Self::default() };
        for i in 0..b.num_rows() {
            if out.layers.last() != Some(&layer[i]) {
                out.layers.push(layer[i]);
                out.counts.resize(out.layers.len() * experts, 0);
            }
            let at = (out.layers.len() - 1) * experts + expert[i] as usize;
            out.counts[at] = count[i];
        }
        let find = |k: &str| metadata.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        let bad = |e: serde_json::Error| Error::Corrupt(format!("routing metadata: {e}"));
        if let Some(v) = find("missing_layers") {
            out.missing_layers = serde_json::from_str(v).map_err(bad)?;
        }
        if let Some(v) = find("placement_spans") {
            let spans: Vec<(i64, i64, u32)> = serde_json::from_str(v).map_err(bad)?;
            out.placements = spans.into_iter().map(|(first_step, run, id)| Placement { first_step, run, id }).collect();
        }
        Ok(out)
    }
    pub fn row(&self, row: usize) -> &[u64] {
        &self.counts[row * self.experts..(row + 1) * self.experts]
    }
}

/// One spike or NaN.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Hit {
    pub metric: i32,
    pub step: i64,
    pub writer: i32,
    pub attempt: i32,
    /// NaN for a logged NaN.
    pub value: f64,
    pub is_nan: bool,
}

impl Hit {
    pub fn decode(b: &RecordBatch) -> Result<Vec<Self>> {
        let c = Columns(b);
        let (metric, step, writer, attempt) = (c.i32("metric")?, c.i64("step")?, c.i32("writer")?, c.i32("attempt")?);
        let value = c.floats("value")?;
        let is_nan = c.get("is_nan")?.as_any().downcast_ref::<BooleanArray>().cloned();
        let is_nan = is_nan.ok_or_else(|| Error::Corrupt("'is_nan' is not a boolean".into()))?;
        let row = |i: usize| Self {
            metric: metric[i],
            step: step[i],
            writer: writer[i],
            attempt: attempt[i],
            value: value[i],
            is_nan: is_nan.is_valid(i) && is_nan.value(i),
        };
        Ok((0..b.num_rows()).map(row).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::{
        ipc::{self, Compression},
        schema::{self, PrecisionMode},
    };

    /// Through the bytes a server sends.
    fn wire(b: RecordBatch, metadata: &[(String, String)]) -> (RecordBatch, Vec<(String, String)>) {
        ipc::read_file(&ipc::write_file(&b, Compression::Lz4, metadata).unwrap()).unwrap()
    }
    fn meta(width: i64) -> Meta {
        Meta { width, ..Meta::default() }
    }

    fn bands(metric: i32, buckets: &[i64], value: f64) -> schema::Bands {
        let n = buckets.len();
        schema::Bands {
            metric: vec![metric; n],
            bucket: buckets.to_vec(),
            min: vec![value - 0.1; n],
            max: vec![value + 0.1; n],
            median: vec![value; n],
            count: vec![64; n],
            nan_count: vec![0; n],
            max_step: buckets.to_vec(),
            max_writer: vec![7; n],
            attempt: None,
        }
    }
    fn decode(b: schema::Bands, width: i64) -> Bands {
        Bands::decode(&wire(b.into_batch(PrecisionMode::Exact).unwrap(), &[]).0, &meta(width)).unwrap()
    }

    #[test]
    fn bands_keep_f64_values_and_split_by_metric_and_attempt() {
        let mut b = bands(1, &[0, 8, 16], 0.1);
        let more = bands(2, &[0], 5.0);
        b.metric.extend(more.metric);
        b.bucket.extend(more.bucket);
        b.min.extend(more.min);
        b.max.extend(more.max);
        b.median.extend([f64::NAN]);
        b.count.extend(more.count);
        b.nan_count.extend([64]);
        b.max_step.extend(more.max_step);
        b.max_writer.extend(more.max_writer);
        b.attempt = Some(vec![1, 1, 2, 1]);
        let d = decode(b, 8);
        let keys: Vec<_> = d.series.iter().map(|s| (s.metric, s.attempt, s.len())).collect();
        assert_eq!(keys, [(1, Some(1), 2), (1, Some(2), 1), (2, Some(1), 1)]);
        assert_eq!(d.series[0].median[0], 0.1, "no detour through f32");
        assert!(d.series[2].median[0].is_nan() && d.series[2].nan_count[0] == 64);
        assert_eq!((d.series[0].at(9), d.series[0].at(-5), d.series[0].at(999)), (Some(1), Some(0), Some(1)));
        assert_eq!(d.of(1).count(), 2);
    }

    #[test]
    fn deltas_replace_the_buckets_they_cover() {
        let mut have = decode(bands(1, &[0, 8, 16, 24], 1.0), 8);
        assert!(have.merge(&decode(bands(1, &[16, 24, 32], 2.0), 8), None));
        assert_eq!(have.series[0].bucket, [0, 8, 16, 24, 32]);
        assert_eq!(have.series[0].median, [1.0, 1.0, 2.0, 2.0, 2.0]);

        // Nothing new.
        assert!(have.merge(&Bands { width: 1, series: vec![] }, None));
        assert_eq!(have.series[0].len(), 5);

        // The run outgrew its bucket width.
        assert!(!have.merge(&decode(bands(1, &[0, 16], 2.0), 16), None));

        // After a restart the answer holds all there is to see. In the view of one execution that is
        // less than what comes before the step it went back to.
        assert!(have.merge(&decode(bands(1, &[16], 9.0), 16), Some(17)));
        assert_eq!((have.width, &have.series[0].bucket[..], &have.series[0].median[..]), (16, &[16][..], &[9.0][..]));
        assert!(have.merge(&Bands { width: 1, series: vec![] }, Some(17)));
        assert!(have.series.is_empty(), "nothing logged since");
    }

    #[test]
    fn grids_are_dense_and_tell_gaps_from_nans() {
        let h = schema::Heatmap {
            layer: vec![0, 0, 31, 31],
            bucket: vec![100, 300, 200, 300],
            min: vec![1.0; 4],
            max: vec![1.0, 2.0, f64::NAN, 14.82],
            median: vec![1.0; 4],
            count: vec![5; 4],
            nan_count: vec![0, 0, 5, 1],
        };
        let g = LayerGrid::decode(&wire(h.into_batch().unwrap(), &[]).0, &meta(100)).unwrap();
        assert_eq!((g.layers.as_slice(), g.first, g.columns), (&[0, 31][..], 100, 3));
        assert_eq!(g.count, [5, 0, 5, 0, 5, 5]);
        assert!(g.values[1].is_nan() && g.nan_count[1] == 0, "a gap");
        assert!(g.values[4].is_nan() && g.nan_count[4] == 5, "all NaN");
        assert_eq!((g.column(350), g.column(99), g.column(400)), (Some(2), None, None));
        assert_eq!([0, 1, 2].map(|c| g.shown(c)), [0, 1, 2], "a single gap is a gap");

        assert!((g.median(2).unwrap() - 14.82).abs() < 1e-5);

        // Every 4 steps, then every step, then nothing for 20, then every 4 again.
        let steps: Vec<usize> = [0, 4, 8, 12, 13, 14, 15, 35, 39, 43].into();
        let mut g = LayerGrid { width: 1, layers: vec![0], columns: 44, count: vec![0; 44], ..LayerGrid::default() };
        steps.iter().for_each(|s| g.count[*s] = 1);
        g.hold();
        assert_eq!([3, 7, 11, 12, 15].map(|c| g.shown(c)), [0, 4, 8, 12, 15]);
        assert_eq!([16, 34, 38, 43].map(|c| g.shown(c)), [16, 34, 35, 43]);
    }

    #[test]
    fn rank_lines_are_found_by_metric() {
        let c = schema::Chart {
            metric: vec![1, 1, 2, 1, 2, 2],
            bucket: vec![0, 4, 0, 0, 0, 4],
            min: vec![0.0; 6],
            max: vec![1.0; 6],
            last: vec![0.5; 6],
            last_step: vec![0; 6],
            count: vec![1; 6],
            nan_count: vec![0; 6],
            writer: vec![7, 7, 7, 8, 8, 8],
            attempt: None,
        };
        let r = Ranks::decode(&wire(c.into_batch(PrecisionMode::F32Display).unwrap(), &[]).0, &meta(4)).unwrap();
        let lines: Vec<_> = r.of(2).iter().map(|l| (l.writer, l.rows.clone())).collect();
        assert_eq!(lines, [(7, 2..3), (8, 4..6)]);
        assert_eq!(r.at(&r.of(2)[1], 7), Some(5));
        assert!(r.of(3).is_empty());
    }

    #[test]
    fn routing_reads_counts_and_placement_starts() {
        let r = schema::RoutingSum {
            layer: vec![0, 0, 3, 3],
            expert: vec![0, 1, 0, 1],
            count: vec![1, u64::MAX, 3, 4],
            observed_steps: vec![9; 4],
        };
        let metadata = [
            ("missing_layers".to_owned(), "[1,2]".to_owned()),
            ("placement_spans".to_owned(), "[[0,1,2],[318464,1,3]]".to_owned()),
        ];
        let (b, m) = wire(r.into_batch().unwrap(), &metadata);
        let r = Routing::decode(&b, &m).unwrap();
        assert_eq!((r.layers.as_slice(), r.experts, r.observed_steps), (&[0, 3][..], 2, 9));
        assert_eq!((r.row(0), r.row(1)), (&[1, u64::MAX][..], &[3, 4][..]));
        assert_eq!(r.missing_layers, [1, 2]);
        assert_eq!(r.placements[1], Placement { first_step: 318_464, run: 1, id: 3 });
    }

    #[test]
    fn hits_carry_nans() {
        let f = schema::Find {
            metric: vec![1, 2],
            step: vec![5, 6],
            writer: vec![7, 7],
            attempt: vec![4, 4],
            value: vec![84.21, f64::NAN],
        };
        let h = Hit::decode(&wire(f.into_batch().unwrap(), &[]).0).unwrap();
        assert_eq!((h[0].value, h[0].is_nan), (84.21, false));
        assert!(h[1].value.is_nan() && h[1].is_nan);
    }

    #[test]
    fn a_missing_column_is_an_error_not_a_panic() {
        let b = wire(bands(1, &[0], 1.0).into_batch(PrecisionMode::Exact).unwrap(), &[]).0;
        assert!(Ranks::decode(&b, &meta(1)).is_err() && LayerGrid::decode(&b, &meta(1)).is_err());
        assert!(Routing::decode(&b, &[]).is_err() && Hit::decode(&b).is_err());
    }
}
