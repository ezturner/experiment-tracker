//! Raw samples of one series and the aggregates built from them.

use trk_core::bucket::floor_to;

/// Samples of one `(attempt, metric, writer)`. `at` is the metric's own clock and `other` the
/// second one; `NULL` marks an absent value.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Rows {
    pub at: Vec<i64>,
    /// Like `seq` and `rev`, empty when the reader did not ask for it.
    pub other: Vec<i64>,
    /// Empty unless some sample has a source step.
    pub src: Vec<i64>,
    pub seq: Vec<i64>,
    pub rev: Vec<i64>,
    pub val: Vec<f64>,
}

impl Rows {
    pub fn len(&self) -> usize {
        self.at.len()
    }
    pub fn is_empty(&self) -> bool {
        self.at.is_empty()
    }
    pub fn src(&self, i: usize) -> i64 {
        self.src.get(i).copied().unwrap_or(trk_core::NULL)
    }

    /// Appends samples. A column that only one side has is filled with `NULL` for the other, so
    /// every column ends up either full or empty.
    pub fn append(&mut self, o: &Rows) {
        let (n, m) = (self.len(), o.len());
        let join = |a: &mut Vec<i64>, b: &[i64]| {
            if a.len() == n && b.len() == m {
                a.extend_from_slice(b);
            } else if !(a.is_empty() && b.is_empty()) {
                a.resize(n, trk_core::NULL);
                a.extend_from_slice(b);
                a.resize(n + m, trk_core::NULL);
            }
        };
        join(&mut self.other, &o.other);
        join(&mut self.src, &o.src);
        join(&mut self.seq, &o.seq);
        join(&mut self.rev, &o.rev);
        self.at.extend_from_slice(&o.at);
        self.val.extend_from_slice(&o.val);
    }

    fn pick(&self, order: &[u32]) -> Rows {
        fn take<T: Copy>(v: &[T], order: &[u32]) -> Vec<T> {
            if v.is_empty() { vec![] } else { order.iter().map(|i| v[*i as usize]).collect() }
        }
        Rows {
            at: take(&self.at, order),
            other: take(&self.other, order),
            src: take(&self.src, order),
            seq: take(&self.seq, order),
            rev: take(&self.rev, order),
            val: take(&self.val, order),
        }
    }

    pub fn is_sorted(&self) -> bool {
        (1..self.len()).all(|i| (self.at[i - 1], self.seq[i - 1]) <= (self.at[i], self.seq[i]))
    }

    /// Orders by `(at, seq)`, keeping arrival order for equal keys.
    pub fn sort(&mut self) {
        if !self.is_sorted() {
            let mut order: Vec<u32> = (0..self.len() as u32).collect();
            order.sort_by_key(|i| (self.at[*i as usize], self.seq[*i as usize]));
            *self = self.pick(&order);
        }
    }

    /// Whether any step was logged more than once. Needs sorted rows.
    pub fn has_superseded(&self) -> bool {
        self.at.windows(2).any(|w| w[0] == w[1])
    }

    /// Keeps the highest `seq` of each step; within one batch, the last one written. Needs sorted
    /// rows that are all visible to the reader.
    pub fn keep_winners(&mut self) {
        if self.has_superseded() {
            let n = self.len();
            let order: Vec<u32> =
                (0..n).filter(|i| i + 1 == n || self.at[i + 1] != self.at[*i]).map(|i| i as u32).collect();
            *self = self.pick(&order);
        }
    }

    pub fn retain(&mut self, keep: impl Fn(&Rows, usize) -> bool) {
        let order: Vec<u32> = (0..self.len()).filter(|i| keep(self, *i)).map(|i| i as u32).collect();
        if order.len() < self.len() {
            *self = self.pick(&order);
        }
    }

    /// Step between consecutive samples when it never varies, else 0.
    pub fn stride(&self) -> i64 {
        let [a, b, ..] = self.at[..] else { return 1 };
        let d = b - a;
        if d > 0 && self.at.windows(2).all(|w| w[1] - w[0] == d) { d } else { 0 }
    }
}

/// One writer's aggregate over one bucket. Cells over disjoint steps merge exactly.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Cell {
    /// NaN until a number arrives; NaNs themselves only count.
    pub min: f64,
    pub max: f64,
    /// The sample at the highest step, even if it is NaN.
    pub last: f64,
    /// Earliest step of `max`, or -1.
    pub max_at: i64,
    pub last_at: i64,
    pub last_seq: i64,
    pub count: i64,
    pub nan: i64,
}

impl Cell {
    pub const EMPTY: Self = Self {
        min: f64::NAN,
        max: f64::NAN,
        last: f64::NAN,
        max_at: -1,
        last_at: i64::MIN,
        last_seq: i64::MIN,
        count: 0,
        nan: 0,
    };

    /// Adds a sample later than every one before it.
    // The negated comparisons are also true while `min` and `max` are still NaN.
    #[allow(clippy::neg_cmp_op_on_partial_ord)]
    #[inline]
    pub fn push(&mut self, at: i64, seq: i64, v: f64) {
        self.count += 1;
        (self.last, self.last_at, self.last_seq) = (v, at, seq);
        if v.is_nan() {
            self.nan += 1;
            return;
        }
        if !(v >= self.min) {
            self.min = v;
        }
        if !(v <= self.max) {
            (self.max, self.max_at) = (v, at);
        }
    }

    #[allow(clippy::neg_cmp_op_on_partial_ord)]
    pub fn merge(&mut self, o: &Self) {
        self.count += o.count;
        self.nan += o.nan;
        if o.last_at >= self.last_at {
            (self.last, self.last_at, self.last_seq) = (o.last, o.last_at, o.last_seq);
        }
        if o.count > o.nan {
            if !(o.min >= self.min) {
                self.min = o.min;
            }
            if self.max.is_nan() || o.max > self.max || (o.max == self.max && o.max_at < self.max_at) {
                (self.max, self.max_at) = (o.max, o.max_at);
            }
        }
    }
}

/// Cells of one series in bucket order.
pub type Cells = Vec<(i64, Cell)>;

/// Adds a cell, merging it into the last one when they share a bucket.
#[inline]
pub fn push_cell(out: &mut Cells, bucket: i64, cell: &Cell) {
    match out.last_mut() {
        Some((b, c)) if *b == bucket => c.merge(cell),
        _ => out.push((bucket, *cell)),
    }
}

/// Buckets samples in ascending, unique step order. An empty `seq` reads as 0.
pub fn push_rows(out: &mut Cells, at: &[i64], seq: &[i64], val: &[f64], width: i64) {
    let mut i = 0;
    while i < at.len() {
        let bucket = floor_to(at[i], width);
        let end = bucket.saturating_add(width);
        let mut cell = Cell::EMPTY;
        while i < at.len() && at[i] < end {
            cell.push(at[i], seq.get(i).copied().unwrap_or(0), val[i]);
            i += 1;
        }
        push_cell(out, bucket, &cell);
    }
}

pub fn coarsen(cells: &Cells, width: i64) -> Cells {
    let mut out = Cells::with_capacity(cells.len() / 2 + 1);
    for (b, c) in cells {
        push_cell(&mut out, floor_to(*b, width), c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(points: &[(i64, i64, f64)]) -> Rows {
        let mut r = Rows::default();
        for (at, seq, v) in points {
            r.at.push(*at);
            r.seq.push(*seq);
            r.val.push(*v);
            r.rev.push(*seq);
            r.other.push(0);
        }
        r
    }

    #[test]
    fn highest_seq_wins_and_ties_go_to_the_last_written() {
        let mut r = rows(&[(5, 1, 1.0), (3, 9, 2.0), (5, 3, 3.0), (5, 2, 4.0), (3, 9, 5.0)]);
        r.sort();
        assert!(r.has_superseded());
        r.keep_winners();
        assert_eq!((r.at, r.val), (vec![3, 5], vec![5.0, 3.0]));
    }

    #[test]
    fn nan_counts_but_never_becomes_an_extreme() {
        let mut c = Cell::EMPTY;
        c.push(1, 1, f64::NAN);
        assert!(c.max.is_nan() && c.max_at == -1);
        c.push(2, 1, -1.0);
        c.push(3, 1, f64::INFINITY);
        c.push(4, 1, f64::NAN);
        assert_eq!((c.min, c.max, c.max_at, c.count, c.nan), (-1.0, f64::INFINITY, 3, 4, 2));
        assert!(c.last.is_nan());
    }

    #[test]
    fn merging_disjoint_cells_equals_one_pass() {
        let points: Vec<(i64, i64, f64)> =
            (0..200).map(|i| (i, 1, if i % 7 == 0 { f64::NAN } else { ((i * 37) % 11) as f64 })).collect();
        let r = rows(&points);
        let (mut whole, mut fine) = (vec![], vec![]);
        push_rows(&mut whole, &r.at, &r.seq, &r.val, 64);
        push_rows(&mut fine, &r.at, &r.seq, &r.val, 16);
        let merged = coarsen(&fine, 64);
        assert_eq!(merged.len(), whole.len());
        for ((b, a), (c, w)) in merged.iter().zip(&whole) {
            assert_eq!(
                (b, a.min, a.max, a.max_at, a.last_at, a.count, a.nan),
                (c, w.min, w.max, w.max_at, w.last_at, w.count, w.nan)
            );
        }
        // Order of merging does not matter either.
        let mut back = Cell::EMPTY;
        whole.iter().rev().for_each(|(_, c)| back.merge(c));
        let mut fwd = Cell::EMPTY;
        whole.iter().for_each(|(_, c)| fwd.merge(c));
        assert_eq!((back.max, back.max_at, back.last_at), (fwd.max, fwd.max_at, fwd.last_at));
    }

    #[test]
    fn source_steps_survive_mixed_appends() {
        let mut a = rows(&[(1, 1, 0.0)]);
        let mut b = rows(&[(2, 1, 0.0)]);
        b.src = vec![7];
        a.append(&b);
        assert_eq!(a.src, [trk_core::NULL, 7]);
        a.append(&rows(&[(3, 1, 0.0)]));
        assert_eq!(a.src, [trk_core::NULL, 7, trk_core::NULL]);
        assert_eq!(a.stride(), 1);
    }
}
