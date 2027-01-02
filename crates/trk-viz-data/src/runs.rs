//! The runs table: typed columns, filtered and sorted on the client in well under a millisecond.
//!
//! The filter grammar is the server's (`trk_core::filter`): `lr <= 3e-4 loss < 2.2 state:run moe`.

use crate::columns::{Columns, numbers};
use arrow_array::{Array, RecordBatch, StringArray, cast::AsArray};
use std::collections::{BTreeMap, HashMap};
use trk_core::{
    Error, NULL, Result, RunState,
    filter::{self, Cmp, StateTest, Term},
};

/// Columns the table always asks for, after the ones every response has.
pub const COLUMNS: [&str; 11] = [
    "last_visible_ms",
    "updated_at",
    "group",
    "tags",
    "parent",
    "loss_lst",
    "bpb_ckpt",
    "grad_max",
    "mfu",
    "mfu_max",
    "lr",
];

#[derive(Clone, Debug, Default)]
struct Numbers {
    values: Vec<f64>,
    missing: Vec<bool>,
}

/// The runs of a project, in run id order.
#[derive(Clone, Debug, Default)]
pub struct RunsTable {
    pub id: Vec<i64>,
    pub name: Option<StringArray>,
    pub state: Vec<RunState>,
    /// [`NULL`] where the run has none, as in the three below.
    pub step: Vec<i64>,
    pub last_visible_ms: Vec<i64>,
    pub parent: Vec<i64>,
    pub spikes: Vec<i32>,
    pub nans: Vec<i32>,
    /// Runs in the project, which may exceed the rows here.
    pub total: usize,
    numbers: HashMap<String, Numbers>,
    texts: HashMap<String, StringArray>,
    /// Position of each run when sorted by name.
    name_rank: Vec<u32>,
    /// `name group tags` of every run in lower case, back to back.
    haystack: Vec<u8>,
    /// End of each run's part of `haystack`.
    ends: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sort {
    pub column: String,
    pub descending: bool,
}

impl Default for Sort {
    fn default() -> Self {
        Self { column: "updated_at".into(), descending: true }
    }
}

impl Sort {
    /// A click on a header: descending first, then the other way round.
    pub fn click(&mut self, column: &str) {
        *self = Self { column: column.into(), descending: self.column != column || !self.descending };
    }
    pub fn parse(s: &str) -> Self {
        let (column, order) = s.rsplit_once(':').unwrap_or((s, "desc"));
        Self { column: column.into(), descending: order != "asc" }
    }
    /// The column that must be fetched before `table` can be sorted by it.
    pub fn missing(&self, table: &RunsTable) -> Option<String> {
        let known = self.column == "hb_age" || table.resolve(&self.column).is_some();
        (!known).then(|| self.column.clone())
    }
    pub fn text(&self) -> String {
        format!("{}:{}", self.column, if self.descending { "desc" } else { "asc" })
    }
}

/// A parsed filter.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Filter {
    terms: Vec<Term>,
}

impl Filter {
    pub fn parse(text: &str) -> Result<Self> {
        let terms = filter::parse(text)?;
        for t in &terms {
            if let Term::Compare { column, value, .. } = t
                && column == "state"
            {
                StateTest::parse(value)?;
            }
        }
        Ok(Self { terms })
    }
    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }
    /// Columns that must be fetched before the filter can run on `table`.
    pub fn missing(&self, table: &RunsTable) -> Vec<String> {
        let columns = self.terms.iter().filter_map(|t| match t {
            Term::Compare { column, .. } if column != "state" && table.resolve(column).is_none() => {
                Some(column.clone())
            }
            _ => None,
        });
        columns.collect()
    }
}

enum Column<'a> {
    Numbers(&'a Numbers),
    Text(&'a StringArray),
}

impl RunsTable {
    /// Whether these are all the runs of the project, and no others.
    pub fn is_complete(&self) -> bool {
        self.id.len() == self.total
    }
    pub fn decode(batch: &RecordBatch, total: usize) -> Result<Self> {
        // Rows in id order make the row number the tie-breaker of every sort.
        let ids = Columns(batch).i64("run_id")?;
        let batch = &if ids.is_sorted() { batch.clone() } else { sorted_by_id(batch, ids)? };
        let c = Columns(batch);
        let state = c.text("state")?.iter().map(|s| {
            let s = s.unwrap_or_default();
            RunState::parse(s).ok_or_else(|| Error::Corrupt(format!("unknown run state '{s}'")))
        });
        let name = c.text("name")?.clone();
        let optional = |n: &str| match batch.column_by_name(n) {
            Some(_) => c.nullable_i64(n),
            None => Ok(vec![NULL; batch.num_rows()]),
        };
        let mut out = Self {
            id: c.i64("run_id")?.to_vec(),
            state: state.collect::<Result<_>>()?,
            step: c.nullable_i64("step")?,
            last_visible_ms: optional("last_visible_ms")?,
            parent: optional("parent")?,
            spikes: c.i32("spike_count")?.to_vec(),
            nans: c.i32("nan_count")?.to_vec(),
            total,
            ..Self::default()
        };
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            if let Some((values, missing)) = numbers(array) {
                out.numbers.insert(field.name().clone(), Numbers { values, missing });
            } else if let Some(text) = array.as_string_opt::<i32>() {
                out.texts.insert(field.name().clone(), text.clone());
            }
        }
        let mut order: Vec<u32> = (0..name.len() as u32).collect();
        order.sort_by_key(|r| name.value(*r as usize));
        out.name_rank = vec![0; name.len()];
        for (rank, row) in order.into_iter().enumerate() {
            out.name_rank[row as usize] = rank as u32;
        }
        let searched = [Some(&name), out.texts.get("group"), out.texts.get("tags")];
        for row in 0..name.len() {
            for text in searched.into_iter().flatten().filter(|t| t.is_valid(row)) {
                out.haystack.extend_from_slice(text.value(row).to_lowercase().as_bytes());
                // Keeps a word from matching across two columns.
                out.haystack.push(0);
            }
            out.ends.push(out.haystack.len() as u32);
        }
        out.name = Some(name);
        Ok(out)
    }

    pub fn len(&self) -> usize {
        self.id.len()
    }
    pub fn is_empty(&self) -> bool {
        self.id.is_empty()
    }
    pub fn name(&self, row: usize) -> &str {
        self.name.as_ref().map_or("", |n| n.value(row))
    }
    pub fn find(&self, name: &str) -> Option<usize> {
        self.name.as_ref()?.iter().position(|n| n == Some(name))
    }
    /// `None` when the run has no such value; NaN when it logged one.
    pub fn number(&self, column: &str, row: usize) -> Option<f64> {
        let c = self.numbers.get(column)?;
        (!c.missing[row]).then(|| c.values[row])
    }
    pub fn text(&self, column: &str, row: usize) -> Option<&str> {
        self.texts.get(column).filter(|c| c.is_valid(row)).map(|c| c.value(row))
    }
    pub fn is_stale(&self, row: usize, now_ms: i64) -> bool {
        filter::is_stale(self.state[row], some(self.last_visible_ms[row]), now_ms)
    }

    /// Applies a control-plane [`trk_core::watch::FleetPatch`] in place. Returns `false` when a
    /// full `/runs/columns` resync is needed (new/deleted run or server-requested reset).
    pub fn apply_patch(&mut self, patch: &trk_core::watch::FleetPatch) -> bool {
        if patch.resync_required {
            return false;
        }
        if patch.deleted.iter().any(|id| self.id.binary_search(id).is_ok()) {
            return false;
        }
        for u in &patch.upserts {
            let Ok(row) = self.id.binary_search(&u.run_id) else {
                return false;
            };
            self.state[row] = u.state;
            self.step[row] = u.step.unwrap_or(NULL);
            self.spikes[row] = u.spike_count;
            self.nans[row] = u.nan_count;
            self.last_visible_ms[row] = u.last_visible_ms.unwrap_or(NULL);
            let set_num = |numbers: &mut HashMap<String, Numbers>, col: &str, val: Option<f64>| {
                if let Some(c) = numbers.get_mut(col)
                    && row < c.values.len()
                {
                    match val {
                        Some(v) => {
                            c.values[row] = v;
                            c.missing[row] = false;
                        }
                        None => {
                            c.values[row] = 0.0;
                            c.missing[row] = true;
                        }
                    }
                }
            };
            set_num(&mut self.numbers, "step", u.step.map(|s| s as f64));
            set_num(&mut self.numbers, "spike_count", Some(f64::from(u.spike_count)));
            set_num(&mut self.numbers, "nan_count", Some(f64::from(u.nan_count)));
            set_num(&mut self.numbers, "last_visible_ms", u.last_visible_ms.map(|v| v as f64));
            set_num(&mut self.numbers, "updated_at", Some(u.updated_at as f64));
            if u.loss_lst.is_some() {
                set_num(&mut self.numbers, "loss_lst", u.loss_lst);
            }
            if u.bpb_ckpt.is_some() {
                set_num(&mut self.numbers, "bpb_ckpt", u.bpb_ckpt);
            }
            if u.grad_max.is_some() {
                set_num(&mut self.numbers, "grad_max", u.grad_max);
            }
            if u.mfu.is_some() {
                set_num(&mut self.numbers, "mfu", u.mfu);
            }
            if u.mfu_max.is_some() {
                set_num(&mut self.numbers, "mfu_max", u.mfu_max);
            }
        }
        true
    }

    /// A loaded column. Which of several columns a short name stands for depends on all the project has,
    /// which only the server knows. So it has to be fetched under that name, or another one that always
    /// means the same.
    fn resolve(&self, name: &str) -> Option<Column<'_>> {
        let exact = |n: &str| self.numbers.get(n).map(Column::Numbers).or_else(|| self.texts.get(n).map(Column::Text));
        exact(name).or_else(|| match filter::alias(name)? {
            [only] => exact(only),
            all => filter::ALIASES.iter().filter(|(_, other)| *other == all).find_map(|(a, _)| exact(a)),
        })
    }

    /// Every row, sorted. Runs without a value come last either way; ties go to the older run.
    pub fn order(&self, sort: &Sort) -> Result<Vec<u32>> {
        let rows = self.len();
        let flip = if sort.descending { u64::MAX } else { 0 };
        // Class (value, NaN, missing), then value, then row, in one integer.
        let mut keyed: Vec<u128> = Vec::with_capacity(rows);
        let mut push = |class: u128, key: u64| {
            let row = keyed.len() as u128;
            keyed.push(class << 96 | u128::from(key) << 32 | row);
        };
        match (sort.column.as_str(), self.resolve(&sort.column)) {
            ("state", _) => {
                let rank = RunState::ALL.map(RunState::rank);
                self.state.iter().for_each(|s| push(0, rank[*s as usize] as u64 ^ flip));
            }
            ("name" | "run", _) => self.name_rank.iter().for_each(|r| push(0, u64::from(*r) ^ flip)),
            // Older heartbeat = larger age; invert last_visible_ms so hb_age:desc puts stalest first.
            ("hb_age", _) => {
                let age_flip = if sort.descending { 0 } else { u64::MAX };
                for &seen in &self.last_visible_ms {
                    if seen == NULL {
                        push(2, 0);
                    } else {
                        push(0, ordered_bits(seen as f64) ^ age_flip);
                    }
                }
            }
            (_, Some(Column::Numbers(c))) => {
                for (v, missing) in c.values.iter().zip(&c.missing) {
                    match (missing, v.is_nan()) {
                        (true, _) => push(2, 0),
                        (_, true) => push(1, 0),
                        _ => push(0, ordered_bits(*v) ^ flip),
                    }
                }
            }
            (_, Some(Column::Text(c))) => {
                let mut rows: Vec<u32> = (0..rows as u32).collect();
                rows.sort_by(|a, b| {
                    let (x, y) = (*a as usize, *b as usize);
                    let of = |r: usize| c.is_valid(r).then(|| c.value(r));
                    match (of(x), of(y)) {
                        (Some(x), Some(y)) if sort.descending => y.cmp(x),
                        (Some(x), Some(y)) => x.cmp(y),
                        (x, y) => y.is_some().cmp(&x.is_some()),
                    }
                });
                return Ok(rows);
            }
            (name, None) => return Err(Error::Invalid(format!("cannot sort by unknown column '{name}'"))),
        }
        keyed.sort_unstable();
        Ok(keyed.into_iter().map(|k| k as u32).collect())
    }

    /// The rows of `order` that satisfy every term.
    pub fn filter(&self, filter: &Filter, order: &[u32], now_ms: i64) -> Result<Vec<u32>> {
        if filter.is_empty() {
            return Ok(order.to_vec());
        }
        let mut keep = vec![true; self.len()];
        for term in &filter.terms {
            match term {
                Term::Word(word) => self.search(word, &mut keep),
                Term::Compare { column, op, value } if column == "state" => {
                    let test = StateTest::parse(value)?;
                    let negate = match op {
                        Cmp::Has | Cmp::Eq => false,
                        Cmp::Ne => true,
                        _ => return Err(Error::invalid("state supports ':', '=' and '!='")),
                    };
                    for (row, k) in keep.iter_mut().enumerate() {
                        *k &= test.holds(self.state[row], some(self.last_visible_ms[row]), now_ms) != negate;
                    }
                }
                Term::Compare { column, op, value } => match self.resolve(column) {
                    Some(Column::Numbers(c)) => {
                        let want = filter::number(value)
                            .ok_or_else(|| Error::Invalid(format!("'{column}' is numeric but '{value}' is not")))?;
                        compare(c, *op, want, &mut keep);
                    }
                    Some(Column::Text(c)) => {
                        let word = value.to_lowercase();
                        for (row, k) in keep.iter_mut().enumerate().filter(|(_, k)| **k) {
                            *k = c.is_valid(row) && {
                                let t = c.value(row);
                                match op {
                                    Cmp::Has => filter::contains(t, &word),
                                    Cmp::Eq => t == value,
                                    Cmp::Ne => t != value,
                                    Cmp::Lt => t < value.as_str(),
                                    Cmp::Le => t <= value.as_str(),
                                    Cmp::Gt => t > value.as_str(),
                                    Cmp::Ge => t >= value.as_str(),
                                }
                            };
                        }
                    }
                    None => return Err(Error::Invalid(format!("unknown column '{column}'"))),
                },
            }
        }
        Ok(order.iter().copied().filter(|r| keep[*r as usize]).collect())
    }

    /// One pass over all the text rather than one search per run.
    fn search(&self, word: &str, keep: &mut [bool]) {
        let word = word.to_lowercase();
        if word.is_empty() {
            return;
        }
        let find = memchr::memmem::Finder::new(word.as_bytes());
        let (mut row, mut at) = (0, 0);
        while row < self.ends.len() {
            let Some(hit) = find.find(&self.haystack[at..]) else { break };
            let hit = (at + hit) as u32;
            while self.ends[row] <= hit {
                keep[row] = false;
                row += 1;
            }
            at = self.ends[row] as usize;
            row += 1;
        }
        keep[row..].fill(false);
    }

    /// Counts by state, for the filter menu.
    pub fn states(&self) -> BTreeMap<&'static str, usize> {
        let mut out = BTreeMap::new();
        self.state.iter().for_each(|s| *out.entry(s.as_str()).or_default() += 1);
        out
    }
}

fn some(v: i64) -> Option<i64> {
    (v != NULL).then_some(v)
}

/// Maps a float to an integer with the same order. `-0.0` equals `0.0`.
fn ordered_bits(v: f64) -> u64 {
    let bits = (v + 0.0).to_bits();
    if bits >> 63 == 1 { !bits } else { bits | 1 << 63 }
}

/// A missing value satisfies nothing, not even `!=`. NaN satisfies only `= NaN`.
fn compare(c: &Numbers, op: Cmp, want: f64, keep: &mut [bool]) {
    fn each(c: &Numbers, keep: &mut [bool], test: impl Fn(f64) -> bool) {
        for ((k, v), missing) in keep.iter_mut().zip(&c.values).zip(&c.missing) {
            *k &= !missing & test(*v);
        }
    }
    match op {
        Cmp::Lt => each(c, keep, |v| v < want),
        Cmp::Le => each(c, keep, |v| v <= want),
        Cmp::Gt => each(c, keep, |v| v > want),
        Cmp::Ge => each(c, keep, |v| v >= want),
        Cmp::Eq | Cmp::Has => each(c, keep, |v| (v == want) | (v.is_nan() & want.is_nan())),
        Cmp::Ne => each(c, keep, |v| !(v.is_nan() | (v == want))),
    }
}

fn sorted_by_id(batch: &RecordBatch, ids: &[i64]) -> Result<RecordBatch> {
    let mut rows: Vec<u32> = (0..ids.len() as u32).collect();
    rows.sort_unstable_by_key(|r| ids[*r as usize]);
    let rows = arrow_array::UInt32Array::from(rows);
    Ok(arrow_select::take::take_record_batch(batch, &rows)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array};
    use std::sync::Arc;
    use trk_core::ipc::{self, Compression};

    const NOW: i64 = 1_000_000;

    /// `n` runs as the server sends them, through the same LZ4 Arrow bytes.
    fn table(n: usize) -> RunsTable {
        let ids: Vec<usize> = (0..n).rev().collect();
        let some = |i: usize, every: usize, v: f64| (!i.is_multiple_of(every)).then_some(v);
        let text = |f: &dyn Fn(usize) -> String| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(ids.iter().map(|i| f(*i))))
        };
        let floats = |f: &dyn Fn(usize) -> Option<f64>| -> ArrayRef {
            Arc::new(Float64Array::from_iter(ids.iter().map(|i| f(*i))))
        };
        let state = |i: usize| RunState::ALL[1 + i % 5].as_str().to_owned();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("run_id", Arc::new(Int64Array::from_iter_values(ids.iter().map(|i| *i as i64)))),
            ("name", text(&|i| format!("sweep-lr-{i:05}"))),
            ("state", text(&state)),
            ("step", Arc::new(Int64Array::from_iter(ids.iter().map(|i| Some(*i as i64 * 10))))),
            ("spike_count", Arc::new(Int32Array::from_iter_values(ids.iter().map(|i| (*i % 4) as i32)))),
            ("nan_count", Arc::new(Int32Array::from_iter_values(ids.iter().map(|_| 0)))),
            (
                "last_visible_ms",
                Arc::new(Int64Array::from_iter(ids.iter().map(|i| Some(if i % 2 == 0 { 0 } else { NOW })))),
            ),
            ("group", text(&|i| if i % 3 == 0 { "MoE".into() } else { "dense".into() })),
            ("tags", text(&|i| format!("t{} x", i % 7))),
            (
                "loss_lst",
                floats(&|i| some(i, 10, if i % 11 == 0 { f64::NAN } else { 1.5 + (i * 7919 % 1000) as f64 / 1e3 })),
            ),
            ("lr", floats(&|i| Some(1e-4 * (1 + i % 6) as f64))),
            ("bpb_ckpt", floats(&|_| None)),
            ("grad_max", floats(&|_| None)),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true))).unwrap();
        let bytes = ipc::write_file(&batch, Compression::Lz4, &[]).unwrap();
        RunsTable::decode(&ipc::read_file(&bytes).unwrap().0, n).unwrap()
    }

    fn pick(t: &RunsTable, filter: &str) -> Vec<u32> {
        let order = t.order(&Sort::parse("run_id:asc")).unwrap();
        t.filter(&Filter::parse(filter).unwrap(), &order, NOW).unwrap()
    }

    #[test]
    fn filters_match_a_row_by_row_reference() {
        let t = table(500);
        let check = |filter: &str, want: &dyn Fn(usize) -> bool| {
            let want: Vec<u32> = (0..500).filter(|r| want(*r)).map(|r| r as u32).collect();
            assert_eq!(pick(&t, filter), want, "{filter}");
            assert!(!want.is_empty() && want.len() < 500, "{filter} tests nothing");
        };
        let loss = |r: usize| t.number("loss_lst", r);
        check("lr <= 3e-4 loss < 2.2", &|r| t.number("lr", r).unwrap() <= 3e-4 && loss(r).is_some_and(|v| v < 2.2));
        check("lr<=3e-4 loss<2.2 moe", &|r| {
            t.number("lr", r).unwrap() <= 3e-4 && loss(r).is_some_and(|v| v < 2.2) && r % 3 == 0
        });
        check("loss >= 2", &|r| loss(r).is_some_and(|v| v >= 2.0));
        check("loss = nan", &|r| loss(r).is_some_and(f64::is_nan));
        check("loss != nan loss > 0", &|r| loss(r).is_some_and(|v| v > 0.0));
        check("state:run", &|r| r % 5 == 0);
        check("state:fin", &|r| r % 5 == 1);
        check("state:fail", &|r| r % 5 == 2);
        check("state:crash", &|r| r % 5 == 3);
        check("state:pre", &|r| r % 5 == 4);
        check("state:stale", &|r| r % 5 == 0 && r % 2 == 0);
        check("state:run,stale", &|r| r % 5 == 0);
        check("state:fail,crash", &|r| r % 5 == 2 || r % 5 == 3);
        check("spikes = 3 step > 100", &|r| r % 4 == 3 && r > 10);
        check("MOE", &|r| r % 3 == 0);
        check("t6", &|r| r % 7 == 6);
        check("0499", &|r| r == 499);
        check("lr-0000", &|r| r < 10);
        check("group:dense tags:t1", &|r| r % 3 != 0 && r % 7 == 1);
        assert!(pick(&t, "densex").is_empty() && pick(&t, "nothing").is_empty());
        assert_eq!(pick(&t, "").len(), 500);
    }

    #[test]
    fn sorting_puts_nan_then_missing_last_and_breaks_ties_by_id() {
        let t = table(300);
        for column in ["loss_lst", "loss", "step", "lr", "spike_count"] {
            for descending in [true, false] {
                let rows = t.order(&Sort { column: column.into(), descending }).unwrap();
                let mut seen = rows.clone();
                seen.sort_unstable();
                assert_eq!(seen, (0..300).collect::<Vec<u32>>());
                let real = if column == "loss" { "loss_lst" } else { column };
                let key = |r: u32| match t.number(real, r as usize) {
                    None => (2, 0.0),
                    Some(v) if v.is_nan() => (1, 0.0),
                    Some(v) => (0, if descending { -v } else { v }),
                };
                assert!(
                    rows.windows(2).all(|w| {
                        let (a, b) = (key(w[0]), key(w[1]));
                        a < b || (a == b && w[0] < w[1])
                    }),
                    "{column} {descending}"
                );
            }
        }
        let by_name = t.order(&Sort::parse("name:desc")).unwrap();
        assert_eq!(by_name, (0..300).rev().collect::<Vec<u32>>());
        let by_group = t.order(&Sort::parse("group:asc")).unwrap();
        assert_eq!(t.text("group", by_group[0] as usize), Some("MoE"));
        let by_hb_desc = t.order(&Sort::parse("hb_age:desc")).unwrap();
        assert_eq!(t.last_visible_ms[by_hb_desc[0] as usize], 0);
        let by_hb_asc = t.order(&Sort::parse("hb_age:asc")).unwrap();
        assert_eq!(t.last_visible_ms[by_hb_asc[0] as usize], NOW);
        assert!(t.order(&Sort::parse("nope:asc")).is_err());
    }

    #[test]
    fn bad_filters_and_unfetched_columns_are_reported() {
        let t = table(10);
        for bad in ["lr <", "state:nope", "\"open"] {
            assert!(Filter::parse(bad).is_err(), "{bad}");
        }
        let f = Filter::parse("mfu > 0.4 loss < 2 state:run").unwrap();
        assert_eq!(f.missing(&t), ["mfu"]);
        // Loaded is the newest loss, which `loss` means too. `bpb` may be more than the score of a
        // checkpoint, and only the server knows which.
        let f = Filter::parse("bpb < 2 grad > 1 grad_norm > 1 loss_lst < 2 spikes > 0 run:x last_step > 1").unwrap();
        assert_eq!(f.missing(&t), ["bpb", "grad", "grad_norm"]);
        let missing = |s: &str| Sort::parse(s).missing(&t);
        assert_eq!((missing("bpb:asc"), missing("mfu_lst:desc")), (Some("bpb".into()), Some("mfu_lst".into())));
        for known in ["loss", "state", "name", "run", "hb_age", "spikes", "updated_at"] {
            assert_eq!(missing(known), (known == "updated_at").then(|| known.to_owned()), "{known}");
        }
        assert!(t.filter(&f, &[0], NOW).is_err());
        assert!(t.filter(&Filter::parse("lr < abc").unwrap(), &[0], NOW).is_err());
    }

    #[test]
    fn header_clicks_toggle_the_order() {
        let mut s = Sort::default();
        s.click("loss_lst");
        assert_eq!(s.text(), "loss_lst:desc");
        s.click("loss_lst");
        assert_eq!(s.text(), "loss_lst:asc");
        s.click("step");
        assert_eq!(Sort::parse(&s.text()), Sort { column: "step".into(), descending: true });
    }

    /// The best of many tries, so another process on the machine cannot fail the test.
    #[test]
    fn ten_thousand_runs_filter_and_sort_in_under_a_millisecond() {
        let t = table(10_005);
        let order = t.order(&Sort::default()).unwrap_or_else(|_| (0..10_005).collect());
        let best = |f: &dyn Fn() -> usize| {
            (0..200)
                .map(|_| {
                    let start = web_time::Instant::now();
                    std::hint::black_box(f());
                    start.elapsed().as_secs_f64() * 1e3
                })
                .fold(f64::INFINITY, f64::min)
        };
        let limit = if cfg!(debug_assertions) { 20.0 } else { 1.0 };
        for filter in ["lr <= 3e-4 loss < 2.2 state:run", "0499", "moe lr > 2e-4", "state:stale", "sweep"] {
            let ms = best(&|| t.filter(&Filter::parse(filter).unwrap(), &order, NOW).unwrap().len());
            assert!(ms < limit, "'{filter}' took {ms:.3} ms");
        }
        for sort in ["loss_lst:desc", "step:asc", "name:asc", "state:desc"] {
            let ms = best(&|| t.order(&Sort::parse(sort)).unwrap().len());
            assert!(ms < limit, "sorting by {sort} took {ms:.3} ms");
        }
    }

    #[test]
    fn fleet_patch_updates_existing_runs_in_place_and_flags_resync_on_new_or_deleted() {
        use trk_core::watch::{FleetPatch, RunRowPatch};
        let mut t = table(4);
        let id0 = t.id[0];
        let patch = FleetPatch {
            project: "east".into(),
            upserts: vec![RunRowPatch {
                run_id: id0,
                name: t.name(0).to_owned(),
                state: RunState::Finished,
                step: Some(99_999),
                spike_count: 7,
                nan_count: 2,
                last_visible_ms: Some(NOW + 5000),
                updated_at: NOW + 5000,
                loss_lst: Some(1.234),
                bpb_ckpt: None,
                grad_max: Some(4.5),
                mfu: Some(0.55),
                mfu_max: None,
            }],
            deleted: vec![],
            resync_required: false,
        };
        assert!(t.apply_patch(&patch));
        assert_eq!((t.state[0], t.step[0], t.spikes[0], t.nans[0]), (RunState::Finished, 99_999, 7, 2));
        assert_eq!(t.number("loss_lst", 0), Some(1.234));
        assert_eq!(t.number("step", 0), Some(99_999.0));
        assert_eq!(t.last_visible_ms[0], NOW + 5000);

        // Unknown run ID or deleted run triggers clean full resync.
        let new_run = FleetPatch {
            project: "east".into(),
            upserts: vec![RunRowPatch { run_id: 999_999, ..patch.upserts[0].clone() }],
            deleted: vec![],
            resync_required: false,
        };
        assert!(!t.apply_patch(&new_run));
        assert!(!t.apply_patch(&FleetPatch {
            project: "east".into(),
            upserts: vec![],
            deleted: vec![id0],
            resync_required: false,
        }));
        assert!(!t.apply_patch(&FleetPatch { project: "east".into(), resync_required: true, ..Default::default() }));
    }
}
