//! The runs table: a columnar in-memory cache with typed filters and sorts.
//!
//! Columns are named `metric:rule` for summaries (`train/loss:lst`, `eval_dropless/bpb:ckpt`),
//! `config.a.b` for configuration, and the fixed names in [`FIXED`]. Short aliases (`loss`, `lr`,
//! `bpb`, ...) resolve to the first matching column the project has.

use crate::traits::{LiveSummary, RunsPage};
use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, builder::StringBuilder};
use arrow_schema::{Field, Schema};
use rustc_hash::FxHashMap;
use std::{collections::HashMap, sync::Arc};
use trk_core::{Error, Result, RunId, RunRecordV4, RunState, SummaryValues, api::RunsTableQuery, float, schema};

pub const FIXED: [&str; 10] = [
    "run_id",
    "name",
    "state",
    "step",
    "spike_count",
    "nan_count",
    "last_visible_ms",
    "updated_at",
    "created_at",
    "group",
];
/// Returned when a request names no columns.
pub const DEFAULT_COLS: &str = "last_visible_ms,updated_at,group,loss_lst,bpb_ckpt,grad_max,lr";
const MAX_LIMIT: usize = 200_000;
const DEFAULT_LIMIT: usize = 10_000;

/// `(alias, candidates)`: the vocabulary of Marin, OLMo, prime-rl and TorchTitan.
const ALIASES: [(&str, &[&str]); 13] = [
    ("loss", &["train/loss:lst", "loss:lst", "loss/avg:lst", "train/ce_loss:lst", "train/cross_entropy_loss:lst"]),
    ("loss_lst", &["train/loss:lst", "loss:lst", "loss/avg:lst", "train/ce_loss:lst", "train/cross_entropy_loss:lst"]),
    ("bpb", &["eval_dropless/bpb:ckpt", "eval/bpb:ckpt", "eval_dropless/bpb:lst", "eval/bpb:lst"]),
    ("eval_bpb", &["eval_dropless/bpb:ckpt", "eval/bpb:ckpt", "eval_dropless/bpb:lst", "eval/bpb:lst"]),
    ("bpb_ckpt", &["eval_dropless/bpb:ckpt", "eval/bpb:ckpt"]),
    ("grad", &["train/grad_norm:max", "grad_norm:max", "train/grad_norm:lst", "grad_norm:lst"]),
    ("grad_norm", &["train/grad_norm:max", "grad_norm:max", "train/grad_norm:lst", "grad_norm:lst"]),
    ("grad_max", &["train/grad_norm:max", "grad_norm:max"]),
    ("lr", &["config.optim.learning_rate", "config.lr", "config.learning_rate", "optim/learning_rate:lst", "lr:lst"]),
    ("mfu", &["throughput/mfu:lst", "mfu:lst"]),
    ("reward", &["reward:lst"]),
    ("spikes", &["spike_count"]),
    ("nans", &["nan_count"]),
];

/// Metrics behind the short names, whose minimum and maximum the table can show.
pub fn headline_metrics() -> std::collections::BTreeSet<&'static str> {
    let columns = ALIASES.iter().flat_map(|(_, all)| all.iter());
    columns.filter_map(|c| c.rsplit_once(':')).map(|(metric, _)| metric).collect()
}

#[derive(Default)]
struct NumColumn {
    /// Used while few runs have a value, so 3,800 metrics of one run do not cost 3,800 full columns.
    sparse: FxHashMap<u32, f64>,
    /// NaN payload [`MISSING`] marks an absent value; an ordinary NaN is a logged NaN.
    dense: Option<Vec<f64>>,
}

const MISSING: u64 = 0x7ff8_dead_beef_0001;

fn missing() -> f64 {
    f64::from_bits(MISSING)
}
fn is_missing(v: f64) -> bool {
    v.to_bits() == MISSING
}

impl NumColumn {
    fn set(&mut self, row: u32, value: Option<f64>, rows: usize) {
        if let Some(dense) = &mut self.dense {
            if dense.len() < rows {
                dense.resize(rows, missing());
            }
            dense[row as usize] = value.unwrap_or_else(missing);
            return;
        }
        match value {
            Some(v) => self.sparse.insert(row, v),
            None => self.sparse.remove(&row),
        };
        if self.sparse.len() >= 256 && self.sparse.len() * 8 > rows {
            let mut dense = vec![missing(); rows];
            self.sparse.drain().for_each(|(r, v)| dense[r as usize] = v);
            self.dense = Some(dense);
        }
    }
    #[inline]
    fn get(&self, row: u32) -> f64 {
        match &self.dense {
            Some(d) => d.get(row as usize).copied().unwrap_or_else(missing),
            None => self.sparse.get(&row).copied().unwrap_or_else(missing),
        }
    }
}

#[derive(Default)]
struct TextColumn(FxHashMap<u32, Arc<str>>);

#[derive(Default)]
pub struct SummaryCache {
    row_of: HashMap<RunId, u32>,
    live: Vec<bool>,
    count: usize,
    id: Vec<i64>,
    name: Vec<Arc<str>>,
    state: Vec<RunState>,
    group: Vec<Option<Arc<str>>>,
    step: Vec<i64>,
    spikes: Vec<i32>,
    nans: Vec<i32>,
    seen: Vec<i64>,
    updated: Vec<i64>,
    created: Vec<i64>,
    numbers: HashMap<String, NumColumn>,
    texts: HashMap<String, TextColumn>,
    /// Keys each row has set, so an update can clear the ones that disappeared.
    keys: Vec<Vec<Arc<str>>>,
}

fn flatten(prefix: &str, v: &serde_json::Value, out: &mut impl FnMut(&str, &serde_json::Value)) {
    match v {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                flatten(&format!("{prefix}.{k}"), v, out);
            }
        }
        serde_json::Value::Array(_) | serde_json::Value::Null => {}
        _ => out(prefix, v),
    }
}

impl SummaryCache {
    pub fn upsert(&mut self, r: &RunRecordV4) {
        let row = *self.row_of.entry(r.id).or_insert_with(|| {
            let row = self.id.len() as u32;
            self.live.push(false);
            self.id.push(r.id.0);
            self.name.push(r.name.as_str().into());
            self.state.push(r.state);
            self.group.push(None);
            for v in [&mut self.step, &mut self.seen, &mut self.updated, &mut self.created] {
                v.push(trk_core::NULL);
            }
            self.spikes.push(0);
            self.nans.push(0);
            self.keys.push(vec![]);
            row
        });
        let i = row as usize;
        if !std::mem::replace(&mut self.live[i], true) {
            self.count += 1;
        }
        self.group[i] = r.group.as_deref().map(Into::into);
        self.created[i] = r.created_at;
        self.fixed(i, r);

        let rows = self.id.len();
        for key in std::mem::take(&mut self.keys[i]) {
            if let Some(c) = self.numbers.get_mut(&*key) {
                c.set(row, None, rows);
            }
            if let Some(c) = self.texts.get_mut(&*key) {
                c.0.remove(&row);
            }
        }
        let mut keys: Vec<Arc<str>> = vec![];
        for (metric, values) in &r.summary {
            for (rule, value) in values.rules() {
                if value.is_some() {
                    let key = format!("{metric}:{rule}");
                    keys.push(key.as_str().into());
                    self.numbers.entry(key).or_default().set(row, value, rows);
                }
            }
        }
        flatten("config", &r.config, &mut |key, v| {
            keys.push(key.into());
            let number = v.as_f64().or_else(|| v.as_bool().map(f64::from));
            if number.is_some() {
                self.numbers.entry(key.into()).or_default().set(row, number, rows);
            } else if let Some(s) = v.as_str() {
                self.texts.entry(key.into()).or_default().0.insert(row, s.into());
            }
        });
        self.keys[i] = keys;
    }

    fn fixed(&mut self, i: usize, r: &RunRecordV4) {
        self.state[i] = r.state;
        self.step[i] = r.last_step.unwrap_or(trk_core::NULL);
        self.seen[i] = r.last_visible_ms.unwrap_or(trk_core::NULL);
        self.updated[i] = r.updated_at;
        self.spikes[i] = r.spike_count;
        self.nans[i] = r.nan_count;
    }

    pub fn update_live(&mut self, r: &RunRecordV4, live: &LiveSummary) {
        let Some(&row) = self.row_of.get(&r.id) else { return };
        self.fixed(row as usize, r);
        let rows = self.id.len();
        for (name, value) in &live.latest {
            let key = format!("{name}:lst");
            if !self.numbers.get(&key).is_some_and(|c| !is_missing(c.get(row))) {
                self.keys[row as usize].push(key.as_str().into());
            }
            self.numbers.entry(key).or_default().set(row, Some(*value), rows);
        }
    }

    pub fn remove(&mut self, run: RunId) {
        if let Some(&row) = self.row_of.get(&run)
            && std::mem::replace(&mut self.live[row as usize], false)
        {
            self.count -= 1;
        }
    }

    fn column<'a>(&'a self, name: &str) -> Option<Column<'a>> {
        let exact = |name: &str| {
            Some(match name {
                "run_id" => Column::I64(&self.id),
                "step" => Column::I64(&self.step),
                "last_visible_ms" => Column::I64(&self.seen),
                "updated_at" => Column::I64(&self.updated),
                "created_at" => Column::I64(&self.created),
                "spike_count" => Column::I32(&self.spikes),
                "nan_count" => Column::I32(&self.nans),
                "name" => Column::Name(&self.name),
                "group" => Column::Group(&self.group),
                "state" => Column::State(&self.state),
                _ => {
                    return self.numbers.get(name).map(Column::Num).or_else(|| self.texts.get(name).map(Column::Text));
                }
            })
        };
        exact(name)
            .or_else(|| ALIASES.iter().find(|(a, _)| *a == name).and_then(|(_, all)| all.iter().find_map(|c| exact(c))))
            // A bare metric name means its latest sample, and a bare config key its value.
            .or_else(|| SummaryValues::RULES.iter().find_map(|rule| exact(&format!("{name}:{rule}"))))
            .or_else(|| exact(&format!("config.{name}")))
    }

    /// A name no run has set is not an error when it could have been: the column is just empty.
    fn known_shape(name: &str) -> bool {
        ALIASES.iter().any(|(a, _)| *a == name)
            || name.starts_with("config.")
            || name.rsplit_once(':').is_some_and(|(_, rule)| SummaryValues::RULES.contains(&rule))
    }

    pub fn query(&self, q: &RunsTableQuery) -> Result<RunsPage> {
        let limit = q.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
        let offset = match q.cursor.as_deref() {
            None | Some("") => 0,
            Some(c) => c.parse::<usize>().map_err(|_| Error::invalid("bad cursor"))?,
        };
        let mut rows: Vec<u32> = (0..self.id.len() as u32).filter(|r| self.live[*r as usize]).collect();
        for term in parse_filter(&q.filter)? {
            self.retain(&mut rows, &term)?;
        }
        let matched = rows.len();
        self.sort(&mut rows, q.sort.as_deref().filter(|s| !s.is_empty()).unwrap_or("updated_at:desc"), offset + limit)?;
        let page = &rows[offset.min(matched)..offset.saturating_add(limit).min(matched)];

        let mut fields = schema::runs_fields();
        let pick = |v: &[i64]| Int64Array::from_iter(page.iter().map(|r| not_null(v[*r as usize])));
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(page.iter().map(|r| self.id[*r as usize]))),
            Arc::new(StringArray::from_iter_values(page.iter().map(|r| &*self.name[*r as usize]))),
            Arc::new(StringArray::from_iter_values(page.iter().map(|r| self.state[*r as usize].as_str()))),
            Arc::new(pick(&self.step)),
            Arc::new(Int32Array::from_iter_values(page.iter().map(|r| self.spikes[*r as usize]))),
            Arc::new(Int32Array::from_iter_values(page.iter().map(|r| self.nans[*r as usize]))),
        ];
        for name in q.cols.as_deref().unwrap_or(DEFAULT_COLS).split(',').map(str::trim).filter(|c| !c.is_empty()) {
            if fields.iter().any(|f| f.name() == name) {
                continue;
            }
            let array: ArrayRef = match self.column(name) {
                Some(c) => c.gather(page),
                None if Self::known_shape(name) => Arc::new(Float64Array::new_null(page.len())),
                None => return Err(Error::Invalid(format!("unknown column '{name}'"))),
            };
            fields.push(Field::new(name, array.data_type().clone(), true));
            columns.push(array);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        let end = offset.saturating_add(limit);
        let next_cursor = (end < matched).then(|| end.to_string());
        Ok(RunsPage { batch, total: self.count, matched, next_cursor })
    }

    fn sort(&self, rows: &mut [u32], sort: &str, wanted: usize) -> Result<()> {
        let (name, desc) = match sort.rsplit_once(':') {
            Some((n, "asc")) => (n, false),
            Some((n, "desc")) => (n, true),
            _ => (sort, false),
        };
        let column = match self.column(name) {
            Some(c) => c,
            None if Self::known_shape(name) => Column::I64(&self.id),
            None => return Err(Error::Invalid(format!("cannot sort by unknown column '{name}'"))),
        };
        // Runs without a value, then NaNs, always come last. Ties break by run id, ascending.
        if let Some(number) = column.number() {
            let key = |r: u32| {
                let v = number(r);
                let class = if is_missing(v) { 2 } else { u8::from(v.is_nan()) };
                // `+ 0.0` folds `-0.0` into `0.0`, which compare equal.
                (
                    class,
                    if class > 0 {
                        0.0
                    } else if desc {
                        -v + 0.0
                    } else {
                        v + 0.0
                    },
                    self.id[r as usize],
                    r,
                )
            };
            let cmp = |a: &(u8, f64, i64, u32), b: &(u8, f64, i64, u32)| {
                a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)).then_with(|| a.2.cmp(&b.2))
            };
            let mut keyed: Vec<_> = rows.iter().map(|r| key(*r)).collect();
            if wanted > 0 && wanted < keyed.len() / 4 {
                keyed.select_nth_unstable_by(wanted - 1, cmp);
                keyed[..wanted].sort_unstable_by(cmp);
            } else {
                keyed.sort_unstable_by(cmp);
            }
            rows.iter_mut().zip(keyed).for_each(|(r, k)| *r = k.3);
        } else {
            rows.sort_unstable_by(|a, b| {
                let order = match (column.text(*a), column.text(*b)) {
                    (Some(x), Some(y)) if desc => y.cmp(x),
                    (Some(x), Some(y)) => x.cmp(y),
                    (x, y) => y.is_some().cmp(&x.is_some()),
                };
                order.then_with(|| self.id[*a as usize].cmp(&self.id[*b as usize]))
            });
        }
        Ok(())
    }

    fn retain(&self, rows: &mut Vec<u32>, term: &Term) -> Result<()> {
        let Term::Compare { column: name, op, value } = term else {
            let Term::Word(word) = term else { return Ok(()) };
            let word = word.to_lowercase();
            rows.retain(|r| contains(&self.name[*r as usize], &word));
            return Ok(());
        };
        let Some(column) = self.column(name) else {
            if Self::known_shape(name) {
                rows.clear();
                return Ok(());
            }
            return Err(Error::Invalid(format!("unknown column '{name}' in filter")));
        };
        if let Column::State(states) = column {
            // `state:run`, `state:fin` and the full names all work.
            let hit = |s: RunState| s.as_str().starts_with(&value.to_lowercase());
            if !RunState::ALL.into_iter().any(hit) {
                return Err(Error::Invalid(format!("unknown state '{value}'")));
            }
            match op {
                Cmp::Has | Cmp::Eq => rows.retain(|r| hit(states[*r as usize])),
                Cmp::Ne => rows.retain(|r| !hit(states[*r as usize])),
                _ => return Err(Error::invalid("state supports ':', '=' and '!='")),
            }
        } else if let Some(number) = column.number() {
            let want: f64 = float::parse_name(value)
                .or_else(|| value.replace('_', "").parse().ok())
                .ok_or_else(|| Error::Invalid(format!("'{name}' is numeric but '{value}' is not a number")))?;
            // A missing value satisfies nothing, not even `!=`. NaN satisfies only `= NaN`.
            rows.retain(|r| {
                let v = number(*r);
                !is_missing(v)
                    && match op {
                        Cmp::Lt => v < want,
                        Cmp::Le => v <= want,
                        Cmp::Gt => v > want,
                        Cmp::Ge => v >= want,
                        Cmp::Eq | Cmp::Has => v == want || (v.is_nan() && want.is_nan()),
                        Cmp::Ne => !(v.is_nan() || v == want),
                    }
            });
        } else {
            let word = value.to_lowercase();
            rows.retain(|r| {
                column.text(*r).is_some_and(|t| match op {
                    Cmp::Has => contains(t, &word),
                    Cmp::Eq => t == value,
                    Cmp::Ne => t != value,
                    Cmp::Lt => t < value.as_str(),
                    Cmp::Le => t <= value.as_str(),
                    Cmp::Gt => t > value.as_str(),
                    Cmp::Ge => t >= value.as_str(),
                })
            });
        }
        Ok(())
    }
}

/// Case-insensitive substring test; `word` is already lowercase.
fn contains(text: &str, word: &str) -> bool {
    if text.is_ascii() && word.is_ascii() {
        let (t, w) = (text.as_bytes(), word.as_bytes());
        w.is_empty() || t.windows(w.len()).any(|x| x.eq_ignore_ascii_case(w))
    } else {
        text.to_lowercase().contains(word)
    }
}

fn not_null(v: i64) -> Option<i64> {
    (v != trk_core::NULL).then_some(v)
}

enum Column<'a> {
    I64(&'a [i64]),
    I32(&'a [i32]),
    Num(&'a NumColumn),
    Name(&'a [Arc<str>]),
    Group(&'a [Option<Arc<str>>]),
    State(&'a [RunState]),
    Text(&'a TextColumn),
}

impl<'a> Column<'a> {
    fn number(&self) -> Option<Box<dyn Fn(u32) -> f64 + 'a>> {
        match *self {
            Self::I64(v) => Some(Box::new(move |r| not_null(v[r as usize]).map_or_else(missing, |x| x as f64))),
            Self::I32(v) => Some(Box::new(move |r| f64::from(v[r as usize]))),
            Self::Num(c) => Some(Box::new(move |r| c.get(r))),
            _ => None,
        }
    }
    fn text(&self, r: u32) -> Option<&'a str> {
        match *self {
            Self::Name(v) => Some(&v[r as usize]),
            Self::Group(v) => v[r as usize].as_deref(),
            Self::State(v) => Some(v[r as usize].as_str()),
            Self::Text(c) => c.0.get(&r).map(|s| &**s),
            _ => None,
        }
    }
    fn gather(&self, page: &[u32]) -> ArrayRef {
        match self {
            Self::I64(v) => Arc::new(Int64Array::from_iter(page.iter().map(|r| not_null(v[*r as usize])))),
            Self::I32(v) => Arc::new(Int32Array::from_iter_values(page.iter().map(|r| v[*r as usize]))),
            Self::Num(c) => Arc::new(Float64Array::from_iter(page.iter().map(|r| {
                let v = c.get(*r);
                (!is_missing(v)).then_some(v)
            }))),
            _ => {
                let mut b = StringBuilder::with_capacity(page.len(), page.len() * 12);
                page.iter().for_each(|r| b.append_option(self.text(*r)));
                Arc::new(b.finish())
            }
        }
    }
}

// ----------------------------------------------------------------------------------------- filter

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cmp {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
    /// `:` — substring for text, prefix for states, equality for numbers.
    Has,
}

#[derive(Debug, PartialEq)]
enum Term {
    Compare {
        column: String,
        op: Cmp,
        value: String,
    },
    /// Matches run names.
    Word(String),
}

#[derive(Debug, PartialEq)]
enum Token {
    Word(String),
    Op(Cmp),
}

/// Splits on spaces and comparison operators. Quotes protect both.
fn tokens(s: &str) -> Result<Vec<Token>> {
    let mut out = vec![];
    let mut chars = s.chars().peekable();
    while let Some(&c) = chars.peek() {
        match c {
            c if c.is_whitespace() => {
                chars.next();
            }
            '<' | '>' | '=' | '!' => {
                chars.next();
                let eq = chars.next_if_eq(&'=').is_some();
                out.push(Token::Op(match (c, eq) {
                    ('<', false) => Cmp::Lt,
                    ('<', true) => Cmp::Le,
                    ('>', false) => Cmp::Gt,
                    ('>', true) => Cmp::Ge,
                    ('=', _) => Cmp::Eq,
                    ('!', true) => Cmp::Ne,
                    _ => return Err(Error::invalid("'!' must be followed by '='")),
                }));
            }
            '"' => {
                chars.next();
                let mut word = String::new();
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some(c) => word.push(c),
                        None => return Err(Error::invalid("unclosed quote in filter")),
                    }
                }
                out.push(Token::Word(word));
            }
            _ => {
                let mut word = String::new();
                while let Some(c) = chars.next_if(|c| !c.is_whitespace() && !"<>=!\"".contains(*c)) {
                    word.push(c);
                }
                // `state:run` compares, while `train/loss:max` names a column.
                match word.split_once(':') {
                    Some((column, value))
                        if !column.is_empty()
                            && !(SummaryValues::RULES.contains(&value)
                                && matches!(
                                    chars.clone().find(|c| !c.is_whitespace()),
                                    Some('<' | '>' | '=' | '!')
                                )) =>
                    {
                        out.push(Token::Word(column.into()));
                        out.push(Token::Op(Cmp::Has));
                        if !value.is_empty() {
                            out.push(Token::Word(value.into()));
                        }
                    }
                    _ => out.push(Token::Word(word)),
                }
            }
        }
    }
    Ok(out)
}

fn parse_filter(s: &str) -> Result<Vec<Term>> {
    let mut out = vec![];
    let mut it = tokens(s)?.into_iter().peekable();
    while let Some(t) = it.next() {
        let Token::Word(word) = t else { return Err(Error::invalid("filter has an operator without a column")) };
        match it.peek() {
            Some(Token::Op(op)) => {
                let op = *op;
                it.next();
                let Some(Token::Word(value)) = it.next() else {
                    return Err(Error::Invalid(format!("'{word}' is compared to nothing")));
                };
                out.push(Term::Compare { column: word, op, value });
            }
            _ if word.eq_ignore_ascii_case("and") => {}
            _ => out.push(Term::Word(word)),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, cast::AsArray, types::Float64Type};
    use serde_json::json;

    fn cache() -> SummaryCache {
        let mut c = SummaryCache::default();
        let run = |id: i64, name: &str, state, lr: f64, loss: Option<f64>, opt: &str| {
            let lst = |lst| SummaryValues { lst, ..SummaryValues::default() };
            RunRecordV4 {
                id: RunId(id),
                name: name.into(),
                state,
                config: json!({ "lr": lr, "optim": { "name": opt } }),
                summary: [("train/loss".to_owned(), lst(loss))].into(),
                updated_at: id,
                ..RunRecordV4::default()
            }
        };
        c.upsert(&run(1, "alpha-moe", RunState::Running, 3e-4, Some(2.0), "adamw"));
        c.upsert(&run(2, "beta", RunState::Finished, 1e-4, Some(f64::NAN), "muon"));
        c.upsert(&run(3, "gamma-MoE", RunState::Failed, 6e-4, None, "adamw"));
        c.upsert(&run(4, "delta", RunState::Running, 3e-4, Some(1.5), "adamw"));
        c
    }

    fn ids(c: &SummaryCache, filter: &str, sort: &str) -> Vec<i64> {
        let q = RunsTableQuery { filter: filter.into(), sort: Some(sort.into()), ..RunsTableQuery::default() };
        let b = c.query(&q).unwrap().batch;
        b.column(0).as_primitive::<arrow_array::types::Int64Type>().values().to_vec()
    }

    #[test]
    fn filters_follow_the_documented_grammar() {
        let c = cache();
        assert_eq!(ids(&c, "lr <= 3e-4 loss < 2.2", "run_id:asc"), [1, 4]);
        assert_eq!(ids(&c, "lr<=3e-4 AND loss<2", "run_id:asc"), [4]);
        assert_eq!(ids(&c, "state:run", "run_id:asc"), [1, 4]);
        assert_eq!(ids(&c, "moe", "run_id:asc"), [1, 3]);
        assert_eq!(ids(&c, "optim.name:MUON", "run_id:asc"), [2]);
        assert_eq!(ids(&c, "config.optim.name=\"adamw\" state!=running", "run_id:asc"), [3]);
        assert_eq!(ids(&c, "train/loss:lst >= 2", "run_id:asc"), [1]);
        assert_eq!(ids(&c, "loss = NaN", "run_id:asc"), [2]);
        assert_eq!(ids(&c, "loss != 2", "run_id:asc"), [4]);
        assert_eq!(ids(&c, "eval/x:lst > 0", "run_id:asc"), [] as [i64; 0]);
    }

    #[test]
    fn missing_then_nan_sort_last_in_both_directions() {
        let c = cache();
        assert_eq!(ids(&c, "", "loss:asc"), [4, 1, 2, 3]);
        assert_eq!(ids(&c, "", "loss:desc"), [1, 4, 2, 3]);
        assert_eq!(ids(&c, "", "lr:desc"), [3, 1, 4, 2]);
        assert_eq!(ids(&c, "", "name:desc"), [3, 4, 2, 1]);
    }

    #[test]
    fn bad_filters_and_columns_are_errors() {
        let c = cache();
        for bad in ["lr <", "< 3", "nope > 1", "lr < abc", "\"open", "state:nope", "lr ! 3"] {
            let q = RunsTableQuery { filter: bad.into(), ..RunsTableQuery::default() };
            assert!(matches!(c.query(&q), Err(Error::Invalid(_))), "{bad}");
        }
        for q in [
            RunsTableQuery { sort: Some("nope:asc".into()), ..RunsTableQuery::default() },
            RunsTableQuery { cols: Some("nope".into()), ..RunsTableQuery::default() },
            RunsTableQuery { cursor: Some("x".into()), ..RunsTableQuery::default() },
        ] {
            assert!(matches!(c.query(&q), Err(Error::Invalid(_))));
        }
    }

    #[test]
    fn pages_and_columns_come_back_typed() {
        let mut c = cache();
        let q = RunsTableQuery {
            sort: Some("run_id:asc".into()),
            limit: Some(3),
            cols: Some("loss_lst,config.optim.name,bpb_ckpt".into()),
            ..RunsTableQuery::default()
        };
        let p = c.query(&q).unwrap();
        assert_eq!((p.total, p.matched, p.next_cursor.as_deref()), (4, 4, Some("3")));
        let loss = p.batch.column_by_name("loss_lst").unwrap().as_primitive::<Float64Type>().clone();
        assert!(loss.value(0) == 2.0 && loss.is_valid(1) && loss.value(1).is_nan() && loss.is_null(2));
        assert_eq!(p.batch.column_by_name("bpb_ckpt").unwrap().null_count(), 3);
        let next = c.query(&RunsTableQuery { cursor: p.next_cursor, ..q }).unwrap();
        assert_eq!((next.batch.num_rows(), next.next_cursor), (1, None));

        c.remove(RunId(4));
        assert_eq!(ids(&c, "", "run_id:asc"), [1, 2, 3]);
    }

    #[test]
    fn live_updates_replace_only_what_changed() {
        let mut c = cache();
        let mut r = RunRecordV4 { id: RunId(3), state: RunState::Running, ..RunRecordV4::default() };
        r.last_step = Some(9);
        c.update_live(&r, &LiveSummary { latest: vec![("train/loss".into(), 0.5)], ..LiveSummary::default() });
        assert_eq!(ids(&c, "loss < 1 step = 9", "run_id:asc"), [3]);
        assert_eq!(ids(&c, "optim.name:adamw", "run_id:asc"), [1, 3, 4]);
    }
}
