//! Three very different metric backends: memory with only the required methods, files with precomputed buckets, and SQLite.
use crate::{
    api::*,
    defaults::{merge, single, width},
};
use async_trait::async_trait;
use futures::{
    stream::{self, BoxStream},
    StreamExt,
};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    sync::Mutex,
};
type Key = (AttemptId, WriterId, MetricId);
type Points = BTreeMap<u64, (u64, Value)>;
fn copy(v: &Value) -> Value {
    match v {
        Value::Number(x) => Value::Number(*x),
        Value::Counts(c) => Value::Counts(c.clone()),
    }
}
fn io(e: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(e.to_string())
}
/// Ways to get it wrong on purpose, to prove the shared tests notice.
#[derive(Clone, Copy, PartialEq)]
pub enum Bug {
    None,
    LastArrivalWins,
    WholeBucketsAtRestarts,
    DropNan,
}

fn put(m: &mut BTreeMap<Key, Points>, b: &Batch, bug: Bug) {
    for p in &b.points {
        let s = m.entry((b.attempt, b.writer, p.metric)).or_default();
        if bug == Bug::LastArrivalWins || s.get(&p.at).is_none_or(|x| b.seq >= x.0) {
            s.insert(p.at, (b.seq, copy(&p.value)));
        }
    }
}
fn blocks(m: &BTreeMap<Key, Points>, q: &Select) -> Vec<Result<Block>> {
    let mut o: BTreeMap<(WriterId, MetricId), Block> = BTreeMap::new();
    for p in &q.pieces {
        for ((a, w, me), s) in m {
            if *a == p.attempt
                && q.metrics.as_ref().is_none_or(|x| x.contains(me))
                && q.writers.as_ref().is_none_or(|x| x.contains(w))
            {
                let b = o.entry((*w, *me)).or_insert(Block {
                    writer: *w,
                    metric: *me,
                    at: vec![],
                    values: vec![],
                });
                for (at, (_, v)) in s.range(p.range.clone()) {
                    b.at.push(*at);
                    b.values.push(copy(v))
                }
            }
        }
    }
    o.into_values()
        .filter(|b| !b.at.is_empty())
        .map(Ok)
        .collect()
}

/// Breaks long series into several blocks, as a backend that streams from disk would.
fn split(b: Vec<Result<Block>>) -> Vec<Result<Block>> {
    let mut o = vec![];
    for b in b.into_iter().flatten() {
        let (mut at, mut values) = (b.at, b.values);
        while at.len() > 100 {
            let (a, v) = (at.split_off(100), values.split_off(100));
            o.push(Ok(Block {
                writer: b.writer,
                metric: b.metric,
                at,
                values,
            }));
            (at, values) = (a, v)
        }
        o.push(Ok(Block {
            writer: b.writer,
            metric: b.metric,
            at,
            values,
        }))
    }
    o
}

/// Only the three required methods. Every other answer comes from the defaults.
#[derive(Default)]
pub struct Memory(Mutex<BTreeMap<Key, Points>>);
#[async_trait]
impl MetricStore for Memory {
    async fn append(&self, b: &Batch) -> Result<()> {
        put(&mut self.0.lock().unwrap(), b, Bug::None);
        Ok(())
    }
    fn scan<'a>(&'a self, q: &'a Select) -> BoxStream<'a, Result<Block>> {
        stream::iter(blocks(&self.0.lock().unwrap(), q)).boxed()
    }
    async fn delete(&self, a: AttemptId) -> Result<()> {
        self.0.lock().unwrap().retain(|k, _| k.0 != a);
        Ok(())
    }
}

/// An append log on disk, plus minimum and maximum per 64 positions. Charts read those and use exact values only at the edges.
pub struct Files {
    log: Mutex<fs::File>,
    s: Mutex<(BTreeMap<Key, Points>, BTreeMap<Key, BTreeMap<u64, Bucket>>)>,
    bug: Bug,
}
const L: u64 = 64;
impl Files {
    pub fn open(path: &str, bug: Bug) -> Result<Files> {
        let mut log = fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)
            .map_err(io)?;
        let mut b = vec![];
        log.read_to_end(&mut b).map_err(io)?;
        let f = Files {
            log: Mutex::new(log),
            s: Default::default(),
            bug,
        };
        let mut i = 0;
        let mut u = || {
            let x = b
                .get(i..i + 8)
                .map(|x| u64::from_le_bytes(x.try_into().unwrap()));
            i += 8;
            x
        };
        while let Some(kind) = u() {
            let mut n = || u().ok_or(StoreError::Corrupt("short log".into()));
            let attempt = AttemptId {
                run: n()?,
                number: n()? as u32,
            };
            if kind == 1 {
                f.forget(attempt);
                continue;
            }
            let (writer, seq, c) = (n()? as u32, n()?, n()?);
            let mut points = vec![];
            for _ in 0..c {
                let (metric, at, k) = (n()? as u32, n()?, n()?);
                points.push(Point {
                    metric,
                    at,
                    value: if k == 0 {
                        Value::Number(f64::from_bits(n()?))
                    } else {
                        Value::Counts((1..k).map(|_| n()).collect::<Result<_>>()?)
                    },
                })
            }
            f.apply(&Batch {
                attempt,
                writer,
                seq,
                points,
            })
        }
        Ok(f)
    }
    fn write(&self, w: &[u64]) -> Result<()> {
        let mut l = self.log.lock().unwrap();
        l.write_all(&w.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<_>>())
            .map_err(io)?;
        l.sync_data().map_err(io)
    }
    fn forget(&self, a: AttemptId) {
        let mut s = self.s.lock().unwrap();
        s.0.retain(|k, _| k.0 != a);
        s.1.retain(|k, _| k.0 != a)
    }
    fn apply(&self, b: &Batch) {
        let s = &mut *self.s.lock().unwrap();
        put(&mut s.0, b, self.bug);
        for p in &b.points {
            let k = (b.attempt, b.writer, p.metric);
            let c = p.at / L * L;
            if let Some(x) = exact(&s.0[&k], c..c + L, self.bug) {
                s.1.entry(k).or_default().insert(c, x);
            }
        }
    }
}
fn exact(s: &Points, r: std::ops::Range<u64>, bug: Bug) -> Option<Bucket> {
    let mut o: Option<Bucket> = None;
    for (_, (_, v)) in s.range(r) {
        if let Value::Number(v) = v {
            if bug == Bug::DropNan && v.is_nan() {
                continue;
            }
            match &mut o {
                None => o = Some(single(*v)),
                Some(b) => merge(b, single(*v)),
            }
        }
    }
    o
}
#[async_trait]
impl MetricStore for Files {
    async fn append(&self, b: &Batch) -> Result<()> {
        let mut w = vec![
            0,
            b.attempt.run,
            b.attempt.number as u64,
            b.writer as u64,
            b.seq,
            b.points.len() as u64,
        ];
        for p in &b.points {
            w.extend([p.metric as u64, p.at]);
            match &p.value {
                Value::Number(v) => w.extend([0, v.to_bits()]),
                Value::Counts(c) => {
                    w.push(c.len() as u64 + 1);
                    w.extend(c)
                }
            }
        }
        self.write(&w)?;
        self.apply(b);
        Ok(())
    }
    fn scan<'a>(&'a self, q: &'a Select) -> BoxStream<'a, Result<Block>> {
        stream::iter(split(blocks(&self.s.lock().unwrap().0, q))).boxed()
    }
    async fn delete(&self, a: AttemptId) -> Result<()> {
        self.write(&[1, a.run, a.number as u64])?;
        self.forget(a);
        Ok(())
    }
    async fn chart(&self, q: &Select, max: u32) -> Result<Vec<Chart>> {
        let w = width(q, max);
        let s = self.s.lock().unwrap();
        let mut o: BTreeMap<(WriterId, MetricId), BTreeMap<u64, Bucket>> = BTreeMap::new();
        for p in &q.pieces {
            for ((a, wr, me), pts) in &s.0 {
                if *a != p.attempt
                    || q.metrics.as_ref().is_some_and(|x| !x.contains(me))
                    || q.writers.as_ref().is_some_and(|x| !x.contains(wr))
                {
                    continue;
                }
                let mut add = |at: u64, b: Option<Bucket>| {
                    if let Some(b) = b {
                        o.entry((*wr, *me))
                            .or_default()
                            .entry(at / w * w)
                            .and_modify(|x| merge(x, b))
                            .or_insert(b);
                    }
                };
                if w < L {
                    for (at, (_, v)) in pts.range(p.range.clone()) {
                        if let Value::Number(v) = v {
                            if !(self.bug == Bug::DropNan && v.is_nan()) {
                                add(*at, Some(single(*v)))
                            }
                        }
                    }
                    continue;
                }
                let mut c = p.range.start / L * L;
                while c < p.range.end {
                    let whole = c >= p.range.start && c + L <= p.range.end
                        || self.bug == Bug::WholeBucketsAtRestarts;
                    add(
                        c,
                        if whole {
                            s.1.get(&(*a, *wr, *me)).and_then(|x| x.get(&c)).copied()
                        } else {
                            exact(
                                pts,
                                c.max(p.range.start)..(c + L).min(p.range.end),
                                self.bug,
                            )
                        },
                    );
                    c += L
                }
            }
        }
        Ok(o.into_iter()
            .map(|((writer, metric), b)| Chart {
                writer,
                metric,
                width: w,
                buckets: b.into_iter().collect(),
            })
            .collect())
    }
}

/// One row per value. SQLite turns NaN into NULL, so NULL is read back as NaN.
pub struct Sqlite(Mutex<rusqlite::Connection>);
impl Sqlite {
    pub fn open(path: &str) -> Result<Sqlite> {
        let c = rusqlite::Connection::open(path).map_err(io)?;
        c.execute_batch("pragma journal_mode=wal; pragma synchronous=full; create table if not exists p(run int, num int, writer int, metric int, at int, seq int, v real, counts blob, primary key(run,num,writer,metric,at)) without rowid").map_err(io)?;
        Ok(Sqlite(Mutex::new(c)))
    }
}
fn filter(q: &Select) -> String {
    let l = |v: &[u32]| {
        v.iter()
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    let part = |name: &str, v: &Option<Vec<u32>>| {
        v.as_ref()
            .map(|v| format!(" and {name} in ({})", l(v)))
            .unwrap_or_default()
    };
    format!(
        "run=?1 and num=?2 and at>=?3 and at<?4{}{}",
        part("metric", &q.metrics),
        part("writer", &q.writers)
    )
}
#[async_trait]
impl MetricStore for Sqlite {
    async fn append(&self, b: &Batch) -> Result<()> {
        let mut c = self.0.lock().unwrap();
        let t = c.transaction().map_err(io)?;
        {
            let mut s = t.prepare_cached("insert into p values(?1,?2,?3,?4,?5,?6,?7,?8) on conflict do update set seq=excluded.seq, v=excluded.v, counts=excluded.counts where excluded.seq>=seq").map_err(io)?;
            for p in &b.points {
                let (v, k) = match &p.value {
                    Value::Number(v) => (Some(*v), None),
                    Value::Counts(c) => (
                        None,
                        Some(c.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>()),
                    ),
                };
                s.execute(rusqlite::params![
                    b.attempt.run as i64,
                    b.attempt.number,
                    b.writer,
                    p.metric,
                    p.at as i64,
                    b.seq as i64,
                    v,
                    k
                ])
                .map_err(io)?;
            }
        }
        t.commit().map_err(io)
    }
    fn scan<'a>(&'a self, q: &'a Select) -> BoxStream<'a, Result<Block>> {
        let r = (|| {
            let c = self.0.lock().unwrap();
            let mut o: BTreeMap<(u32, u32), Block> = BTreeMap::new();
            for p in &q.pieces {
                let mut s = c.prepare(&format!("select writer, metric, at, v, counts from p where {} order by writer, metric, at", filter(q))).map_err(io)?;
                let mut r = s
                    .query(rusqlite::params![
                        p.attempt.run as i64,
                        p.attempt.number,
                        p.range.start as i64,
                        p.range.end.min(i64::MAX as u64) as i64
                    ])
                    .map_err(io)?;
                while let Some(r) = r.next().map_err(io)? {
                    let (writer, metric): (u32, u32) =
                        (r.get(0).map_err(io)?, r.get(1).map_err(io)?);
                    let b = o.entry((writer, metric)).or_insert(Block {
                        writer,
                        metric,
                        at: vec![],
                        values: vec![],
                    });
                    b.at.push(r.get::<_, i64>(2).map_err(io)? as u64);
                    b.values
                        .push(match r.get::<_, Option<Vec<u8>>>(4).map_err(io)? {
                            Some(c) => Value::Counts(
                                c.chunks_exact(8)
                                    .map(|x| u64::from_le_bytes(x.try_into().unwrap()))
                                    .collect(),
                            ),
                            None => Value::Number(
                                r.get::<_, Option<f64>>(3).map_err(io)?.unwrap_or(f64::NAN),
                            ),
                        })
                }
            }
            Ok(o)
        })();
        stream::iter(match r {
            Ok(o) => o.into_values().map(Ok).collect::<Vec<_>>(),
            Err(e) => vec![Err(e)],
        })
        .boxed()
    }
    async fn delete(&self, a: AttemptId) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .execute(
                "delete from p where run=?1 and num=?2",
                rusqlite::params![a.run as i64, a.number],
            )
            .map_err(io)?;
        Ok(())
    }
    async fn chart(&self, q: &Select, max: u32) -> Result<Vec<Chart>> {
        let w = width(q, max);
        let c = self.0.lock().unwrap();
        let mut o: BTreeMap<(u32, u32), BTreeMap<u64, Bucket>> = BTreeMap::new();
        for p in &q.pieces {
            let f = filter(q);
            let mut s = c.prepare(&format!("select g.writer, g.metric, g.b, g.lo, g.hi, g.n, g.good, l.v from (select writer, metric, at/{w}*{w} b, min(v) lo, max(v) hi, count(*) n, count(v) good, max(at) m from p where {f} and counts is null group by 1,2,3) g join p l on l.run=?1 and l.num=?2 and l.writer=g.writer and l.metric=g.metric and l.at=g.m order by 1,2,3")).map_err(io)?;
            let mut r = s
                .query(rusqlite::params![
                    p.attempt.run as i64,
                    p.attempt.number,
                    p.range.start as i64,
                    p.range.end.min(i64::MAX as u64) as i64
                ])
                .map_err(io)?;
            while let Some(r) = r.next().map_err(io)? {
                let g = |i| {
                    r.get::<_, Option<f64>>(i)
                        .map(|x| x.unwrap_or(f64::NAN))
                        .map_err(io)
                };
                let n: i64 = r.get(5).map_err(io)?;
                let b = Bucket {
                    min: g(3)?,
                    max: g(4)?,
                    last: g(7)?,
                    count: n as u64,
                    nan: (n - r.get::<_, i64>(6).map_err(io)?) as u64,
                };
                o.entry((r.get(0).map_err(io)?, r.get(1).map_err(io)?))
                    .or_default()
                    .entry(r.get::<_, i64>(2).map_err(io)? as u64)
                    .and_modify(|x| merge(x, b))
                    .or_insert(b);
            }
        }
        Ok(o.into_iter()
            .map(|((writer, metric), b)| Chart {
                writer,
                metric,
                width: w,
                buckets: b.into_iter().collect(),
            })
            .collect())
    }
}
