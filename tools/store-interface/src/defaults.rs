//! Working versions of every optional method, built only on `scan`. These define the right answer.
use crate::api::*;
use futures::TryStreamExt;
use std::collections::BTreeMap;

/// The narrowest power of two that covers the selection in at most `max` buckets.
pub fn width(s: &Select, max: u32) -> u64 {
    let (Some(a), Some(b)) = (s.pieces.first(), s.pieces.last()) else {
        return 1;
    };
    let (a, b) = (a.range.start, b.range.end.max(a.range.start + 1) - 1);
    let mut w = 1;
    while b / w - a / w + 1 > max.max(1) as u64 {
        w *= 2
    }
    w
}
/// Adds a later bucket to an earlier one.
pub fn merge(a: &mut Bucket, b: Bucket) {
    a.min = a.min.min(b.min);
    a.max = a.max.max(b.max);
    a.last = b.last;
    a.count += b.count;
    a.nan += b.nan
}
pub fn single(v: f64) -> Bucket {
    Bucket {
        min: v,
        max: v,
        last: v,
        count: 1,
        nan: v.is_nan() as u64,
    }
} // f64::min and max skip NaN
async fn numbers<S: MetricStore + ?Sized>(
    s: &S,
    q: &Select,
    mut f: impl FnMut(WriterId, MetricId, u64, f64),
) -> Result<()> {
    let mut b = s.scan(q);
    while let Some(b) = b.try_next().await? {
        for (at, v) in b.at.iter().zip(&b.values) {
            if let Value::Number(v) = v {
                f(b.writer, b.metric, *at, *v)
            }
        }
    }
    Ok(())
}

pub async fn contents<S: MetricStore + ?Sized>(
    s: &S,
    attempt: AttemptId,
) -> Result<Vec<MetricInfo>> {
    let q = Select {
        pieces: vec![Piece {
            attempt,
            range: 0..u64::MAX,
        }],
        metrics: None,
        writers: None,
    };
    let mut m: BTreeMap<MetricId, (MetricInfo, WriterId)> = BTreeMap::new();
    let mut b = s.scan(&q);
    while let Some(b) = b.try_next().await? {
        let (Some(first), Some(last)) = (b.at.first(), b.at.last()) else {
            continue;
        };
        let e = m.entry(b.metric).or_insert((
            MetricInfo {
                metric: b.metric,
                histogram: matches!(b.values[0], Value::Counts(_)),
                writers: 1,
                first: *first,
                last: *last,
            },
            b.writer,
        ));
        if e.1 != b.writer {
            e.0.writers += 1;
            e.1 = b.writer
        }
        e.0.first = e.0.first.min(*first);
        e.0.last = e.0.last.max(*last)
    }
    Ok(m.into_values().map(|x| x.0).collect())
}
pub async fn chart<S: MetricStore + ?Sized>(s: &S, q: &Select, max: u32) -> Result<Vec<Chart>> {
    let w = width(q, max);
    let mut m: BTreeMap<_, BTreeMap<u64, Bucket>> = BTreeMap::new();
    numbers(s, q, |wr, me, at, v| {
        m.entry((wr, me))
            .or_default()
            .entry(at / w * w)
            .and_modify(|b| merge(b, single(v)))
            .or_insert(single(v));
    })
    .await?;
    Ok(m.into_iter()
        .map(|((writer, metric), b)| Chart {
            writer,
            metric,
            width: w,
            buckets: b.into_iter().collect(),
        })
        .collect())
}
pub async fn bands<S: MetricStore + ?Sized>(s: &S, q: &Select, max: u32) -> Result<Vec<Bands>> {
    let mut m: BTreeMap<MetricId, BTreeMap<u64, (f64, f64, Vec<f64>)>> = BTreeMap::new();
    for c in s.chart(q, max).await? {
        for (at, b) in c.buckets {
            let e =
                m.entry(c.metric)
                    .or_default()
                    .entry(at)
                    .or_insert((f64::NAN, f64::NAN, vec![]));
            e.0 = e.0.min(b.min);
            e.1 = e.1.max(b.max);
            if !b.last.is_nan() {
                e.2.push(b.last)
            }
        }
    }
    Ok(m.into_iter()
        .map(|(metric, b)| Bands {
            metric,
            width: width(q, max),
            buckets: b
                .into_iter()
                .map(|(at, (lo, hi, mut l))| {
                    l.sort_by(f64::total_cmp);
                    (
                        at,
                        [
                            lo,
                            if l.is_empty() {
                                f64::NAN
                            } else {
                                l[(l.len() - 1) / 2]
                            },
                            hi,
                        ],
                    )
                })
                .collect(),
        })
        .collect())
}
pub async fn heatmap<S: MetricStore + ?Sized>(s: &S, q: &Select, max: u32) -> Result<Vec<Heatmap>> {
    let w = width(q, max);
    let mut m: BTreeMap<_, BTreeMap<u64, Vec<u64>>> = BTreeMap::new();
    let mut b = s.scan(q);
    while let Some(b) = b.try_next().await? {
        for (at, v) in b.at.iter().zip(&b.values) {
            if let Value::Counts(c) = v {
                let e = m
                    .entry((b.writer, b.metric))
                    .or_default()
                    .entry(at / w * w)
                    .or_default();
                e.resize(e.len().max(c.len()), 0);
                for (e, c) in e.iter_mut().zip(c) {
                    *e += c
                }
            }
        }
    }
    Ok(m.into_iter()
        .map(|((writer, metric), b)| Heatmap {
            writer,
            metric,
            width: w,
            buckets: b.into_iter().collect(),
        })
        .collect())
}
pub async fn find<S: MetricStore + ?Sized>(
    s: &S,
    q: &Select,
    t: Test,
    limit: usize,
) -> Result<Vec<Hit>> {
    let mut o = vec![];
    numbers(s, q, |writer, metric, at, value| {
        if o.len() < limit
            && match t {
                Test::Above(x) => value > x,
                Test::Below(x) => value < x,
                Test::NotANumber => value.is_nan(),
            }
        {
            o.push(Hit {
                writer,
                metric,
                at,
                value,
            })
        }
    })
    .await?;
    Ok(o)
}
pub async fn latest<S: MetricStore + ?Sized>(
    s: &S,
    runs: &[Vec<Piece>],
    metric: MetricId,
) -> Result<Vec<Option<f64>>> {
    let mut o = vec![];
    for r in runs {
        let q = Select {
            pieces: r
                .iter()
                .map(|p| Piece {
                    attempt: p.attempt,
                    range: p.range.clone(),
                })
                .collect(),
            metrics: Some(vec![metric]),
            writers: None,
        };
        let mut best: Option<(u64, f64)> = None;
        numbers(s, &q, |_, _, at, v| {
            if best.is_none_or(|b| at > b.0) {
                best = Some((at, v))
            }
        })
        .await?;
        o.push(best.map(|b| b.1))
    }
    Ok(o)
}
pub async fn timeline<S: TraceStore + ?Sized>(
    s: &S,
    q: &TraceSelect,
    shortest: u64,
) -> Result<Vec<TraceEvent>> {
    let mut o: Vec<TraceEvent> = s.scan(q).try_concat().await?;
    o.retain(|e| e.dur_ns >= shortest);
    Ok(o)
}
pub async fn flame_graph<S: TraceStore + ?Sized>(s: &S, q: &TraceSelect) -> Result<Vec<Frame>> {
    let mut m: BTreeMap<String, u64> = BTreeMap::new();
    let mut b = s.scan(q);
    while let Some(b) = b.try_next().await? {
        for e in b {
            *m.entry(e.path).or_default() += e.self_ns
        }
    }
    Ok(m.into_iter()
        .map(|(path, self_ns)| Frame { path, self_ns })
        .collect())
}
