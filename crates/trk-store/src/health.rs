//! Looks for the failures that raise no error: NaNs, spikes, a loss that stopped moving, layers
//! that no longer learn, and steps that never arrived.

use crate::store::Store;
use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};
use trk_core::{
    Clock, Error, MetricId, MetricKind, Result, RunId, ViewMode,
    api::{
        FROZEN_STEPS, Health, LayerCheck, LossCheck, MAX_FIND, MetricInfo, NanCheck, QueryKind, QueryRequest,
        RunDetail, Spike, SpikeCheck, Test, TopSpike,
    },
    fold::GroupKind,
    ingest::MetricRef,
};

/// Names the loss goes by, most likely first.
const LOSS: [&str; 5] = ["train/loss", "loss", "loss/avg", "train/ce_loss", "train/cross_entropy_loss"];
/// How far back gradients are read. Sparse logging every 128 steps still leaves 16 samples.
const GRADIENTS_OVER: i64 = 2048;
/// Buckets the search for missing steps divides a run into.
const PULSE: u32 = 4096;

struct Table(RecordBatch);

impl Table {
    fn get(&self, name: &str) -> Result<&arrow_array::ArrayRef> {
        self.0.column_by_name(name).ok_or_else(|| Error::Corrupt(format!("a result has no '{name}' column")))
    }
    fn i32(&self, name: &str) -> Result<&[i32]> {
        let a = self.get(name)?.as_primitive_opt::<Int32Type>();
        a.map(|a| &a.values()[..]).ok_or_else(|| Error::Corrupt(format!("'{name}' is not a 32-bit integer")))
    }
    fn i64(&self, name: &str) -> Result<&[i64]> {
        let a = self.get(name)?.as_primitive_opt::<Int64Type>();
        a.map(|a| &a.values()[..]).ok_or_else(|| Error::Corrupt(format!("'{name}' is not a 64-bit integer")))
    }
    /// NULL becomes NaN.
    fn f64(&self, name: &str) -> Result<Vec<f64>> {
        let a = self.get(name)?;
        Ok(if let Some(v) = a.as_primitive_opt::<Float64Type>() {
            (0..v.len()).map(|i| if v.is_null(i) { f64::NAN } else { v.value(i) }).collect()
        } else {
            let v = a.as_primitive_opt::<Float32Type>();
            let v = v.ok_or_else(|| Error::Corrupt(format!("'{name}' does not hold floats")))?;
            (0..v.len()).map(|i| if v.is_null(i) { f64::NAN } else { f64::from(v.value(i)) }).collect()
        })
    }
}

/// Mean and standard deviation. NaNs are counted elsewhere.
fn spread(values: impl Iterator<Item = f64> + Clone) -> (f64, f64, usize) {
    let finite = values.filter(|v| v.is_finite());
    let n = finite.clone().count();
    let mean = finite.clone().sum::<f64>() / n.max(1) as f64;
    let variance = finite.map(|v| (v - mean) * (v - mean)).sum::<f64>() / n.max(1) as f64;
    (mean, variance.sqrt(), n)
}

/// Whether the last [`FROZEN_STEPS`] of a loss are all the same number. `None` if they are not all
/// there yet.
pub(crate) fn frozen(steps: &[i64], values: &[f64]) -> Option<(f64, usize, bool)> {
    let (first, last) = (*steps.first()?, *steps.last()?);
    let (mean, sigma, n) = spread(values.iter().copied());
    // One in ten for runs that do not log every step.
    (n >= 3 && last - first >= FROZEN_STEPS * 9 / 10).then_some((sigma, n, sigma <= mean.abs() * 1e-12))
}

/// Stretches without a single sample. `buckets` holds the first step and sample count of every
/// bucket that has any, `width` steps each. A metric logged less often than once per bucket leaves
/// empty ones, and only a gap longer than that rhythm counts. `[first, last]` steps, inclusive.
pub(crate) fn gaps(buckets: &[(i64, i64)], width: i64) -> Vec<[i64; 2]> {
    let mut apart: Vec<i64> = buckets.windows(2).map(|w| w[1].0 - w[0].0).collect();
    if apart.is_empty() {
        return vec![];
    }
    let mid = apart.len() / 2;
    let rhythm = *apart.select_nth_unstable(mid).1;
    let long = |w: &&[(i64, i64)]| w[1].0 - w[0].0 > (rhythm * 5 / 2).max(width);
    buckets.windows(2).filter(long).map(|w| [w[0].0 + width, w[1].0 - 1]).collect()
}

impl Store {
    /// Checks what the `lineage` view shows at `snapshot`, or now. Done once per snapshot.
    pub async fn health(&self, run: RunId, snapshot: Option<i64>) -> Result<Health> {
        let head = self.metrics.head(run).await?;
        let d = self.run_detail_at(run, snapshot).await?;
        // Editing a run's history changes what is checked without a new snapshot.
        let key = (run, d.snapshot, d.lineage_epoch, ViewMode::Lineage);
        let known = match self.cache.then(|| self.healths.get(&key)).flatten() {
            Some(h) => h,
            None => {
                let h = Arc::new(self.examine(&d).await?);
                if self.cache {
                    self.healths.insert(key, h.clone());
                }
                h
            }
        };
        Ok(Health { live: d.snapshot == head, ..(*known).clone() })
    }

    async fn examine(&self, d: &RunDetail) -> Result<Health> {
        let mut out = Health { run: d.run.name.clone(), snapshot: d.snapshot, ..Health::default() };
        self.anomalies(d, &mut out).await?;
        let last = d.metrics.iter().filter(|m| m.clock == Clock::Step).map(|m| m.last).max();
        let Some(last) = last else { return Ok(out) };
        let loss = LOSS.iter().find_map(|n| d.metrics.iter().find(|m| m.name == *n && m.kind == MetricKind::Scalar));
        if let Some(m) = loss {
            out.loss = self.loss(d, m, last).await?;
        }
        out.layers = self.layers(d, last).await?;
        // The metric with the most samples has the finest rhythm.
        let steady = |m: &&MetricInfo| m.kind == MetricKind::Scalar && m.clock == Clock::Step;
        let pulse =
            loss.or_else(|| d.metrics.iter().filter(steady).max_by_key(|m| m.samples / i64::from(m.writers.max(1))));
        if let Some(m) = pulse {
            let q = QueryRequest { max_buckets: PULSE, ..question(d, QueryKind::Bands, vec![m.id]) };
            let a = self.query(d.run.id, &q).await?.1;
            let t = Table(a.batch);
            let buckets: Vec<(i64, i64)> =
                t.i64("bucket")?.iter().copied().zip(t.i64("count")?.iter().copied()).filter(|b| b.1 > 0).collect();
            out.gaps = gaps(&buckets, a.width);
        }
        Ok(out)
    }

    async fn anomalies(&self, d: &RunDetail, out: &mut Health) -> Result<()> {
        let mut q = question(d, QueryKind::Find, vec![]);
        q.test = Some(Test::Anomaly(Spike::default()));
        q.limit = Some(MAX_FIND);
        let t = Table(self.query(d.run.id, &q).await?.1.batch);
        let nan = t.get("is_nan")?.as_boolean_opt().ok_or_else(|| Error::Corrupt("'is_nan' is not a flag".into()))?;
        let (metric, step, attempt, value) = (t.i32("metric")?, t.i64("step")?, t.i32("attempt")?, t.f64("value")?);
        let number: HashMap<i32, i32> = d.attempts.iter().map(|a| (a.record.id.0, a.record.number)).collect();
        let (nans, spikes): (Vec<usize>, Vec<usize>) = (0..step.len()).partition(|i| nan.value(*i));
        let attempts: BTreeSet<i32> = nans.iter().filter_map(|i| number.get(&attempt[*i]).copied()).collect();
        out.nans = NanCheck { count: nans.len(), attempts: attempts.into_iter().collect() };
        let top = spikes.iter().copied().max_by(|a, b| value[*a].total_cmp(&value[*b])).and_then(|i| {
            let m = d.metrics.iter().find(|m| m.id.0 == metric[i])?;
            Some(TopSpike { metric: m.name.clone(), step: step[i], value: value[i] })
        });
        out.spikes = SpikeCheck { count: spikes.len(), top };
        Ok(())
    }

    async fn loss(&self, d: &RunDetail, m: &MetricInfo, last: i64) -> Result<Option<LossCheck>> {
        // One rank is enough: all of them see the same model.
        let own = |w: &&trk_core::api::WriterInfo| w.record.run == d.run.id;
        let mut ranks: Vec<_> = d.writers.iter().filter(own).collect();
        ranks.sort_by_key(|w| (w.record.spec.rank.unwrap_or(i32::MAX), w.record.id));
        for w in ranks.iter().take(2) {
            let q = QueryRequest {
                writers: Some(vec![w.canonical]),
                step_range: Some([(last - FROZEN_STEPS).max(0), last + 1]),
                ..question(d, QueryKind::Scan, vec![m.id])
            };
            let t = Table(self.query(d.run.id, &q).await?.1.batch);
            if t.0.num_rows() == 0 {
                continue;
            }
            let steps: Vec<i64> = t.i64("step")?.to_vec();
            return Ok(frozen(&steps, &t.f64("value")?).map(|(sigma, samples, frozen)| LossCheck {
                metric: m.name.clone(),
                sigma,
                samples,
                frozen,
            }));
        }
        Ok(None)
    }

    async fn layers(&self, d: &RunDetail, last: i64) -> Result<Option<LayerCheck>> {
        let mut layer_of: HashMap<MetricId, i32> = HashMap::new();
        for g in d.groups.iter().filter(|g| g.kind == GroupKind::LayerAxis && g.key.contains("grad")) {
            layer_of.extend(g.metrics.iter().zip(&g.axes).filter_map(|(m, a)| Some((*m, *a.first()? as i32))));
        }
        let scalar = |m: &MetricInfo| m.kind == MetricKind::Scalar && m.clock == Clock::Step;
        let recent = d.metrics.iter().filter(|m| scalar(m) && layer_of.contains_key(&m.id));
        let metrics: Vec<MetricId> = recent.map(|m| m.id).collect();
        if metrics.is_empty() {
            return Ok(None);
        }
        let q = QueryRequest {
            step_range: Some([(last - GRADIENTS_OVER).max(0), last + 1]),
            max_buckets: 1,
            ..question(d, QueryKind::Bands, metrics)
        };
        let t = Table(self.query(d.run.id, &q).await?.1.batch);
        let (metric, min, max, count) = (t.i32("metric")?, t.f64("min")?, t.f64("max")?, t.i64("count")?);
        // A layer is dead as soon as one of its parameters stopped moving. Bucket edges may split
        // the window, so a parameter is judged over all of its buckets.
        let mut moving: BTreeMap<i32, bool> = BTreeMap::new();
        for i in (0..metric.len()).filter(|i| count[*i] > 0) {
            let still = min[i] == 0.0 && max[i] == 0.0;
            *moving.entry(metric[i]).or_default() |= !still;
        }
        let mut layers: BTreeMap<i32, bool> = BTreeMap::new();
        for (m, moves) in moving {
            if let Some(l) = layer_of.get(&MetricId(m)) {
                *layers.entry(*l).or_insert(true) &= moves;
            }
        }
        let dead = layers.iter().filter(|(_, moves)| !**moves).map(|(l, _)| *l).collect();
        Ok((!layers.is_empty()).then_some(LayerCheck { layers: layers.len(), dead }))
    }
}

fn question(d: &RunDetail, kind: QueryKind, metrics: Vec<MetricId>) -> QueryRequest {
    QueryRequest {
        snapshot: Some(d.snapshot),
        metrics: metrics.into_iter().map(|m| MetricRef::Id(m.0)).collect(),
        ..QueryRequest::new(kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_loss_is_frozen_only_when_it_repeats_itself() {
        let steps: Vec<i64> = (0..501).collect();
        let flat = vec![1.8421; 501];
        let (sigma, n, is) = frozen(&steps, &flat).unwrap();
        assert!(is && n == 501 && sigma < 1e-12);
        let moving: Vec<f64> = steps.iter().map(|s| 1.8 + 0.01 * (*s % 3) as f64).collect();
        let (sigma, _, is) = frozen(&steps, &moving).unwrap();
        assert!(!is && (0.007..0.009).contains(&sigma), "{sigma}");
        // One sample that moved is enough. A NaN is no movement.
        let mut one = flat.clone();
        one[250] = 1.8422;
        assert!(!frozen(&steps, &one).unwrap().2);
        one[250] = f64::NAN;
        assert!(frozen(&steps, &one).unwrap().2);
        // Too little to tell.
        assert!(frozen(&steps[..200], &flat[..200]).is_none());
        assert!(frozen(&[], &[]).is_none());
        assert!(frozen(&steps, &vec![f64::NAN; 501]).is_none());
    }

    #[test]
    fn gaps_are_longer_than_the_rhythm() {
        let every = |s: &[i64]| s.iter().map(|s| (*s, 1)).collect::<Vec<_>>();
        assert!(gaps(&every(&[0, 8, 16, 24]), 8).is_empty());
        assert_eq!(gaps(&every(&[0, 8, 40, 48, 56]), 8), [[16, 39]]);
        // Logged every 64 steps, so seven of eight buckets are empty.
        assert!(gaps(&every(&[0, 64, 128, 192]), 8).is_empty());
        assert_eq!(gaps(&every(&[0, 64, 128, 512, 576]), 8), [[136, 511]]);
        assert!(gaps(&[], 8).is_empty() && gaps(&every(&[5]), 8).is_empty());
    }
}
