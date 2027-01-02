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
        FROZEN_STEPS, Health, LayerCheck, LossCheck, MetricInfo, NanCheck, QueryKind, QueryRequest, RunDetail,
        SpikeCheck, TopSpike,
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

/// Non-gradient auxiliary bias parameters (such as Marin / DeepSeek-V3's auxiliary-loss-free MoE
/// `router_bias` or `e_score_correction_bias`, or standalone `.bias` tensors) legitimately carry
/// zero gradient norm at every step because they are updated via non-gradient rules.
pub(crate) fn is_auxiliary_bias_group(group_key: &str) -> bool {
    group_key.split(['/', '.']).any(|seg| {
        let lower = seg.to_ascii_lowercase();
        lower == "bias" || lower.ends_with("_bias")
    })
}

/// Evaluates per-layer gradient liveness from `(layer, is_auxiliary, moving)` parameter verdicts.
///
/// A layer is dead as soon as any of its primary (non-auxiliary) parameters stopped moving.
/// Auxiliary bias parameters (e.g. `router_bias`) do not mark a layer dead when primary gradient
/// norms in that layer are actively moving, and are only used as a fallback if a layer has no
/// primary gradient metrics at all.
pub(crate) fn check_layers(params: impl IntoIterator<Item = (i32, bool, bool)>) -> Option<LayerCheck> {
    // Per layer: (primary_seen, primary_all_moving, aux_seen, aux_all_moving).
    let mut layers: BTreeMap<i32, (bool, bool, bool, bool)> = BTreeMap::new();
    for (layer, is_aux, moves) in params {
        let entry = layers.entry(layer).or_insert((false, true, false, true));
        if is_aux {
            entry.2 = true;
            entry.3 &= moves;
        } else {
            entry.0 = true;
            entry.1 &= moves;
        }
    }
    if layers.is_empty() {
        return None;
    }
    let dead = layers
        .iter()
        .filter(|&(_, &(prim_seen, prim_ok, _aux_seen, aux_ok))| if prim_seen { !prim_ok } else { !aux_ok })
        .map(|(&l, _)| l)
        .collect();
    Some(LayerCheck { layers: layers.len(), dead })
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
        let t = self.tally(d.run.id, Some(d.snapshot)).await?;
        let number: HashMap<i32, i32> = d.attempts.iter().map(|a| (a.record.id.0, a.record.number)).collect();
        let attempts: BTreeSet<i32> = t.nan_attempts.iter().filter_map(|a| number.get(a).copied()).collect();
        out.nans = NanCheck { count: t.nans as usize, attempts: attempts.into_iter().collect() };
        let top = t.top.and_then(|s| {
            let m = d.metrics.iter().find(|m| m.id.0 == s.metric)?;
            Some(TopSpike { metric: m.name.clone(), step: s.step, value: s.value })
        });
        out.spikes = SpikeCheck { count: t.spikes as usize, top };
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
        let mut layer_of: HashMap<MetricId, (i32, bool)> = HashMap::new();
        for g in d.groups.iter().filter(|g| g.kind == GroupKind::LayerAxis && g.key.contains("grad")) {
            let is_aux = is_auxiliary_bias_group(&g.key);
            layer_of
                .extend(g.metrics.iter().zip(&g.axes).filter_map(|(m, a)| Some((*m, (*a.first()? as i32, is_aux)))));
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
        // Bucket edges may split the window, so a parameter is judged over all of its buckets.
        let mut moving: BTreeMap<i32, bool> = BTreeMap::new();
        for i in (0..metric.len()).filter(|i| count[*i] > 0) {
            let still = min[i] == 0.0 && max[i] == 0.0;
            *moving.entry(metric[i]).or_default() |= !still;
        }
        let verdicts = moving
            .into_iter()
            .filter_map(|(m, moves)| layer_of.get(&MetricId(m)).map(|&(layer, is_aux)| (layer, is_aux, moves)));
        Ok(check_layers(verdicts))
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

    #[test]
    fn auxiliary_bias_classification_and_layer_liveness() {
        assert!(is_auxiliary_bias_group("grad/norm/stacked_blocks.N.mlp.router_bias"));
        assert!(is_auxiliary_bias_group("grad/norm/layers.N.mlp.gate.e_score_correction_bias"));
        assert!(is_auxiliary_bias_group("grad/norm/layers.N.attn.q_proj.bias"));
        assert!(!is_auxiliary_bias_group("grad/norm/stacked_blocks.N.mlp.router"));
        assert!(!is_auxiliary_bias_group("grad/norm/stacked_blocks.N.attn.w_o"));
        assert!(!is_auxiliary_bias_group("grad/norm/stacked_blocks.N.mlp.expert_mlp.w_down"));
        assert!(!is_auxiliary_bias_group("grad/norm/layers.N.mlp.bias_proj"));

        // Marin 535B pattern: all 48 layers have zero router_bias grad while primary projections move.
        let mut params = Vec::new();
        for l in 0..48 {
            params.push((l, false, true)); // attn.w_o moving
            params.push((l, false, true)); // mlp.router moving
            params.push((l, true, false)); // mlp.router_bias == 0.0
        }
        assert_eq!(check_layers(params.clone()), Some(LayerCheck { layers: 48, dead: vec![] }));

        // A genuinely dead primary projection in layer 17 is still caught even when router_bias is present.
        params.push((17, false, false));
        assert_eq!(check_layers(params), Some(LayerCheck { layers: 48, dead: vec![17] }));

        // Fallback: if a run logs ONLY auxiliary bias gradients, a dead layer is still detected.
        let aux_only = (0..4).map(|l| (l, true, l != 2));
        assert_eq!(check_layers(aux_only), Some(LayerCheck { layers: 4, dead: vec![2] }));

        assert_eq!(check_layers(std::iter::empty()), None);
    }

    #[tokio::test]
    async fn marin_zero_router_bias_grad_is_not_reported_as_dead_layers() {
        use crate::store::{Mode, StoreConfig};
        use trk_core::{
            AttemptSpec, FixedCountsBatch, MetricSpec, ScalarColumns, WriterSpec, api::CreateRun, frame::Key,
        };

        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
        let project = store.runs.ensure_project("default", "marin").await.unwrap().id;
        let run = RunId(
            store
                .create_run(project, CreateRun { name: "marin-535b".into(), ..CreateRun::default() })
                .await
                .unwrap()
                .run_id,
        );
        let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
        let writer = store
            .runs
            .register_writer(run, &WriterSpec { label: "rank-0".into(), ..WriterSpec::default() })
            .await
            .unwrap()
            .id
            .0;

        let n_layers = 8;
        let mut specs = vec![MetricSpec::scalar("train/loss")];
        for l in 0..n_layers {
            specs.push(MetricSpec::scalar(format!("grad/norm/stacked_blocks.{l}.attn.w_o")));
            specs.push(MetricSpec::scalar(format!("grad/norm/stacked_blocks.{l}.mlp.router")));
            specs.push(MetricSpec::scalar(format!("grad/norm/stacked_blocks.{l}.mlp.router_bias")));
        }
        let defs = store.runs.intern_metrics(project, &specs).await.unwrap();
        let id_of = |name: &str| defs.iter().find(|d| d.spec.name == name).unwrap().id.0;

        let mut cols = ScalarColumns::default();
        for step in 0..10i64 {
            cols.push(id_of("train/loss"), Some(step), None, None, 2.5 - step as f64 * 0.05);
            for l in 0..n_layers {
                cols.push(id_of(&format!("grad/norm/stacked_blocks.{l}.attn.w_o")), Some(step), None, None, 0.42);
                cols.push(id_of(&format!("grad/norm/stacked_blocks.{l}.mlp.router")), Some(step), None, None, 0.15);
                // Auxiliary-loss-free MoE router bias is updated without gradients -> legitimately 0.0.
                cols.push(id_of(&format!("grad/norm/stacked_blocks.{l}.mlp.router_bias")), Some(step), None, None, 0.0);
            }
        }
        store
            .append_columns(project, run, Key { attempt, writer, seq: 1 }, cols, FixedCountsBatch::default())
            .await
            .unwrap();

        let h = store.health(run, None).await.unwrap();
        assert_eq!(h.layers, Some(LayerCheck { layers: n_layers, dead: vec![] }));

        // Now freeze a primary projection on layer 5 in a new run -> must be flagged dead.
        let bad_run = RunId(
            store
                .create_run(project, CreateRun { name: "marin-dead-l5".into(), ..CreateRun::default() })
                .await
                .unwrap()
                .run_id,
        );
        let bad_att = store.create_attempt(bad_run, AttemptSpec::default()).await.unwrap().attempt_id;
        let bad_writer = store
            .runs
            .register_writer(bad_run, &WriterSpec { label: "rank-0".into(), ..WriterSpec::default() })
            .await
            .unwrap()
            .id
            .0;
        let mut bad_cols = ScalarColumns::default();
        for step in 0..10i64 {
            for l in 0..n_layers {
                let w_o = if l == 5 { 0.0 } else { 0.42 };
                bad_cols.push(id_of(&format!("grad/norm/stacked_blocks.{l}.attn.w_o")), Some(step), None, None, w_o);
                bad_cols.push(id_of(&format!("grad/norm/stacked_blocks.{l}.mlp.router")), Some(step), None, None, 0.15);
                bad_cols.push(
                    id_of(&format!("grad/norm/stacked_blocks.{l}.mlp.router_bias")),
                    Some(step),
                    None,
                    None,
                    0.0,
                );
            }
        }
        store
            .append_columns(
                project,
                bad_run,
                Key { attempt: bad_att, writer: bad_writer, seq: 1 },
                bad_cols,
                FixedCountsBatch::default(),
            )
            .await
            .unwrap();

        let bad_h = store.health(bad_run, None).await.unwrap();
        assert_eq!(bad_h.layers, Some(LayerCheck { layers: n_layers, dead: vec![5] }));
        store.close().await.unwrap();
    }
}
