//! Active Fleet triage helpers for Screen 1 (`[Active Fleet]` morning-coffee preset).

use std::cmp::Ordering;
use trk_core::{NULL, RunState};
use trk_viz_data::RunsTable;

/// MFU drop relative to a run's peak above which the cell turns amber.
pub const MFU_DROP_WARN: f64 = 0.10;

/// Aggregate health of the active fleet shown in Screen 1's inline triage strip.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FleetSummary {
    pub active: usize,
    pub healthy: usize,
    pub stale: usize,
    pub with_spikes: usize,
    pub with_nans: usize,
    /// Mean MFU as a percentage (`0.0..=100.0`).
    pub avg_mfu: Option<f64>,
    /// Mean signed difference in MFU percentage points vs each run's own peak (`cur - peak`).
    pub delta_vs_peak_pp: Option<f64>,
}

/// Scale factor (`100.0` for `[0..=1]` ratios, `1.0` for `[0..=100]` percentages) chosen once per
/// run using its peak MFU so a collapse below `1.0%` in a percentage-logged run is never rescaled.
#[inline]
pub fn mfu_scale(cur: f64, peak: Option<f64>) -> f64 {
    let reference = peak.filter(|v| v.is_finite() && *v > 0.0).map_or(cur, |p| p.max(cur));
    if (0.0..=1.0).contains(&reference) { 100.0 } else { 1.0 }
}

/// Converts a row's current MFU value into percentage points using the run's consistent scale.
#[inline]
pub fn mfu_percent(table: &RunsTable, row: usize) -> Option<f64> {
    let cur = table.number("mfu", row).filter(|v| v.is_finite())?;
    let peak = table.number("mfu_max", row);
    Some(cur * mfu_scale(cur, peak))
}

/// Fractional drop from a run's peak MFU (`(peak - cur) / peak`, clamped at `>= 0.0`).
pub fn mfu_drop_pct(table: &RunsTable, row: usize) -> Option<f64> {
    let cur = table.number("mfu", row).filter(|v| v.is_finite())?;
    let peak = table.number("mfu_max", row).filter(|v| v.is_finite() && *v > 0.0)?;
    Some(((peak - cur) / peak).max(0.0))
}

/// Time since data was last visible in milliseconds for a row, or `None` when absent.
#[inline]
pub fn hb_age_ms(table: &RunsTable, row: usize, now_ms: i64) -> Option<i64> {
    let seen = table.last_visible_ms[row];
    (seen != NULL).then(|| (now_ms - seen).max(0))
}

/// Summarizes the currently active (`RunState::Running`) rows shown in the table.
pub fn summarize(table: &RunsTable, rows: &[u32], now_ms: i64) -> FleetSummary {
    let mut out = FleetSummary::default();
    let (mut mfu_sum, mut mfu_n) = (0.0, 0usize);
    let (mut delta_sum, mut delta_n) = (0.0, 0usize);
    for &r in rows {
        let r = r as usize;
        if table.state[r] != RunState::Running {
            continue;
        }
        out.active += 1;
        let stale = table.is_stale(r, now_ms);
        let spikes = table.spikes[r] > 0;
        let nans = table.nans[r] > 0;
        if stale {
            out.stale += 1;
        }
        if spikes {
            out.with_spikes += 1;
        }
        if nans {
            out.with_nans += 1;
        }
        if !stale && !spikes && !nans {
            out.healthy += 1;
        }
        if let Some(cur) = table.number("mfu", r).filter(|v| v.is_finite()) {
            let peak = table.number("mfu_max", r).filter(|v| v.is_finite() && *v > 0.0);
            let scale = mfu_scale(cur, peak);
            let cur_pct = cur * scale;
            mfu_sum += cur_pct;
            mfu_n += 1;
            if let Some(peak) = peak {
                delta_sum += cur_pct - peak * scale;
                delta_n += 1;
            }
        }
    }
    if mfu_n > 0 {
        out.avg_mfu = Some(mfu_sum / mfu_n as f64);
    }
    if delta_n > 0 {
        out.delta_vs_peak_pp = Some(delta_sum / delta_n as f64);
    }
    out
}

/// Orders active fleet rows by anomaly severity (NaNs → spikes) → staleness (stale age desc) →
/// MFU drop (warn tier then drop desc) → non-stale age desc → run order.
pub fn triage_sort(table: &RunsTable, rows: &mut [u32], now_ms: i64) {
    rows.sort_by(|&a, &b| {
        let (ra, rb) = (a as usize, b as usize);
        let stale_a = table.is_stale(ra, now_ms);
        let stale_b = table.is_stale(rb, now_ms);
        let age = |r: usize| hb_age_ms(table, r, now_ms).unwrap_or(-1);
        let drop = |r: usize| mfu_drop_pct(table, r);
        (table.nans[rb] > 0)
            .cmp(&(table.nans[ra] > 0))
            .then_with(|| table.nans[rb].cmp(&table.nans[ra]))
            .then_with(|| (table.spikes[rb] > 0).cmp(&(table.spikes[ra] > 0)))
            .then_with(|| table.spikes[rb].cmp(&table.spikes[ra]))
            .then_with(|| stale_b.cmp(&stale_a))
            .then_with(|| if stale_a && stale_b { age(rb).cmp(&age(ra)) } else { Ordering::Equal })
            .then_with(|| {
                let warn = |r: usize| drop(r).is_some_and(|d| d > MFU_DROP_WARN);
                warn(rb).cmp(&warn(ra))
            })
            .then_with(|| drop(rb).unwrap_or(-1.0).partial_cmp(&drop(ra).unwrap_or(-1.0)).unwrap_or(Ordering::Equal))
            .then_with(|| age(rb).cmp(&age(ra)))
            .then_with(|| a.cmp(&b))
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
    use std::sync::Arc;

    fn sample_table(now_ms: i64) -> RunsTable {
        let cols: Vec<(&str, ArrayRef)> = vec![
            ("run_id", Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))),
            ("name", Arc::new(StringArray::from(vec!["healthy", "mfu-drop", "stale-run", "nan-run", "done-run"]))),
            ("state", Arc::new(StringArray::from(vec!["running", "running", "running", "running", "finished"]))),
            ("step", Arc::new(Int64Array::from(vec![100, 100, 100, 100, 100]))),
            ("spike_count", Arc::new(Int32Array::from(vec![0, 0, 0, 2, 0]))),
            ("nan_count", Arc::new(Int32Array::from(vec![0, 0, 0, 1, 0]))),
            (
                "last_visible_ms",
                // Healthy run is slightly older (1.3s) than mfu-drop (0.4s); mfu-drop must still win.
                Arc::new(Int64Array::from(vec![
                    now_ms - 1_300,
                    now_ms - 400,
                    now_ms - 45_000,
                    now_ms - 2_000,
                    now_ms - 90_000,
                ])),
            ),
            ("mfu", Arc::new(Float64Array::from(vec![Some(0.49), Some(0.10), Some(0.46), Some(0.47), Some(0.50)]))),
            ("mfu_max", Arc::new(Float64Array::from(vec![Some(0.50), Some(0.50), Some(0.48), Some(0.50), Some(0.50)]))),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(cols.into_iter().map(|(n, a)| (n, a, true))).unwrap();
        RunsTable::decode(&batch, 5).unwrap()
    }

    #[test]
    fn triage_sort_surfaces_nans_then_stale_then_mfu_drops_regardless_of_fresh_age() {
        let now = 1_000_000;
        let t = sample_table(now);
        let mut rows = vec![0, 1, 2, 3];
        triage_sort(&t, &mut rows, now);
        let names: Vec<_> = rows.iter().map(|&r| t.name(r as usize)).collect();
        assert_eq!(names, ["nan-run", "stale-run", "mfu-drop", "healthy"]);
    }

    #[test]
    fn summary_ignores_non_running_rows_and_uses_consistent_mfu_scale() {
        let now = 1_000_000;
        let t = sample_table(now);
        let s = summarize(&t, &[0, 1, 2, 3, 4], now);
        assert_eq!((s.active, s.healthy, s.stale, s.with_spikes, s.with_nans), (4, 2, 1, 1, 1));
        assert!((s.avg_mfu.unwrap() - 38.0).abs() < 0.01);
        assert!(s.delta_vs_peak_pp.unwrap() < -10.0);

        // Percentage-scaled run collapsing from 48.2% down to 0.9% must stay 0.9%, not 90.0%.
        assert!((0.9 * mfu_scale(0.9, Some(48.2)) - 0.9).abs() < 1e-9);
        assert!((0.482 * mfu_scale(0.482, Some(0.50)) - 48.2).abs() < 1e-9);
    }
}
