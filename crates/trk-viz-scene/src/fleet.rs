//! Active Fleet triage helpers for Screen 1 (`[Active Fleet]` morning-coffee preset).

use std::cmp::Ordering;
use trk_core::NULL;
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
    pub delta_vs_peak_pct: Option<f64>,
}

/// Converts either a fraction (`0.482`) or a percentage (`48.2`) into percentage points.
#[inline]
pub fn mfu_percent(v: f64) -> f64 {
    if (0.0..=1.0).contains(&v) { v * 100.0 } else { v }
}

/// Fractional drop from a run's peak MFU (`(peak - cur) / peak`, clamped at `>= 0.0`).
pub fn mfu_drop_pct(table: &RunsTable, row: usize) -> Option<f64> {
    let cur = table.number("mfu", row).filter(|v| v.is_finite())?;
    let peak = table.number("mfu_max", row).filter(|v| v.is_finite() && *v > 0.0)?;
    Some(((peak - cur) / peak).max(0.0))
}

/// Heartbeat age in milliseconds for a row, or `None` when no heartbeat was recorded.
#[inline]
pub fn hb_age_ms(table: &RunsTable, row: usize, now_ms: i64) -> Option<i64> {
    let seen = table.last_visible_ms[row];
    (seen != NULL).then(|| (now_ms - seen).max(0))
}

/// Summarizes the currently displayed fleet rows.
pub fn summarize(table: &RunsTable, rows: &[u32], now_ms: i64) -> FleetSummary {
    let mut out = FleetSummary { active: rows.len(), ..FleetSummary::default() };
    let (mut mfu_sum, mut mfu_n) = (0.0, 0usize);
    let (mut delta_sum, mut delta_n) = (0.0, 0usize);
    for &r in rows {
        let r = r as usize;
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
            let cur_pct = mfu_percent(cur);
            mfu_sum += cur_pct;
            mfu_n += 1;
            if let Some(peak) = table.number("mfu_max", r).filter(|v| v.is_finite() && *v > 0.0) {
                delta_sum += cur_pct - mfu_percent(peak);
                delta_n += 1;
            }
        }
    }
    if mfu_n > 0 {
        out.avg_mfu = Some(mfu_sum / mfu_n as f64);
    }
    if delta_n > 0 {
        out.delta_vs_peak_pct = Some(delta_sum / delta_n as f64);
    }
    out
}

/// Orders active fleet rows by anomaly severity (NaNs → spikes) → staleness / HB age → MFU drop → id.
pub fn triage_sort(table: &RunsTable, rows: &mut [u32], now_ms: i64) {
    rows.sort_by(|&a, &b| {
        let (ra, rb) = (a as usize, b as usize);
        let nan_a = table.nans[ra];
        let nan_b = table.nans[rb];
        (nan_b > 0)
            .cmp(&(nan_a > 0))
            .then_with(|| nan_b.cmp(&nan_a))
            .then_with(|| (table.spikes[rb] > 0).cmp(&(table.spikes[ra] > 0)))
            .then_with(|| table.spikes[rb].cmp(&table.spikes[ra]))
            .then_with(|| table.is_stale(rb, now_ms).cmp(&table.is_stale(ra, now_ms)))
            .then_with(|| {
                let age = |r: usize| hb_age_ms(table, r, now_ms).unwrap_or(-1);
                age(rb).cmp(&age(ra))
            })
            .then_with(|| {
                let drop = |r: usize| mfu_drop_pct(table, r).unwrap_or(-1.0);
                drop(rb).partial_cmp(&drop(ra)).unwrap_or(Ordering::Equal)
            })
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
            ("run_id", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
            ("name", Arc::new(StringArray::from(vec!["healthy", "mfu-drop", "stale-run", "nan-run"]))),
            ("state", Arc::new(StringArray::from(vec!["running", "running", "running", "running"]))),
            ("step", Arc::new(Int64Array::from(vec![100, 100, 100, 100]))),
            ("spike_count", Arc::new(Int32Array::from(vec![0, 0, 0, 2]))),
            ("nan_count", Arc::new(Int32Array::from(vec![0, 0, 0, 1]))),
            (
                "last_visible_ms",
                Arc::new(Int64Array::from(vec![now_ms - 1_000, now_ms - 1_000, now_ms - 45_000, now_ms - 2_000])),
            ),
            ("mfu", Arc::new(Float64Array::from(vec![Some(0.48), Some(0.35), Some(0.46), Some(0.47)]))),
            ("mfu_max", Arc::new(Float64Array::from(vec![Some(0.50), Some(0.50), Some(0.48), Some(0.50)]))),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(cols.into_iter().map(|(n, a)| (n, a, true))).unwrap();
        RunsTable::decode(&batch, 4).unwrap()
    }

    #[test]
    fn triage_sort_surfaces_nans_then_stale_then_mfu_drops() {
        let now = 1_000_000;
        let t = sample_table(now);
        let mut rows = vec![0, 1, 2, 3];
        triage_sort(&t, &mut rows, now);
        let names: Vec<_> = rows.iter().map(|&r| t.name(r as usize)).collect();
        assert_eq!(names, ["nan-run", "stale-run", "mfu-drop", "healthy"]);
    }

    #[test]
    fn summary_counts_health_and_mfu_drop() {
        let now = 1_000_000;
        let t = sample_table(now);
        let s = summarize(&t, &[0, 1, 2, 3], now);
        assert_eq!((s.active, s.healthy, s.stale, s.with_spikes, s.with_nans), (4, 2, 1, 1, 1));
        assert!((s.avg_mfu.unwrap() - 44.0).abs() < 0.01);
        assert!(s.delta_vs_peak_pct.unwrap() < 0.0);
        assert!(mfu_drop_pct(&t, 1).unwrap() > MFU_DROP_WARN);
        assert!(mfu_drop_pct(&t, 0).unwrap() < MFU_DROP_WARN);
    }
}
