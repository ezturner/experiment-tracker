//! The one step axis every plot, heatmap and brush on a screen shares.

/// `[start, end)` in steps. Fractional while panning.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Viewport {
    pub start: f64,
    pub end: f64,
}

/// Closest anyone can zoom in, in steps.
const MIN_SPAN: f64 = 8.0;

impl Viewport {
    pub fn new(start: f64, end: f64) -> Self {
        Self { start, end: end.max(start + 1e-9) }
    }
    /// All of a run whose last step is `last`.
    pub fn full(last: i64) -> Self {
        Self { start: 0.0, end: (last.max(0) + 1) as f64 }
    }
    pub fn span(&self) -> f64 {
        self.end - self.start
    }
    /// 0 at the left edge, 1 at the right.
    pub fn fraction(&self, step: f64) -> f64 {
        (step - self.start) / self.span()
    }
    pub fn step_at(&self, fraction: f64) -> f64 {
        self.start + fraction * self.span()
    }
    pub fn contains(&self, step: f64) -> bool {
        step >= self.start && step < self.end
    }

    /// Keeps the span where possible and stays inside `full`.
    pub fn clamp(self, full: Self) -> Self {
        let span = self.span().clamp(MIN_SPAN.min(full.span()), full.span());
        let start = self.start.clamp(full.start, full.end - span);
        Self { start, end: start + span }
    }

    /// `factor < 1` zooms in. The step under `anchor` stays where it is.
    pub fn zoom(self, anchor: f64, factor: f64, full: Self) -> Self {
        let span = (self.span() * factor).clamp(MIN_SPAN.min(full.span()), full.span());
        let at = self.fraction(anchor);
        Self { start: anchor - at * span, end: anchor + (1.0 - at) * span }.clamp(full)
    }

    pub fn pan(self, steps: f64, full: Self) -> Self {
        Self { start: self.start + steps, end: self.end + steps }.clamp(full)
    }

    /// `radius` steps on either side of `step`.
    pub fn around(step: i64, radius: i64) -> Self {
        Self { start: (step - radius).max(0) as f64, end: (step + radius) as f64 }
    }

    /// Whole steps covering the viewport, widened by `margin` of its span on both sides.
    pub fn steps(&self, margin: f64, full: Self) -> [i64; 2] {
        let extra = self.span() * margin;
        let a = (self.start - extra).max(full.start).floor() as i64;
        let b = (self.end + extra).min(full.end).ceil() as i64;
        [a, b.max(a + 1)]
    }
}

/// About `n` round positions in `[lo, hi]`, and the distance between them.
pub fn ticks(lo: f64, hi: f64, n: usize) -> (Vec<f64>, f64) {
    let span = hi - lo;
    if !span.is_finite() || span <= 0.0 || n == 0 {
        return (vec![], 0.0);
    }
    let raw = span / n as f64;
    let magnitude = 10f64.powf(raw.log10().floor());
    let step = [1.0, 2.0, 2.5, 5.0, 10.0].into_iter().map(|m| m * magnitude).find(|s| *s >= raw * 0.999);
    let step = step.unwrap_or(magnitude * 10.0);
    let first = (lo / step).ceil() as i64;
    let out = (first..).map(|i| i as f64 * step).take_while(|v| *v <= hi + step * 1e-9).take(n * 3).collect();
    (out, step)
}

/// Whole steps only.
pub fn step_ticks(v: Viewport, n: usize) -> Vec<i64> {
    let (all, step) = ticks(v.start, v.end, n);
    if step < 1.0 {
        return (v.start.ceil() as i64..).take_while(|s| (*s as f64) < v.end).collect();
    }
    let mut all: Vec<i64> = all.into_iter().map(|t| t.round() as i64).collect();
    all.dedup();
    all
}

/// A tick label with just enough decimals for the distance between ticks.
pub fn tick_label(v: f64, step: f64) -> String {
    let v = if v.abs() < step * 1e-6 { 0.0 } else { v };
    if v == 0.0 {
        return "0".into();
    }
    let needed =
        |most: i32| (0..=most).find(|d| ((step * 10f64.powi(*d)).round() / 10f64.powi(*d) - step).abs() < step * 1e-6);
    if step < 0.99e-3 {
        // `0.6195` is shorter than `6.195e-1` and easier to compare.
        if let Some(decimals) = needed(5).filter(|_| (0.01..10.0).contains(&v.abs())) {
            return format!("{v:.0$}", decimals as usize);
        }
        let exponent = v.abs().log10().floor();
        let decimals = (exponent - step.log10().floor()).clamp(0.0, 3.0) as usize;
        return format!("{v:.decimals$e}");
    }
    if step >= 1000.0 {
        let k = v / 1000.0;
        return if k.fract().abs() < 1e-9 { format!("{k:.0}k") } else { format!("{k:.1}k") };
    }
    format!("{v:.0$}", needed(3).unwrap_or(4) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: Viewport = Viewport { start: 0.0, end: 393_217.0 };

    #[test]
    fn zooming_keeps_the_step_under_the_cursor() {
        let mut v = FULL;
        for _ in 0..12 {
            let before = v.fraction(352_318.0);
            v = v.zoom(352_318.0, 1.0 / 1.2, FULL);
            assert!((v.fraction(352_318.0) - before).abs() < 1e-9);
        }
        for _ in 0..100 {
            v = v.zoom(352_318.0, 0.5, FULL);
        }
        assert!((v.span() - MIN_SPAN).abs() < 1e-6 && v.contains(352_318.0));
        for _ in 0..100 {
            v = v.zoom(10.0, 1.2, FULL);
        }
        assert_eq!((v.start, v.end), (FULL.start, FULL.end));
    }

    #[test]
    fn panning_stops_at_the_ends() {
        let v = Viewport::around(352_318, 250);
        assert_eq!((v.start, v.end), (352_068.0, 352_568.0));
        let p = v.pan(1e9, FULL);
        assert_eq!((p.end, p.span()), (FULL.end, 500.0));
        assert_eq!(v.pan(-1e9, FULL).start, 0.0);
        assert_eq!(Viewport::around(100, 250).start, 0.0);
        assert_eq!(v.steps(0.5, FULL), [351_818, 352_818]);
        assert_eq!(FULL.steps(0.5, FULL), [0, 393_217]);
        // A run shorter than the closest zoom still shows.
        assert_eq!(Viewport::full(2).zoom(1.0, 0.1, Viewport::full(2)), Viewport::full(2));
    }

    #[test]
    fn ticks_are_round_and_labels_short() {
        let (t, step) = ticks(0.0, 393_217.0, 5);
        assert_eq!((t, step), (vec![0.0, 100_000.0, 200_000.0, 300_000.0], 100_000.0));
        let (t, step) = ticks(1.79, 1.96, 4);
        let labels: Vec<String> = t.iter().map(|v| tick_label(*v, step)).collect();
        assert_eq!(labels, ["1.80", "1.85", "1.90", "1.95"]);
        assert_eq!(tick_label(3e-4, 1e-4), "3e-4");
        assert_eq!(tick_label(2.5e-4, 5e-5), "2.5e-4");
        assert_eq!([tick_label(0.6195, 3e-4), tick_label(0.0175, 5e-4)], ["0.6195", "0.0175"]);
        assert_eq!([tick_label(1.5e-3, 5e-4), tick_label(0.61951, 1e-5)], ["1.5e-3", "0.61951"]);
        assert_eq!([tick_label(0.0, 0.5), tick_label(20_000.0, 5_000.0)], ["0", "20k"]);
        assert_eq!(step_ticks(Viewport::new(10.2, 13.5), 5), [11, 12, 13]);
        assert!(ticks(1.0, 1.0, 4).0.is_empty() && ticks(f64::NAN, 1.0, 4).0.is_empty());
    }
}
