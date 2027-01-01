//! Zero-aligned power-of-two buckets and the band median, defined once for every backend.

/// The bucket start containing `at`. Works for negative timestamps too.
#[inline]
pub fn floor_to(at: i64, width: i64) -> i64 {
    // Widths are powers of two, so masking floors toward negative infinity.
    at & !(width - 1)
}

/// Narrowest power-of-two width whose zero-aligned buckets cover `lo..=hi` within `max_buckets`.
pub fn width_for(lo: i64, hi: i64, max_buckets: u32) -> i64 {
    let max = i128::from(max_buckets.max(1));
    let mut shift = 0;
    while shift < 62 && i128::from(hi >> shift) - i128::from(lo >> shift) >= max {
        shift += 1;
    }
    1 << shift
}

/// Lower middle (`(n - 1) / 2`) of the values, NaN when there are none. Callers drop NaNs first.
pub fn lower_median(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let k = (values.len() - 1) / 2;
    *values.select_nth_unstable_by(k, f64::total_cmp).1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn width_is_the_narrowest_that_fits() {
        assert_eq!(width_for(0, 0, 10), 1);
        assert_eq!(width_for(0, 393_216, 1000), 512);
        for (lo, hi, max) in [(0, 393_216, 768), (5, 1023, 7), (100, 100_000, 333), (-5000, 5000, 64), (0, 1 << 59, 3)]
        {
            let w = width_for(lo, hi, max);
            let buckets = |w: i64| (floor_to(hi, w) - floor_to(lo, w)) / w + 1;
            assert!(buckets(w) <= i64::from(max));
            assert!(w == 1 || buckets(w / 2) > i64::from(max));
        }
        // Two buckets can always be needed when the span straddles zero; the loop still ends.
        assert_eq!(width_for(-1, 1, 1), 1 << 62);
        // Full i64 range must never overflow even with debug overflow checks enabled.
        assert_eq!(width_for(i64::MIN, i64::MAX, 1024), 1 << 54);
        assert_eq!(width_for(i64::MIN, i64::MAX - 1, 1), 1 << 62);
        assert_eq!(width_for(10, 5, 10), 1);
    }

    #[test]
    fn median_takes_the_lower_middle() {
        assert_eq!(lower_median(&mut [4.0, 1.0, 3.0, 2.0]), 2.0);
        assert_eq!(lower_median(&mut [3.0, 1.0, 2.0]), 2.0);
        assert!(lower_median(&mut []).is_nan());
    }

    #[test]
    fn negative_times_floor_down() {
        assert_eq!(floor_to(-1, 16), -16);
        assert_eq!(floor_to(17, 16), 16);
    }
}
