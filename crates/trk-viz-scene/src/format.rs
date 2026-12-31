//! Numbers as the UI prints them. Every column keeps one decimal format, so digits line up.

/// `393,216`
pub fn steps(v: i64) -> String {
    let digits = v.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if v < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `3.00e-4`
pub fn scientific(v: f64, decimals: usize) -> String {
    if v.is_finite() { format!("{v:.decimals$e}") } else { value(v) }
}

fn plain(v: f64, decimals: usize) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.into();
    }
    let a = v.abs();
    if a != 0.0 && (a < 1e-3 || a >= 1e7) {
        scientific(v, 2)
    } else if a >= 1e4 {
        steps(v.round() as i64)
    } else {
        format!("{v:.decimals$}")
    }
}

/// `1.8421`, `3.00e-4`, `NaN`
pub fn value(v: f64) -> String {
    plain(v, 4)
}

/// `1.842`, `84.21`, `612.5`: four digits, for ranges
pub fn short(v: f64) -> String {
    plain(
        v,
        match v.abs() {
            a if a < 9.9995 => 3,
            a if a < 99.995 => 2,
            a if a < 999.95 => 1,
            _ => 0,
        },
    )
}

pub fn fixed(v: f64, decimals: usize) -> String {
    if v.is_finite() { format!("{v:.decimals$}") } else { value(v) }
}

/// Three digits, for scales and labels: `1.3`, `14.8`, `613`, `4.6k`, `2.1e7`
pub fn brief(v: f64) -> String {
    let trim = |s: String| match s.contains('.') {
        true => s.trim_end_matches('0').trim_end_matches('.').to_owned(),
        false => s,
    };
    match v.abs() {
        _ if !v.is_finite() => value(v),
        0.0 => "0".into(),
        a if !(1e-3..999_500.0).contains(&a) => format!("{v:.1e}"),
        a if a < 1.0 => trim(format!("{v:.3}")),
        a if a < 9.995 => trim(format!("{v:.2}")),
        a if a < 99.95 => trim(format!("{v:.1}")),
        a if a < 999.5 => format!("{v:.0}"),
        _ => format!("{}k", trim(format!("{:.1}", v / 1e3))),
    }
}

/// `Δ +3.068`
pub fn signed(v: f64) -> String {
    let text = short(v.abs());
    format!("{}{text}", if v < 0.0 { '-' } else { '+' })
}

/// [`signed`], but written like the `value` it belongs to: `+0.0009` beside `0.0171`, not `+8.80e-4`.
pub fn delta(v: f64, beside: f64) -> String {
    let small = (5e-5..1e-3).contains(&v.abs());
    if small && beside.abs() >= 1e-3 { format!("{v:+.4}") } else { signed(v) }
}

/// A difference with the digits of the two values it is between: `-0.0027` for `1.8421` and `1.8394`.
pub fn difference(v: f64, beside: f64) -> String {
    let fixed = format!("{v:+.4}");
    let (small, large) = ((1e-3..1e4).contains(&beside.abs()), v.abs() >= 1e4);
    match v {
        0.0 => "0".into(),
        v if !v.is_finite() => value(v),
        // Nothing left after rounding is not the same as nothing.
        v if small && !large && v.abs() >= 5e-5 => fixed,
        v if v.abs() >= 1e-3 && !large => fixed,
        v => format!("{}{}", if v < 0.0 { '-' } else { '+' }, value(v.abs())),
    }
}

/// `3.8 KB`
pub fn bytes(n: usize) -> String {
    match n as f64 {
        b if b < 1e3 => format!("{b:.0} B"),
        b if b < 1e6 => format!("{:.1} KB", b / 1e3),
        b => format!("{:.1} MB", b / 1e6),
    }
}

/// `42s`, `7m`, `5h`, `3d`
pub fn age(ms: i64) -> String {
    match ms.max(0) / 1000 {
        s if s < 100 => format!("{s}s"),
        s if s < 6_000 => format!("{}m", s / 60),
        s if s < 100 * 3600 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86_400),
    }
}

/// `18µs`, `2.31ms`
pub fn micros(us: f64) -> String {
    match us {
        // The browser's clock moves in steps of 5 µs.
        0.0 => "<5µs".into(),
        u if u < 0.95 => format!("{u:.2}µs"),
        u if u < 9.95 => format!("{u:.1}µs"),
        u if u < 999.5 => format!("{u:.0}µs"),
        u => millis(u / 1e3),
    }
}

/// `0.42ms`, `26.4ms`, `158ms`: never more than six characters.
pub fn millis(ms: f64) -> String {
    match ms {
        m if m < 9.995 => format!("{m:.2}ms"),
        m if m < 99.95 => format!("{m:.1}ms"),
        m => format!("{:.0}ms", m.min(9_999.0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn differences_keep_the_digits_of_their_values() {
        for (v, beside, want) in [
            (-0.0027, 1.8421, "-0.0027"),
            (0.00012, 0.0171, "+0.0001"),
            (-1e-4, 3e-4, "-1.00e-4"),
            (1e-6, 1.8, "+1.00e-6"),
            (0.0, 1.8, "0"),
            (12.5, 612.0, "+12.5000"),
            (-2.4e7, 1e8, "-2.40e7"),
            (f64::NAN, 1.0, "NaN"),
        ] {
            assert_eq!(difference(v, beside), want);
        }
    }

    #[test]
    fn numbers_read_like_the_wireframe() {
        assert_eq!([steps(393_216), steps(7), steps(-1_000), steps(0)], ["393,216", "7", "-1,000", "0"]);
        assert_eq!([value(1.8421), value(84.21), value(3e-4), value(0.0)], ["1.8421", "84.2100", "3.00e-4", "0.0000"]);
        assert_eq!([value(f64::NAN), value(18_412_990.0), value(12_345.6)], ["NaN", "1.84e7", "12,346"]);
        assert_eq!([short(4.91), signed(3.068), signed(-0.5)], ["4.910", "+3.068", "-0.500"]);
        assert_eq!([delta(8.8e-4, 0.0171), delta(-7.3e-4, 0.48)], ["+0.0009", "-0.0007"]);
        assert_eq!([delta(3.068, 1.8), delta(1e-6, 0.5), delta(8e-5, 3e-4)], ["+3.068", "+1.00e-6", "+8.00e-5"]);
        assert_eq!([84.21, 612.5, 4596.2, 1e-4].map(short), ["84.21", "612.5", "4596", "1.00e-4"]);
        assert_eq!(
            [1.3, 14.82, 612.5, 4596.0, 1000.0, 2.1e7].map(brief),
            ["1.3", "14.8", "612", "4.6k", "1k", "2.1e7"]
        );
        assert_eq!([0.0, 0.25, 10.0, 100.0, -5.0, 1e-5].map(brief), ["0", "0.25", "10", "100", "-5", "1.0e-5"]);
        assert_eq!([bytes(12), bytes(3_800), bytes(2_500_000)], ["12 B", "3.8 KB", "2.5 MB"]);
        assert_eq!([age(42_000), age(420_000), age(18_000_000), age(-5)], ["42s", "7m", "5h", "0s"]);
        assert_eq!([micros(0.4), micros(4.21), micros(41.2), micros(2_310.0)], ["0.40µs", "4.2µs", "41µs", "2.31ms"]);
        assert_eq!(micros(0.0), "<5µs");
        assert_eq!([millis(0.42), millis(26.44), millis(157.6)], ["0.42ms", "26.4ms", "158ms"]);
        assert_eq!(scientific(3e-4, 2), "3.00e-4");
    }
}
