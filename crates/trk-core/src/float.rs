//! JSON has no NaN or infinity. These helpers carry them as the strings `"NaN"`, `"Infinity"` and
//! `"-Infinity"`, so no value is silently turned into `null` or dropped.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Float(pub f64);

impl Serialize for Float {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serialize(&self.0, s)
    }
}
impl<'de> Deserialize<'de> for Float {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        deserialize(d).map(Self)
    }
}

pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
    match non_finite_name(*v) {
        Some(name) => s.serialize_str(name),
        None => s.serialize_f64(*v),
    }
}

fn non_finite_name(v: f64) -> Option<&'static str> {
    if v.is_nan() {
        Some("NaN")
    } else if v == f64::INFINITY {
        Some("Infinity")
    } else if v == f64::NEG_INFINITY {
        Some("-Infinity")
    } else {
        None
    }
}

pub fn parse_name(s: &str) -> Option<f64> {
    match s {
        "NaN" | "nan" => Some(f64::NAN),
        "Infinity" | "inf" | "Inf" | "+Infinity" => Some(f64::INFINITY),
        "-Infinity" | "-inf" | "-Inf" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    struct V;
    impl de::Visitor<'_> for V {
        type Value = f64;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a number, null (NaN), \"NaN\", \"Infinity\" or \"-Infinity\"")
        }
        fn visit_f64<E>(self, v: f64) -> Result<f64, E> {
            Ok(v)
        }
        fn visit_i64<E>(self, v: i64) -> Result<f64, E> {
            Ok(v as f64)
        }
        fn visit_u64<E>(self, v: u64) -> Result<f64, E> {
            Ok(v as f64)
        }
        // `JSON.stringify(NaN)` is `null`.
        fn visit_unit<E>(self) -> Result<f64, E> {
            Ok(f64::NAN)
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<f64, E> {
            parse_name(v).ok_or_else(|| E::invalid_value(de::Unexpected::Str(v), &self))
        }
    }
    d.deserialize_any(V)
}

/// `#[serde(with = "trk_core::float::opt")]` for `Option<f64>` where absent and NaN differ.
pub mod opt {
    use super::*;
    pub fn serialize<S: Serializer>(v: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
        v.map(Float).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
        Ok(Option::<Float>::deserialize(d)?.map(|f| f.0))
    }
}

/// True when storing `v` as `f32` loses nothing.
#[inline]
pub fn fits_f32(v: f64) -> bool {
    v.is_nan() || (v as f32) as f64 == v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_finite_values_survive_json() {
        for v in [1.5, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, 1e-300] {
            let text = serde_json::to_string(&Float(v)).unwrap();
            let back: Float = serde_json::from_str(&text).unwrap();
            assert!(back.0 == v || (back.0.is_nan() && v.is_nan()), "{text}");
        }
        assert!(serde_json::from_str::<Float>("null").unwrap().0.is_nan());
        assert!(serde_json::from_str::<Float>("\"12\"").is_err());
    }

    #[test]
    fn f32_check_is_exact() {
        assert!(fits_f32(0.5) && fits_f32(f64::INFINITY) && fits_f32(f64::NAN));
        assert!(!fits_f32(0.1) && !fits_f32(1e300));
    }
}
