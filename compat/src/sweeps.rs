//! Hyperparameter sweep configuration parsing (JSON and YAML subset) and parameter sampling.

use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Parses a sweep config sent by `wandb`, which may be JSON or indentation-based YAML.
pub fn parse_config(raw: &str) -> Value {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return json!({});
    }
    if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
        return v;
    }
    parse_yaml(trimmed)
}

fn parse_scalar(s: &str) -> Value {
    let s = s.trim();
    if s.is_empty() || s == "null" || s == "~" {
        return Value::Null;
    }
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
        if s.starts_with('"')
            && let Ok(v) = serde_json::from_str::<String>(s)
        {
            return Value::String(v);
        }
        return Value::String(s[1..s.len() - 1].to_owned());
    }
    // Strip trailing unquoted YAML inline comments (`key: value # note`).
    let s = s.split_once(" #").map_or(s, |(head, _)| head.trim());
    if s.is_empty() || s == "null" || s == "~" {
        return Value::Null;
    }
    if s == "true" {
        return Value::Bool(true);
    }
    if s == "false" {
        return Value::Bool(false);
    }
    if let Ok(i) = s.parse::<i64>() {
        return json!(i);
    }
    if let Ok(f) = s.parse::<f64>()
        && f.is_finite()
    {
        return json!(f);
    }
    if s.starts_with('[') && s.ends_with(']') {
        let inner = s[1..s.len() - 1].trim();
        if inner.is_empty() {
            return Value::Array(vec![]);
        }
        return Value::Array(inner.split(',').map(parse_scalar).collect());
    }
    Value::String(s.to_owned())
}

/// Minimal indentation-based YAML parser covering wandb sweep configurations (`method`, `metric`,
/// `parameters`, nested maps, and sequences).
fn parse_yaml(src: &str) -> Value {
    let lines: Vec<(usize, &str)> = src
        .lines()
        .filter_map(|l| {
            let trimmed = l.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') || trimmed == "---" {
                return None;
            }
            let indent = l.len() - l.trim_start().len();
            Some((indent, trimmed))
        })
        .collect();
    let mut pos = 0;
    parse_block(&lines, &mut pos, 0)
}

fn parse_block(lines: &[(usize, &str)], pos: &mut usize, min_indent: usize) -> Value {
    if *pos >= lines.len() || lines[*pos].0 < min_indent {
        return Value::Null;
    }
    let block_indent = lines[*pos].0;
    if lines[*pos].1.starts_with("- ") || lines[*pos].1 == "-" {
        let mut arr = vec![];
        while *pos < lines.len() && lines[*pos].0 == block_indent {
            let line = lines[*pos].1;
            let Some(rest) = line.strip_prefix("- ").or_else(|| (line == "-").then_some("")) else {
                break;
            };
            *pos += 1;
            if rest.is_empty() {
                arr.push(parse_block(lines, pos, block_indent + 1));
            } else {
                arr.push(parse_scalar(rest));
            }
        }
        return Value::Array(arr);
    }
    let mut map = Map::new();
    while *pos < lines.len() && lines[*pos].0 == block_indent {
        let line = lines[*pos].1;
        let Some((key, rest)) = line.split_once(':') else {
            *pos += 1;
            continue;
        };
        let key = key.trim().trim_matches(['"', '\'']).to_owned();
        let rest = rest.trim();
        *pos += 1;
        let val = if rest.is_empty() {
            if *pos < lines.len() && lines[*pos].0 > block_indent {
                parse_block(lines, pos, block_indent + 1)
            } else {
                Value::Null
            }
        } else {
            parse_scalar(rest)
        };
        map.insert(key, val);
    }
    Value::Object(map)
}

/// Deterministic pseudo-random float in `[0, 1)` from `(seed, index)`.
fn unit_float(seed: &str, idx: u64) -> f64 {
    let mut h = blake3::Hasher::new();
    h.update(seed.as_bytes());
    h.update(&idx.to_le_bytes());
    let bytes = h.finalize();
    let raw = u64::from_le_bytes(std::array::from_fn(|i| bytes.as_bytes()[i]));
    (raw >> 11) as f64 / ((1u64 << 53) as f64)
}

/// Samples the next hyperparameter dictionary for sweep `name` at 0-based `run_index`.
/// Returns `None` if a `grid` sweep has exhausted all combinations.
pub fn next_params(sweep_name: &str, config: &Value, run_index: u64) -> Option<Map<String, Value>> {
    let method = config.get("method").and_then(Value::as_str).unwrap_or("random").to_ascii_lowercase();
    let params = config.get("parameters").and_then(Value::as_object);
    let Some(params) = params else {
        return Some(Map::new());
    };
    let ordered: BTreeMap<&String, &Value> = params.iter().collect();

    if method == "grid" {
        let mut choices: Vec<(&String, Vec<Value>)> = Vec::with_capacity(ordered.len());
        for (name, spec) in &ordered {
            let vals = if let Some(arr) = spec.get("values").and_then(Value::as_array) {
                arr.clone()
            } else if let Some(v) = spec.get("value") {
                vec![v.clone()]
            } else if let (Some(lo), Some(hi)) = (spec.get("min"), spec.get("max")) {
                vec![lo.clone(), hi.clone()]
            } else {
                vec![Value::Null]
            };
            if vals.is_empty() {
                return None;
            }
            choices.push((name, vals));
        }
        let total: u128 = choices.iter().try_fold(1u128, |acc, (_, v)| acc.checked_mul(v.len() as u128))?;
        if u128::from(run_index) >= total {
            return None;
        }
        let mut rem = u128::from(run_index);
        let mut args = Map::new();
        for (name, vals) in choices.into_iter().rev() {
            let n = vals.len() as u128;
            let pick = (rem % n) as usize;
            rem /= n;
            args.insert(name.clone(), json!({ "value": vals[pick] }));
        }
        return Some(args);
    }

    // Random (and bayes fallback): sample each parameter deterministically from `(sweep_name, run_index, param)`.
    let mut args = Map::new();
    for (name, spec) in ordered {
        let u = unit_float(&format!("{sweep_name}:{name}"), run_index);
        let val = if let Some(v) = spec.get("value") {
            v.clone()
        } else if let Some(arr) = spec.get("values").and_then(Value::as_array)
            && !arr.is_empty()
        {
            let idx = ((u * arr.len() as f64) as usize).min(arr.len() - 1);
            arr[idx].clone()
        } else if let (Some(min), Some(max)) =
            (spec.get("min").and_then(Value::as_f64), spec.get("max").and_then(Value::as_f64))
            && min.is_finite()
            && max.is_finite()
        {
            let (min, max) = if min <= max { (min, max) } else { (max, min) };
            let dist = spec.get("distribution").and_then(Value::as_str).unwrap_or("");
            let is_int = dist == "int_uniform"
                || (dist.is_empty()
                    && spec.get("min").is_some_and(Value::is_i64)
                    && spec.get("max").is_some_and(Value::is_i64));
            if is_int {
                let lo = min.ceil().clamp(i64::MIN as f64, i64::MAX as f64) as i64;
                let hi = max.floor().clamp(i64::MIN as f64, i64::MAX as f64) as i64;
                let span = (i128::from(hi) - i128::from(lo)).max(0) + 1;
                let offset = ((u * span as f64) as i128).clamp(0, span - 1);
                let sampled = (i128::from(lo) + offset).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                json!(sampled)
            } else if dist == "log_uniform_values" && min > 0.0 && max > 0.0 {
                let v = (min.ln() + u * (max.ln() - min.ln())).exp();
                if v.is_finite() { json!(v) } else { Value::Null }
            } else if dist == "log_uniform" {
                let v = (min + u * (max - min)).exp();
                if v.is_finite() { json!(v) } else { Value::Null }
            } else {
                let v = min + u * (max - min);
                if v.is_finite() { json!(v) } else { Value::Null }
            }
        } else {
            Value::Null
        };
        args.insert(name.clone(), json!({ "value": val }));
    }
    Some(args)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_yaml_and_samples_grid_until_exhausted() {
        let yaml = r#"
method: grid
metric:
  name: val/loss
  goal: minimize
parameters:
  lr:
    values:
      - 0.001
      - 0.01
  batch_size:
    values: [16, 32]
"#;
        let cfg = parse_config(yaml);
        assert_eq!(cfg["method"], "grid");
        assert_eq!(cfg["metric"]["goal"], "minimize");
        let mut combos = vec![];
        for i in 0..4 {
            let p = next_params("sw1", &cfg, i).unwrap();
            combos.push((p["lr"]["value"].clone(), p["batch_size"]["value"].clone()));
        }
        assert_eq!(
            combos,
            [(json!(0.001), json!(16)), (json!(0.01), json!(16)), (json!(0.001), json!(32)), (json!(0.01), json!(32)),]
        );
        assert!(next_params("sw1", &cfg, 4).is_none());
    }

    #[test]
    fn random_sampling_respects_ranges_and_types() {
        let cfg = json!({
            "method": "random",
            "parameters": {
                "lr": { "distribution": "log_uniform_values", "min": 1e-4, "max": 1e-2 },
                "layers": { "distribution": "int_uniform", "min": 4, "max": 8 },
                "opt": { "values": ["adam", "sgd"] }
            }
        });
        for i in 0..10 {
            let p = next_params("sw2", &cfg, i).unwrap();
            let lr = p["lr"]["value"].as_f64().unwrap();
            let layers = p["layers"]["value"].as_i64().unwrap();
            let opt = p["opt"]["value"].as_str().unwrap();
            assert!((1e-4..=1e-2).contains(&lr), "{lr}");
            assert!((4..=8).contains(&layers), "{layers}");
            assert!(["adam", "sgd"].contains(&opt));
        }

        // Wide int_uniform spans and YAML inline comments never overflow or corrupt values.
        let wide = parse_config(
            "method: random # inline comment\nparameters:\n  seed:\n    distribution: int_uniform\n    min: -5000000000000000000\n    max: 5000000000000000000\n",
        );
        assert_eq!(wide["method"], "random");
        assert!(next_params("wide", &wide, 0).unwrap()["seed"]["value"].as_i64().is_some());
    }
}
