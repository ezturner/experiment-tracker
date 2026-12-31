//! History rows as the client writes them: JSON, except that NaN and infinity appear as bare words.

use serde_json::{Map, Value};
use std::borrow::Cow;
use trk_core::float;

/// Quotes bare `NaN` and `Infinity`, so a strict parser accepts the row.
fn quote_words(s: &str) -> Cow<'_, str> {
    if !s.contains("NaN") && !s.contains("Infinity") {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len() + 16);
    let (mut rest, mut quoted) = (s, false);
    while let Some(c) = rest.chars().next() {
        let word = ["NaN", "-Infinity", "Infinity"].into_iter().find(|w| !quoted && rest.starts_with(w));
        let taken = match (word, c) {
            (Some(w), _) => {
                out.extend(["\"", w, "\""]);
                rest = &rest[w.len()..];
                continue;
            }
            (None, '\\') if quoted => 1 + rest[1..].chars().next().map_or(0, char::len_utf8),
            (None, '"') => {
                quoted = !quoted;
                1
            }
            _ => c.len_utf8(),
        };
        out.push_str(&rest[..taken]);
        rest = &rest[taken..];
    }
    Cow::Owned(out)
}

pub fn parse(s: &str) -> Option<Value> {
    serde_json::from_str(&quote_words(s)).ok()
}

pub fn object(s: &str) -> Option<Map<String, Value>> {
    match parse(s)? {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

pub fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        Value::String(s) => float::parse_name(s),
        _ => None,
    }
}

/// Calls `found` for every number, joining nested names with a dot, and `skipped` with the kind of
/// everything else. The client's own `_` fields are left out.
pub fn flatten(row: &Map<String, Value>, found: &mut impl FnMut(String, f64), skipped: &mut impl FnMut(&str)) {
    fn walk(name: String, v: &Value, found: &mut impl FnMut(String, f64), skipped: &mut impl FnMut(&str)) {
        match v {
            Value::Null => {}
            // Images, tables, histograms and other media name their type.
            Value::Object(m) if m.contains_key("_type") => skipped(m["_type"].as_str().unwrap_or("media")),
            Value::Object(m) => m.iter().for_each(|(k, v)| walk(format!("{name}.{k}"), v, found, skipped)),
            _ => match number(v) {
                Some(n) if name.len() <= 1024 && !name.contains('\0') => found(name, n),
                Some(_) => skipped("over-long name"),
                None => skipped(if v.is_array() { "list" } else { "text" }),
            },
        }
    }
    for (k, v) in row {
        if !k.is_empty() && !matches!(k.as_str(), "_step" | "_timestamp" | "_runtime" | crate::wire::INTERNAL) {
            walk(k.clone(), v, found, skipped);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_words_parse_only_outside_strings() {
        let row = object(r#"{"a":NaN,"b":[-Infinity,Infinity],"NaN\"":"NaN \" NaN","é":"\\","c":NaN}"#).unwrap();
        assert!(number(&row["a"]).unwrap().is_nan() && number(&row["c"]).unwrap().is_nan());
        assert_eq!(number(&row["b"][0]), Some(f64::NEG_INFINITY));
        assert_eq!(row["NaN\""], "NaN \" NaN");
        assert_eq!(row["é"], "\\");
        for bad in ["", "NaN", "{", "{\"a\":NaNa}", "[1]", "{\"a\":\"NaN\\"] {
            assert!(object(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn rows_become_flat_numbers() {
        let row = object(
            r#"{"loss":0.5,"n":{"a":{"b":3}},"flag":true,"none":null,"t":"x","l":[1],"h":{"_type":"histogram","bins":[1]},"_step":4,"_runtime":1.5}"#,
        )
        .unwrap();
        let (mut numbers, mut skipped) = (vec![], vec![]);
        flatten(&row, &mut |k, v| numbers.push((k, v)), &mut |why| skipped.push(why.to_owned()));
        numbers.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(numbers, [("flag".into(), 1.0), ("loss".into(), 0.5), ("n.a.b".into(), 3.0)]);
        skipped.sort();
        assert_eq!(skipped, ["histogram", "list", "text"]);
    }
}
