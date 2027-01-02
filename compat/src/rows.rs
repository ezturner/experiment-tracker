//! History rows as the client writes them: JSON, except that NaN and infinity appear as bare words.

use serde_json::{Map, Value};
use std::borrow::Cow;
use trk_core::float;

/// A wandb histogram payload (`bins` or `packedBins` + `values`).
#[derive(Clone, Debug, PartialEq)]
pub struct HistogramValue {
    pub key: String,
    pub edges: Vec<f64>,
    pub counts: Vec<u64>,
}

/// An inline wandb table (`{"_type": "table", "columns": [...], "data": [[...]]}`).
#[derive(Clone, Debug, PartialEq)]
pub struct InlineTable {
    pub key: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// A structured media descriptor (`image-file`, `table-file`, `audio-file`, `video-file`, etc.).
#[derive(Clone, Debug, PartialEq)]
pub struct MediaValue {
    pub key: String,
    pub kind: String,
    pub detail: Value,
}

/// Everything extracted from one history or summary JSON row.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExtractedRow {
    pub scalars: Vec<(String, f64)>,
    pub histograms: Vec<HistogramValue>,
    pub tables: Vec<InlineTable>,
    pub media: Vec<MediaValue>,
    pub lists: Vec<(String, Vec<Value>)>,
    pub texts: Vec<(String, String)>,
    pub skipped: Vec<String>,
}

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

fn parse_histogram(key: &str, m: &Map<String, Value>) -> Option<HistogramValue> {
    let edges: Vec<f64> = if let Some(bins) = m.get("bins").and_then(Value::as_array) {
        bins.iter().map(number).collect::<Option<Vec<f64>>>()?
    } else {
        let packed = m.get("packedBins").and_then(Value::as_object)?;
        let min = packed.get("min").and_then(number)?;
        let size = packed.get("size").and_then(number)?;
        let count = packed.get("count").and_then(Value::as_u64)? as usize;
        if !(1..=65_536).contains(&count) || !min.is_finite() || !size.is_finite() || size <= 0.0 {
            return None;
        }
        (0..=count).map(|i| min + i as f64 * size).collect()
    };
    if edges.len() < 2 || edges.windows(2).any(|w| !w[0].is_finite() || !w[1].is_finite() || w[0] >= w[1]) {
        return None;
    }
    let raw_counts = m.get("values").and_then(Value::as_array)?;
    if raw_counts.len() != edges.len() - 1 {
        return None;
    }
    let mut counts = Vec::with_capacity(raw_counts.len());
    for v in raw_counts {
        let n = number(v)?;
        if !n.is_finite() || n < 0.0 {
            return None;
        }
        counts.push(n.round() as u64);
    }
    Some(HistogramValue { key: key.to_owned(), edges, counts })
}

fn parse_inline_table(key: &str, m: &Map<String, Value>) -> Option<InlineTable> {
    let cols = m.get("columns")?.as_array()?;
    let columns: Vec<String> = cols.iter().map(|c| c.as_str().map(str::to_owned)).collect::<Option<_>>()?;
    if columns.is_empty() {
        return None;
    }
    let data = m.get("data")?.as_array()?;
    let mut rows = Vec::with_capacity(data.len());
    for r in data {
        let arr = r.as_array()?;
        if arr.len() != columns.len() {
            return None;
        }
        rows.push(arr.clone());
    }
    Some(InlineTable { key: key.to_owned(), columns, rows })
}

/// Extracts scalars, histograms, inline tables, media descriptors, lists and text from one row.
/// The client's own `_` fields are left out.
pub fn extract(row: &Map<String, Value>) -> ExtractedRow {
    const MAX_DEPTH: usize = 32;
    fn walk(name: String, v: &Value, depth: usize, out: &mut ExtractedRow) {
        if name.len() > 1024 || name.contains('\0') {
            out.skipped.push("over-long name".into());
            return;
        }
        match v {
            Value::Null => {}
            Value::Object(m) if m.contains_key("_type") => {
                let kind = m["_type"].as_str().unwrap_or("media");
                if kind == "histogram"
                    && let Some(h) = parse_histogram(&name, m)
                {
                    out.histograms.push(h);
                    return;
                }
                if kind == "table"
                    && let Some(t) = parse_inline_table(&name, m)
                {
                    out.tables.push(t);
                    return;
                }
                out.media.push(MediaValue { key: name, kind: kind.to_owned(), detail: Value::Object(m.clone()) });
            }
            Value::Object(m) if depth > 0 => {
                for (k, v) in m {
                    walk(format!("{name}.{k}"), v, depth - 1, out);
                }
            }
            Value::Object(_) => out.skipped.push("deeply nested object".into()),
            Value::Array(items) => {
                // Lists of wandb media objects (e.g. `[wandb.Image(...), ...]`).
                let all_media =
                    !items.is_empty() && items.iter().all(|v| v.as_object().is_some_and(|m| m.contains_key("_type")));
                if all_media {
                    for (i, item) in items.iter().enumerate() {
                        walk(format!("{name}[{i}]"), item, depth.saturating_sub(1), out);
                    }
                } else {
                    out.lists.push((name, items.clone()));
                }
            }
            _ => match number(v) {
                Some(n) => out.scalars.push((name, n)),
                None => {
                    if let Some(s) = v.as_str() {
                        out.texts.push((name, s.to_owned()));
                    } else {
                        out.skipped.push("unsupported value".into());
                    }
                }
            },
        }
    }
    let mut out = ExtractedRow::default();
    for (k, v) in row {
        if !k.is_empty() && !matches!(k.as_str(), "_step" | "_timestamp" | "_runtime" | crate::wire::INTERNAL) {
            walk(k.clone(), v, MAX_DEPTH, &mut out);
        }
    }
    out
}

/// Calls `found` for every number, joining nested names with a dot, and `skipped` with the kind of
/// everything else. Kept for scalar-only callers such as summary flattening.
pub fn flatten(row: &Map<String, Value>, found: &mut impl FnMut(String, f64), skipped: &mut impl FnMut(&str)) {
    let extracted = extract(row);
    for (k, v) in extracted.scalars {
        found(k, v);
    }
    for why in &extracted.skipped {
        skipped(why);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
    fn rows_extract_scalars_histograms_tables_media_lists_and_text() {
        let row = object(
            r#"{
                "loss": 0.5,
                "n": {"a": {"b": 3}},
                "flag": true,
                "none": null,
                "t": "hello",
                "l": [1, 2, 3],
                "h": {"_type": "histogram", "bins": [0.0, 1.0, 2.0], "values": [4, 7]},
                "hp": {"_type": "histogram", "packedBins": {"min": -1.0, "size": 0.5, "count": 2}, "values": [3, 5]},
                "tbl": {"_type": "table", "columns": ["x", "y"], "data": [[1, "a"], [2, "b"]]},
                "img": {"_type": "image-file", "path": "media/images/a.png", "width": 64, "height": 64},
                "gallery": [{"_type": "image-file", "path": "g0.png"}, {"_type": "image-file", "path": "g1.png"}],
                "_step": 4,
                "_runtime": 1.5
            }"#,
        )
        .unwrap();
        let mut ex = extract(&row);
        ex.scalars.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(ex.scalars, [("flag".into(), 1.0), ("loss".into(), 0.5), ("n.a.b".into(), 3.0)]);
        ex.histograms.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(ex.histograms.len(), 2);
        assert_eq!(
            ex.histograms[0],
            HistogramValue { key: "h".into(), edges: vec![0.0, 1.0, 2.0], counts: vec![4, 7] }
        );
        assert_eq!(
            ex.histograms[1],
            HistogramValue { key: "hp".into(), edges: vec![-1.0, -0.5, 0.0], counts: vec![3, 5] }
        );
        assert_eq!(ex.tables.len(), 1);
        assert_eq!(ex.tables[0].columns, ["x", "y"]);
        assert_eq!(ex.tables[0].rows.len(), 2);
        assert_eq!(ex.media.len(), 3); // img + gallery[0] + gallery[1]
        assert_eq!(ex.lists, [("l".into(), vec![json!(1), json!(2), json!(3)])]);
        assert_eq!(ex.texts, [("t".into(), "hello".into())]);
        assert!(ex.skipped.is_empty());
    }
}
