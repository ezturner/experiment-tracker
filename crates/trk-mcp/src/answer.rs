//! Compact answers: fields in the order they were put in, one table, and never more than fits.

use serde::{Serialize, Serializer};
use serde_json::{Value, json};

/// Bytes of an answer nobody asked to be longer.
pub const BRIEF: usize = 1_500;
/// Bytes of an answer to a question with a `limit`.
pub const WIDE: usize = 16_000;

#[derive(Debug, Default)]
pub struct Answer {
    fields: Vec<(&'static str, Value)>,
    /// Name of the list that gives way, and how long it would have been.
    list: Option<(&'static str, usize)>,
}

impl Serialize for Answer {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_map(self.fields.iter().map(|(k, v)| (k, v)))
    }
}

impl Answer {
    pub fn put(&mut self, name: &'static str, value: impl Into<Value>) -> &mut Self {
        self.fields.push((name, value.into()));
        self
    }
    pub fn put_some(&mut self, name: &'static str, value: Option<impl Into<Value>>) -> &mut Self {
        if let Some(v) = value {
            self.put(name, v);
        }
        self
    }
    /// Rows without the name of every column in every row. `total` counts those left out already.
    pub fn table(&mut self, columns: &[&str], rows: Vec<Vec<Value>>, total: usize) -> &mut Self {
        self.put("columns", json!(columns));
        self.list("rows", rows.into_iter().map(Value::Array).collect(), total)
    }
    /// The one list from which items are dropped if the answer gets too long.
    pub fn list(&mut self, name: &'static str, items: Vec<Value>, total: usize) -> &mut Self {
        self.list = Some((name, total.max(items.len())));
        self.put(name, items)
    }
    /// Whether the list was cut, or would be to fit into `most` bytes.
    pub fn is_cut(&self, most: usize) -> bool {
        let Some((name, total)) = self.list else { return false };
        let shown = self.items(name).map_or(0, |i| self.fields[i].1.as_array().map_or(0, Vec::len));
        shown < total || self.text().len() + MORE > most
    }

    fn items(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.0 == name)
    }
    fn text(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// The answer as JSON of at most `most` bytes, as far as the list allows. `more` counts the items
    /// that were left out.
    pub fn finish(mut self, most: usize) -> String {
        let Some((name, total)) = self.list else { return self.text() };
        let Some(at) = self.items(name) else { return self.text() };
        let mut size = self.text().len();
        let mut shown = 0;
        if let Some(items) = self.fields[at].1.as_array_mut() {
            let room = most.saturating_sub(MORE);
            while size > room
                && let Some(last) = items.pop()
            {
                size -= last.to_string().len() + 1;
            }
            shown = items.len();
        }
        if shown < total {
            self.fields.insert(at + 1, ("more", json!(total - shown)));
        }
        self.text()
    }
}

/// Room for `"more":123456,`.
const MORE: usize = 16;

/// A number exactly as logged. One that was stored as a single gets the digits of the single.
pub fn exact(v: f64) -> Value {
    if v.is_nan() {
        return json!("NaN");
    }
    if v.is_infinite() {
        return json!(if v > 0.0 { "Infinity" } else { "-Infinity" });
    }
    let single = v as f32;
    let short = if f64::from(single) == v { single.to_string().parse().unwrap_or(v) } else { v };
    whole(short)
}

/// A number worked out from others, to six significant digits.
pub fn rounded(v: f64) -> Value {
    if v == 0.0 || !v.is_finite() {
        return exact(v);
    }
    whole(format!("{v:.5e}").parse().unwrap_or(v))
}

/// `3` instead of `3.0`.
fn whole(v: f64) -> Value {
    if v.fract() == 0.0 && v.abs() < 1e15 { json!(v as i64) } else { json!(v) }
}

/// The start of a long text, on one line.
pub fn clip(text: &str, most: usize) -> String {
    let line: String = text.chars().map(|c| if c.is_control() { ' ' } else { c }).take(most + 1).collect();
    if line.chars().count() <= most { line } else { line.chars().take(most - 1).chain(['…']).collect() }
}

/// A call as it is written in hints and by `[Copy MCP]`: `run_health(run="hero", snapshot=4)`.
pub fn call(tool: &str, args: &[(&str, Value)]) -> String {
    let args: Vec<String> = args.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{tool}({})", args.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_list_gives_way_and_says_so() {
        let rows = |n: i64| (0..n).map(|i| vec![json!(i), json!("metric/name")]).collect::<Vec<_>>();
        let answer = |n: i64, total: usize| {
            let mut a = Answer::default();
            a.put("run", "hero").put("snapshot", 4).table(&["step", "metric"], rows(n), total).put("next_hint", "x()");
            a
        };
        let text = answer(3, 3).finish(BRIEF);
        assert_eq!(
            text,
            r#"{"run":"hero","snapshot":4,"columns":["step","metric"],"rows":[[0,"metric/name"],[1,"metric/name"],[2,"metric/name"]],"next_hint":"x()"}"#
        );
        assert!(!answer(3, 3).is_cut(BRIEF) && answer(3, 9).is_cut(BRIEF) && answer(900, 900).is_cut(BRIEF));
        for most in [200, BRIEF, WIDE] {
            let text = answer(2000, 5000).finish(most);
            assert!(text.len() <= most && text.len() + 60 > most, "{} of {most}", text.len());
            let v: Value = serde_json::from_str(&text).unwrap();
            let shown = v["rows"].as_array().unwrap().len();
            assert_eq!(v["more"], 5000 - shown);
            assert_eq!(v["next_hint"], "x()", "what follows the list stays");
        }
    }

    #[test]
    fn numbers_are_short_and_never_invalid_json() {
        assert_eq!(exact(f64::from(84.21f32)), json!(84.21));
        assert_eq!((exact(0.1), exact(3.0), exact(-0.25)), (json!(0.1), json!(3), json!(-0.25)));
        assert_eq!((exact(f64::NAN), exact(f64::NEG_INFINITY)), (json!("NaN"), json!("-Infinity")));
        assert_eq!(
            (rounded(2.0 / 3.0), rounded(1234567.0), rounded(f64::NAN)),
            (json!(0.666667), json!(1234570), json!("NaN"))
        );
        assert_eq!(rounded(3e-4), json!(0.0003));
    }

    #[test]
    fn text_is_clipped_to_characters_on_one_line() {
        assert_eq!((clip("a\nb", 9).as_str(), clip("héllo wörld", 6).as_str()), ("a b", "héllo…"));
        assert_eq!(
            call("run_health", &[("run", json!("a\"b")), ("snapshot", json!(4))]),
            r#"run_health(run="a\"b", snapshot=4)"#
        );
    }
}
