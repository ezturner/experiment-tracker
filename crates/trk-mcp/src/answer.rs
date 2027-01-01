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
    list: Option<List>,
    /// Name of the field that only illustrates the others.
    example: Option<&'static str>,
}

/// The list that gives way if the answer gets too long.
#[derive(Debug)]
struct List {
    name: &'static str,
    /// How long it would have been.
    total: usize,
    /// How many items stay whatever happens.
    least: usize,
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
    /// Something that helps to understand the rest, and the first thing to give way.
    pub fn example(&mut self, name: &'static str, value: Value) -> &mut Self {
        self.example = Some(name);
        self.put(name, value)
    }
    /// Rows without the name of every column in every row. `total` counts those left out already. One
    /// row always stays: an answer without any says nothing.
    pub fn table(&mut self, columns: &[&str], rows: Vec<Vec<Value>>, total: usize) -> &mut Self {
        self.put("columns", json!(columns));
        self.list("rows", rows.into_iter().map(Value::Array).collect(), total);
        self.list.iter_mut().for_each(|l| l.least = 1);
        self
    }
    /// The one list from which items are dropped if the answer gets too long.
    pub fn list(&mut self, name: &'static str, items: Vec<Value>, total: usize) -> &mut Self {
        self.list = Some(List { name, total: total.max(items.len()), least: 0 });
        self.put(name, items)
    }
    /// Whether the list was cut, or would be to fit into `most` bytes.
    pub fn is_cut(&self, most: usize) -> bool {
        let Some(List { name, total, .. }) = self.list else { return false };
        let shown = self.items(name).map_or(0, |i| self.fields[i].1.as_array().map_or(0, Vec::len));
        shown < total || self.text().len() + MORE > most
    }

    fn items(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.0 == name)
    }
    fn text(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// The answer as JSON of at most `most` bytes, as they are sent: a character may be four of them,
    /// or six once it is escaped. The example is shortened first and then dropped, the list loses
    /// items, and at last whatever is left has its longest texts shortened. `more` counts the items that
    /// were left out.
    pub fn finish(mut self, most: usize) -> String {
        let room = most.saturating_sub(MORE);
        while self.text().len() > room
            && let Some(at) = self.example.and_then(|name| self.items(name))
        {
            if !shorten([&mut self.fields[at].1].into_iter()) {
                self.fields.remove(at);
            }
        }
        let Some(List { name, total, least }) = self.list else { return self.text() };
        let Some(at) = self.items(name) else { return self.text() };
        let mut size = self.text().len();
        let mut shown = 0;
        if let Some(items) = self.fields[at].1.as_array_mut() {
            while size > room
                && items.len() > least
                && let Some(last) = items.pop()
            {
                size -= last.to_string().len() + usize::from(!items.is_empty());
            }
            shown = items.len();
        }
        while self.text().len() > room {
            let rest = self.fields.iter_mut().filter(|f| !EXACT.contains(&f.0)).map(|f| &mut f.1);
            if !shorten(rest) {
                break;
            }
        }
        if shown < total {
            self.fields.insert(at + 1, ("more", json!(total - shown)));
        }
        self.text()
    }
}

/// Room for `"more":123456,`.
const MORE: usize = 16;
/// Bytes of a text that is not worth shortening.
const SHORT: usize = 24;

/// Where the names are that the next call needs as they are.
const EXACT: [&str; 5] = ["project", "run", "a", "b", "next_hint"];

/// Halves the longest text in `values`, unless all of them are short.
fn shorten<'a>(values: impl Iterator<Item = &'a mut Value>) -> bool {
    fn longest(v: &mut Value) -> Option<&mut String> {
        match v {
            Value::String(s) => Some(s),
            Value::Array(a) => a.iter_mut().filter_map(longest).max_by_key(|s| s.len()),
            Value::Object(o) => o.values_mut().filter_map(longest).max_by_key(|s| s.len()),
            _ => None,
        }
    }
    let text = values.filter_map(longest).max_by_key(|s| s.len());
    let Some(text) = text.filter(|s| s.len() > SHORT) else { return false };
    *text = clip(text, text.chars().count() / 2);
    true
}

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
    fn the_example_gives_way_before_the_rows_and_one_row_always_stays() {
        // Three bytes a character, and six where it has to be escaped.
        for c in ["a", "题", "😀", "\u{7f}\"", "\u{1}"] {
            let answer = |rows: usize, text: usize, example: usize| {
                let long = |n: usize| json!(c.repeat(n));
                let mut a = Answer::default();
                a.put("run", "r").table(&["episode", "env"], vec![vec![json!(7), long(text)]; rows], rows);
                let diff = json!([long(example), long(example)]);
                a.example("example", json!({ "passed": 6, "diff": diff })).put("next_hint", "x()");
                let text = a.finish(BRIEF);
                assert!(text.len() <= BRIEF, "{} bytes: {text}", text.len());
                serde_json::from_str::<Value>(&text).unwrap()
            };
            // All rows fit once the example is shorter.
            let v = answer(3, 20, 800);
            assert_eq!((v["rows"].as_array().unwrap().len(), v.get("more")), (3, None), "{v}");
            assert!(v["example"]["passed"] == 6 && v["example"]["diff"][1].as_str().unwrap().ends_with('…'), "{v}");
            // So many rows leave no room for it.
            let v = answer(200, 10, 10);
            let shown = v["rows"].as_array().unwrap().len();
            assert!(shown > 1 && v["more"] == 200 - shown && v.get("example").is_none(), "{v}");
            // One that is too long itself is cut, not left out.
            let v = answer(2, 5_000, 0);
            assert!(v["rows"][0][0] == 7 && v["rows"][0][1].as_str().unwrap().ends_with('…'), "{v}");
            assert_eq!((v["rows"].as_array().unwrap().len(), &v["more"]), (1, &json!(1)));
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
