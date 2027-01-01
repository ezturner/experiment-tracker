//! Cells of an arbitrary record batch, read and written the same way by the server, the CLI and
//! the UI.

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type},
};
use arrow_schema::{DataType, Schema};
use serde_json::{Value, json};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Cell<'a> {
    Null,
    Bool(bool),
    Int(i64),
    /// Beyond `i64`, for counters.
    Big(u64),
    Float(f64),
    /// Kept apart, so that `0.1` does not turn into `0.10000000149011612`.
    Single(f32),
    Text(&'a str),
}

impl Cell<'_> {
    pub fn is_nan(self) -> bool {
        self.number().is_some_and(f64::is_nan)
    }
    pub fn number(self) -> Option<f64> {
        match self {
            Self::Int(v) => Some(v as f64),
            Self::Big(v) => Some(v as f64),
            Self::Float(v) => Some(v),
            Self::Single(v) => Some(f64::from(v)),
            _ => None,
        }
    }
}

/// The shortest text that reads back as the same value. Nothing at all for NULL.
impl fmt::Display for Cell<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => Ok(()),
            Self::Bool(v) => v.fmt(f),
            Self::Int(v) => v.fmt(f),
            Self::Big(v) => v.fmt(f),
            Self::Float(v) => v.fmt(f),
            Self::Single(v) => v.fmt(f),
            Self::Text(v) => v.fmt(f),
        }
    }
}

/// Whether `cell` can read a column of this type.
pub fn is_plain(t: &DataType) -> bool {
    use DataType::*;
    matches!(t, Boolean | Int32 | Int64 | UInt64 | Float32 | Float64 | Utf8)
}

pub fn is_number(t: &DataType) -> bool {
    use DataType::*;
    matches!(t, Int32 | Int64 | UInt64 | Float32 | Float64)
}

/// One value of a column with a type that [`is_plain`]; NULL for any other.
pub fn cell(a: &dyn Array, row: usize) -> Cell<'_> {
    if row >= a.len() || a.is_null(row) {
        return Cell::Null;
    }
    match a.data_type() {
        DataType::Boolean => Cell::Bool(a.as_boolean().value(row)),
        DataType::Int32 => Cell::Int(a.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => Cell::Int(a.as_primitive::<Int64Type>().value(row)),
        DataType::UInt64 => {
            let v = a.as_primitive::<UInt64Type>().value(row);
            i64::try_from(v).map_or(Cell::Big(v), Cell::Int)
        }
        DataType::Float32 => Cell::Single(a.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => Cell::Float(a.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => Cell::Text(a.as_string::<i32>().value(row)),
        _ => Cell::Null,
    }
}

/// Names, then rows, separated by tabs: what a spreadsheet takes from the clipboard. Tabs and line
/// breaks inside a value become spaces.
pub fn tsv(b: &RecordBatch) -> String {
    let clean = |s: String| if s.contains(['\t', '\n', '\r']) { s.replace(['\t', '\n', '\r'], " ") } else { s };
    let schema = b.schema();
    let mut out: String = schema.fields().iter().map(|f| clean(f.name().clone())).collect::<Vec<_>>().join("\t");
    out.push('\n');
    for row in 0..b.num_rows() {
        for (i, c) in b.columns().iter().enumerate() {
            if i > 0 {
                out.push('\t');
            }
            out.push_str(&clean(cell(c, row).to_string()));
        }
        out.push('\n');
    }
    out
}

/// Bytes the rows of `b` take up. Arrays often share larger buffers with others, which
/// [`RecordBatch::get_array_memory_size`] counts in full for every one of them.
pub fn data_size(b: &RecordBatch) -> usize {
    let size = |c: &dyn Array| c.to_data().get_slice_memory_size().unwrap_or_else(|_| c.get_array_memory_size());
    b.columns().iter().map(|c| size(c)).sum()
}

/// What the columns are called where names must differ, as in a JSON object: the second `name` is
/// `name_2`.
pub fn labels(schema: &Schema) -> Vec<String> {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut out: Vec<String> = vec![];
    for name in &names {
        let mut label = (*name).to_owned();
        let mut n = 1;
        // A name that stands in the schema itself is never given to another column.
        while out.contains(&label) || (n > 1 && names.contains(&label.as_str())) {
            n += 1;
            label = format!("{name}_{n}");
        }
        out.push(label);
    }
    out
}

/// One object per row, by [`labels`]. JSON has no NaN or infinity, so those are strings, as
/// everywhere in the API.
pub fn json(b: &RecordBatch) -> Vec<Value> {
    let labels = labels(&b.schema());
    let value = |c: Cell<'_>| match c {
        Cell::Null => Value::Null,
        Cell::Bool(v) => json!(v),
        Cell::Int(v) => json!(v),
        Cell::Big(v) => json!(v),
        Cell::Text(v) => json!(v),
        Cell::Float(_) | Cell::Single(_) => match c.number().unwrap_or(f64::NAN) {
            v if v.is_nan() => json!("NaN"),
            v if v == f64::INFINITY => json!("Infinity"),
            v if v == f64::NEG_INFINITY => json!("-Infinity"),
            // The digits of the single, not those of its conversion.
            v => c.to_string().parse::<f64>().map_or(json!(v), |v| json!(v)),
        },
    };
    let row = |r: usize| {
        let cells = labels.iter().zip(b.columns()).map(|(l, c)| (l.clone(), value(cell(c, r))));
        Value::Object(cells.collect())
    };
    (0..b.num_rows()).map(row).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BooleanArray, Float32Array, Float64Array, Int64Array, StringArray, UInt64Array};
    use std::sync::Arc;

    #[test]
    fn cells_keep_null_nan_and_precision_apart() {
        let columns: [(&str, ArrayRef); 6] = [
            ("text", Arc::new(StringArray::from(vec![Some("a\tb"), None]))),
            ("n", Arc::new(Int64Array::from(vec![Some(-3), None]))),
            ("big", Arc::new(UInt64Array::from(vec![u64::MAX, 7]))),
            ("f", Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(2e-4)]))),
            ("s", Arc::new(Float32Array::from(vec![0.1, f32::INFINITY]))),
            ("dead", Arc::new(BooleanArray::from(vec![true, false]))),
        ];
        let b = RecordBatch::try_from_iter(columns).unwrap();
        assert!(cell(b.column(3), 0).is_nan() && cell(b.column(1), 1) == Cell::Null);
        assert_eq!(cell(b.column(2), 0), Cell::Big(u64::MAX));
        assert_eq!(cell(b.column(2), 1), Cell::Int(7));
        assert_eq!(cell(b.column(0), 99), Cell::Null);
        let lines = tsv(&b);
        let mut lines = lines.lines();
        assert_eq!(lines.next(), Some("text\tn\tbig\tf\ts\tdead"));
        assert_eq!(lines.next(), Some("a b\t-3\t18446744073709551615\tNaN\t0.1\ttrue"));
        assert_eq!(lines.next(), Some("\t\t7\t0.0002\tinf\tfalse"));
        let rows = json(&b);
        assert_eq!(rows[0]["f"], "NaN");
        assert_eq!(rows[0]["s"], 0.1);
        assert_eq!((&rows[1]["n"], &rows[1]["s"]), (&Value::Null, &json!("Infinity")));
    }

    #[test]
    fn rows_are_measured_without_the_buffers_behind_them() {
        let n: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8000));
        let s: ArrayRef = Arc::new(StringArray::from_iter_values((0..8000).map(|i| format!("{i:04}"))));
        let all = RecordBatch::try_from_iter([("n", n.clone()), ("m", n), ("s", s)]).unwrap();
        // Two numbers, four letters and where they end.
        for (b, rows) in [(all.clone(), 8000), (all.slice(4000, 10), 10)] {
            assert!((rows * 24..=rows * 24 + 4).contains(&data_size(&b)), "{rows} rows, {} bytes", data_size(&b));
        }
    }

    #[test]
    fn columns_of_one_name_all_reach_json() {
        let one = |v: i64| Arc::new(Int64Array::from(vec![v])) as ArrayRef;
        let fields =
            ["name", "name", "name_2", "name", "x"].map(|n| arrow_schema::Field::new(n, DataType::Int64, true));
        let b = RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), (1..=5).map(one).collect()).unwrap();
        assert_eq!(labels(&b.schema()), ["name", "name_3", "name_2", "name_4", "x"]);
        assert_eq!(json(&b), [json!({ "name": 1, "name_3": 2, "name_2": 3, "name_4": 4, "x": 5 })]);
    }
}
