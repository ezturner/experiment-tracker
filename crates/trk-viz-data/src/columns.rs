//! Typed access to the columns of one record batch.

use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type},
};
use trk_core::{Error, NULL, Result};

pub struct Columns<'a>(pub &'a RecordBatch);

impl<'a> Columns<'a> {
    pub fn get(&self, name: &str) -> Result<&'a ArrayRef> {
        self.0.column_by_name(name).ok_or_else(|| Error::Corrupt(format!("the response has no '{name}' column")))
    }
    fn typed<T: 'static>(&self, name: &str) -> Result<&'a T> {
        self.get(name)?
            .as_any()
            .downcast_ref()
            .ok_or_else(|| Error::Corrupt(format!("column '{name}' has an unexpected type")))
    }
    pub fn i32(&self, name: &str) -> Result<&'a [i32]> {
        Ok(self.typed::<Int32Array>(name)?.values())
    }
    pub fn i64(&self, name: &str) -> Result<&'a [i64]> {
        Ok(self.typed::<Int64Array>(name)?.values())
    }
    pub fn u64(&self, name: &str) -> Result<&'a [u64]> {
        Ok(self.typed::<UInt64Array>(name)?.values())
    }
    pub fn text(&self, name: &str) -> Result<&'a StringArray> {
        self.typed(name)
    }
    pub fn optional_i32(&self, name: &str) -> Option<&'a [i32]> {
        self.0.column_by_name(name)?.as_primitive_opt::<Int32Type>().map(|a| &a.values()[..])
    }
    /// Nulls become [`NULL`].
    pub fn nullable_i64(&self, name: &str) -> Result<Vec<i64>> {
        Ok(self.typed::<Int64Array>(name)?.iter().map(|v| v.unwrap_or(NULL)).collect())
    }
    /// `f32` or `f64` storage; nulls become NaN.
    pub fn floats(&self, name: &str) -> Result<Vec<f64>> {
        let a = self.get(name)?;
        if let Some(v) = a.as_primitive_opt::<Float32Type>() {
            Ok(floats32(v))
        } else if let Some(v) = a.as_primitive_opt::<Float64Type>() {
            Ok(floats64(v))
        } else {
            Err(Error::Corrupt(format!("column '{name}' does not hold floats")))
        }
    }
}

fn floats32(a: &Float32Array) -> Vec<f64> {
    match a.null_count() {
        0 => a.values().iter().map(|v| f64::from(*v)).collect(),
        _ => a.iter().map(|v| v.map_or(f64::NAN, f64::from)).collect(),
    }
}
fn floats64(a: &Float64Array) -> Vec<f64> {
    match a.null_count() {
        0 => a.values().to_vec(),
        _ => a.iter().map(|v| v.unwrap_or(f64::NAN)).collect(),
    }
}

/// Any numeric column as `f64`, with a flag per row that has no value. `None` for text.
pub fn numbers(a: &ArrayRef) -> Option<(Vec<f64>, Vec<bool>)> {
    let values = if let Some(v) = a.as_primitive_opt::<Float64Type>() {
        floats64(v)
    } else if let Some(v) = a.as_primitive_opt::<Float32Type>() {
        floats32(v)
    } else if let Some(v) = a.as_primitive_opt::<Int64Type>() {
        v.values().iter().map(|v| *v as f64).collect()
    } else if let Some(v) = a.as_primitive_opt::<Int32Type>() {
        v.values().iter().map(|v| f64::from(*v)).collect()
    } else {
        a.as_primitive_opt::<UInt64Type>()?.values().iter().map(|v| *v as f64).collect()
    };
    Some((values, (0..a.len()).map(|i| a.is_null(i)).collect()))
}
