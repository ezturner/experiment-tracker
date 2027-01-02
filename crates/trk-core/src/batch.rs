//! Ingest batches as the DAL sees them.

use crate::NULL;
#[cfg(feature = "arrow")]
use crate::{Error, GlobalAttemptId, ProjectId, Result, RunId, WriterId};
#[cfg(feature = "arrow")]
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int32Type, Int64Type},
};
#[cfg(feature = "arrow")]
use arrow_buffer::{BooleanBuffer, NullBuffer};
#[cfg(feature = "arrow")]
use arrow_schema::{DataType, Field, Schema};
#[cfg(feature = "arrow")]
use bytes::Bytes;
use serde::{Deserialize, Serialize};
#[cfg(feature = "arrow")]
use std::sync::Arc;

/// Dual-clock, MVCC-aware batch from one writer. A higher `seq` wins at the same
/// `(attempt, writer, metric, step)`.
#[cfg(feature = "arrow")]
#[derive(Clone, Debug)]
pub struct BatchV4 {
    pub project: ProjectId,
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub writer: WriterId,
    pub seq: i64,
    /// BLAKE3 of the canonical frame: same key and digest is a retry, same key and another digest is
    /// a conflict.
    pub digest: [u8; 32],
    /// `metric:i32, step:i64?, time_ms:i64?, source_step:i64?, value:f64?, is_nan:bool`
    pub scalars: Option<RecordBatch>,
    pub fixed_counts: Option<FixedCountsBatch>,
    /// The TRKB frame this came from, logged to the WAL as is. `None` re-encodes the batch.
    pub frame: Option<Bytes>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FixedCountsBatch {
    pub series: Vec<FixedCountsSeries>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FixedCountsSeries {
    pub metric: i32,
    pub schema_id: u32,
    /// `0` means logical order already.
    pub placement_id: u32,
    pub width: u32,
    pub steps: Vec<i64>,
    /// [`NULL`] where absent; same length as `steps`.
    pub times_ms: Vec<i64>,
    /// `steps.len() * width` values, one step after another.
    pub counts: Counts,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Counts {
    U32(Vec<u32>),
    U64(Vec<u64>),
}

impl Counts {
    pub fn len(&self) -> usize {
        match self {
            Self::U32(v) => v.len(),
            Self::U64(v) => v.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermarks {
    /// Accepted into server memory.
    pub received_step: Option<i64>,
    /// Synced to the WAL.
    pub durable_step: Option<i64>,
    /// Queryable.
    pub visible_step: Option<i64>,
    /// Sealed into object storage. Always `None` in the single-node modes.
    pub remote_step: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub snapshot: i64,
    pub duplicate: bool,
    pub watermarks: Watermarks,
}

/// Plain columns behind a scalar batch. [`NULL`] marks a missing step or time; NaN marks a NaN.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScalarColumns {
    pub metric: Vec<i32>,
    pub step: Vec<i64>,
    pub time_ms: Vec<i64>,
    pub source_step: Vec<i64>,
    pub value: Vec<f64>,
}

#[cfg(feature = "arrow")]
pub(crate) fn nullable_i64(v: Vec<i64>) -> Int64Array {
    if v.contains(&NULL) {
        let nulls = NullBuffer::new(BooleanBuffer::from_iter(v.iter().map(|x| *x != NULL)));
        Int64Array::new(v.into(), Some(nulls))
    } else {
        v.into()
    }
}

/// `value` is NULL and `is_nan` true for a NaN, so SQL engines cannot mistake it for a number.
#[cfg(feature = "arrow")]
pub(crate) fn value_and_is_nan(v: Vec<f64>) -> (Float64Array, BooleanArray) {
    let is_nan = BooleanBuffer::from_iter(v.iter().map(|x| x.is_nan()));
    if is_nan.count_set_bits() == 0 {
        return (v.into(), BooleanArray::new(is_nan, None));
    }
    let valid = NullBuffer::new(!&is_nan);
    let v = v.into_iter().map(|x| if x.is_nan() { 0.0 } else { x }).collect::<Vec<_>>();
    (Float64Array::new(v.into(), Some(valid)), BooleanArray::new(is_nan, None))
}

impl ScalarColumns {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            metric: Vec::with_capacity(n),
            step: Vec::with_capacity(n),
            time_ms: Vec::with_capacity(n),
            source_step: Vec::with_capacity(n),
            value: Vec::with_capacity(n),
        }
    }

    pub fn push(&mut self, metric: i32, step: Option<i64>, time_ms: Option<i64>, source_step: Option<i64>, value: f64) {
        self.metric.push(metric);
        self.step.push(step.unwrap_or(NULL));
        self.time_ms.push(time_ms.unwrap_or(NULL));
        self.source_step.push(source_step.unwrap_or(NULL));
        self.value.push(value);
    }

    pub fn len(&self) -> usize {
        self.metric.len()
    }
    pub fn is_empty(&self) -> bool {
        self.metric.is_empty()
    }

    #[cfg(feature = "arrow")]
    pub fn into_batch(self) -> Result<RecordBatch> {
        let (value, is_nan) = value_and_is_nan(self.value);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(self.metric)),
            Arc::new(nullable_i64(self.step)),
            Arc::new(nullable_i64(self.time_ms)),
            Arc::new(nullable_i64(self.source_step)),
            Arc::new(value),
            Arc::new(is_nan),
        ];
        Ok(RecordBatch::try_new(ingest_schema(), columns)?)
    }
}

#[cfg(feature = "arrow")]
pub fn ingest_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("metric", DataType::Int32, false),
        Field::new("step", DataType::Int64, true),
        Field::new("time_ms", DataType::Int64, true),
        Field::new("source_step", DataType::Int64, true),
        Field::new("value", DataType::Float64, true),
        Field::new("is_nan", DataType::Boolean, false),
    ]))
}

/// Typed access to a scalar batch, checked once.
#[cfg(feature = "arrow")]
pub struct ScalarView<'a> {
    pub metric: &'a [i32],
    step: &'a Int64Array,
    time_ms: &'a Int64Array,
    source_step: &'a Int64Array,
    value: &'a Float64Array,
    is_nan: &'a BooleanArray,
}

#[cfg(feature = "arrow")]
#[inline]
fn or_null(a: &Int64Array, i: usize) -> i64 {
    if a.is_null(i) { NULL } else { a.value(i) }
}

#[cfg(feature = "arrow")]
impl<'a> ScalarView<'a> {
    pub fn new(batch: &'a RecordBatch) -> Result<Self> {
        let column = |name: &str, ty: DataType| {
            let c = batch.column_by_name(name).ok_or_else(|| Error::Invalid(format!("missing column {name}")))?;
            if *c.data_type() != ty {
                return Err(Error::Invalid(format!("column {name} must be {ty}, not {}", c.data_type())));
            }
            Ok(c)
        };
        let metric = column("metric", DataType::Int32)?.as_primitive::<Int32Type>();
        let is_nan = column("is_nan", DataType::Boolean)?.as_boolean();
        if metric.null_count() > 0 || is_nan.null_count() > 0 {
            return Err(Error::invalid("metric and is_nan cannot be null"));
        }
        let value = column("value", DataType::Float64)?.as_primitive::<Float64Type>();
        // A null value is only meaningful as a NaN.
        if (0..value.len()).any(|i| value.is_null(i) && !is_nan.value(i)) {
            return Err(Error::invalid("value is null but is_nan is false"));
        }
        Ok(Self {
            metric: metric.values(),
            step: column("step", DataType::Int64)?.as_primitive::<Int64Type>(),
            time_ms: column("time_ms", DataType::Int64)?.as_primitive::<Int64Type>(),
            source_step: column("source_step", DataType::Int64)?.as_primitive::<Int64Type>(),
            value,
            is_nan,
        })
    }

    pub fn len(&self) -> usize {
        self.metric.len()
    }
    pub fn is_empty(&self) -> bool {
        self.metric.is_empty()
    }
    #[inline]
    pub fn step(&self, i: usize) -> i64 {
        or_null(self.step, i)
    }
    #[inline]
    pub fn time_ms(&self, i: usize) -> i64 {
        or_null(self.time_ms, i)
    }
    #[inline]
    pub fn source_step(&self, i: usize) -> i64 {
        or_null(self.source_step, i)
    }
    #[inline]
    pub fn value(&self, i: usize) -> f64 {
        if self.is_nan.value(i) { f64::NAN } else { self.value.value(i) }
    }

    pub fn to_columns(&self) -> ScalarColumns {
        let mut out = ScalarColumns::with_capacity(self.len());
        for i in 0..self.len() {
            out.metric.push(self.metric[i]);
            out.step.push(self.step(i));
            out.time_ms.push(self.time_ms(i));
            out.source_step.push(self.source_step(i));
            out.value.push(self.value(i));
        }
        out
    }
}
