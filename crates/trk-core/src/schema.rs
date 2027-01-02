//! Arrow schemas for every query response (`spec/api.md`, section 4).
//!
//! Aggregated tiles use **non-nullable** floats with IEEE NaN, so a GPU upload never reads the
//! zero hiding behind a null. Raw rows use a nullable `value` plus `is_nan`.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrecisionMode {
    /// `f32` columns only when every value in them survives the trip; otherwise `f64`.
    #[default]
    Exact,
    /// Always `f32`, for drawing.
    F32Display,
}

#[cfg(feature = "arrow")]
mod arrow_schemas {
    use super::PrecisionMode;
    use crate::{
        Result,
        batch::{nullable_i64, value_and_is_nan},
        float::fits_f32,
    };
    use arrow_array::{ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn floats<const N: usize>(columns: [Vec<f64>; N], precision: PrecisionMode) -> [ArrayRef; N] {
        // One type across the columns, so a client can upload them as one vertex format.
        let single = precision == PrecisionMode::F32Display || columns.iter().flatten().all(|v| fits_f32(*v));
        columns.map(|c| {
            if single {
                Arc::new(Float32Array::from_iter_values(c.into_iter().map(|v| v as f32))) as ArrayRef
            } else {
                Arc::new(Float64Array::from(c)) as ArrayRef
            }
        })
    }
    fn i32s(v: Vec<i32>) -> ArrayRef {
        Arc::new(Int32Array::from(v))
    }
    fn i64s(v: Vec<i64>) -> ArrayRef {
        Arc::new(Int64Array::from(v))
    }

    /// Columns are non-nullable unless listed in `nullable`.
    fn batch(columns: Vec<(&str, ArrayRef)>, nullable: &[&str]) -> Result<RecordBatch> {
        let fields: Vec<Field> =
            columns.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), nullable.contains(n))).collect();
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns.into_iter().map(|(_, a)| a).collect())?)
    }

    /// `metric bucket min max median count nan_count max_step max_writer`, ordered `metric, bucket`.
    ///
    /// Under `all_attempts` a trailing `attempt:i32` is added and rows are ordered
    /// `metric, attempt, bucket`, because overlapping attempts would otherwise be indistinguishable.
    #[derive(Clone, Debug, Default)]
    pub struct Bands {
        pub metric: Vec<i32>,
        pub bucket: Vec<i64>,
        pub min: Vec<f64>,
        pub max: Vec<f64>,
        pub median: Vec<f64>,
        pub count: Vec<i64>,
        pub nan_count: Vec<i64>,
        /// `-1` when the bucket holds only NaNs.
        pub max_step: Vec<i64>,
        pub max_writer: Vec<i32>,
        pub attempt: Option<Vec<i32>>,
    }

    impl Bands {
        pub fn into_batch(self, precision: PrecisionMode) -> Result<RecordBatch> {
            let [min, max, median] = floats([self.min, self.max, self.median], precision);
            let mut c = vec![
                ("metric", i32s(self.metric)),
                ("bucket", i64s(self.bucket)),
                ("min", min),
                ("max", max),
                ("median", median),
                ("count", i64s(self.count)),
                ("nan_count", i64s(self.nan_count)),
                ("max_step", i64s(self.max_step)),
                ("max_writer", i32s(self.max_writer)),
            ];
            c.extend(self.attempt.map(|a| ("attempt", i32s(a))));
            batch(c, &[])
        }
    }

    /// `metric bucket min max last last_step count nan_count writer`, ordered `writer, metric, bucket`
    /// (`writer, metric, attempt, bucket` plus a trailing `attempt` under `all_attempts`).
    #[derive(Clone, Debug, Default)]
    pub struct Chart {
        pub metric: Vec<i32>,
        pub bucket: Vec<i64>,
        pub min: Vec<f64>,
        pub max: Vec<f64>,
        pub last: Vec<f64>,
        pub last_step: Vec<i64>,
        pub count: Vec<i64>,
        pub nan_count: Vec<i64>,
        pub writer: Vec<i32>,
        pub attempt: Option<Vec<i32>>,
    }

    impl Chart {
        pub fn into_batch(self, precision: PrecisionMode) -> Result<RecordBatch> {
            let [min, max, last] = floats([self.min, self.max, self.last], precision);
            let mut c = vec![
                ("metric", i32s(self.metric)),
                ("bucket", i64s(self.bucket)),
                ("min", min),
                ("max", max),
                ("last", last),
                ("last_step", i64s(self.last_step)),
                ("count", i64s(self.count)),
                ("nan_count", i64s(self.nan_count)),
                ("writer", i32s(self.writer)),
            ];
            c.extend(self.attempt.map(|a| ("attempt", i32s(a))));
            batch(c, &[])
        }
    }

    /// `writer metric step? value? is_nan time_ms? source_step? attempt seq revision`, ordered
    /// `writer, metric, step`.
    #[derive(Clone, Debug, Default)]
    pub struct Scan {
        pub writer: Vec<i32>,
        pub metric: Vec<i32>,
        pub step: Vec<i64>,
        pub value: Vec<f64>,
        pub time_ms: Vec<i64>,
        pub source_step: Vec<i64>,
        pub attempt: Vec<i32>,
        pub seq: Vec<i64>,
        pub revision: Vec<i64>,
    }

    impl Scan {
        pub fn into_batch(self) -> Result<RecordBatch> {
            let (value, is_nan) = value_and_is_nan(self.value);
            batch(
                vec![
                    ("writer", i32s(self.writer)),
                    ("metric", i32s(self.metric)),
                    ("step", Arc::new(nullable_i64(self.step))),
                    ("value", Arc::new(value)),
                    ("is_nan", Arc::new(is_nan)),
                    ("time_ms", Arc::new(nullable_i64(self.time_ms))),
                    ("source_step", Arc::new(nullable_i64(self.source_step))),
                    ("attempt", i32s(self.attempt)),
                    ("seq", i64s(self.seq)),
                    ("revision", i64s(self.revision)),
                ],
                &["step", "value", "time_ms", "source_step"],
            )
        }
    }

    /// `writer metric minimum maximum last samples nan_count`, ordered `writer, metric`.
    #[derive(Clone, Debug, Default)]
    pub struct SummaryRows {
        pub writer: Vec<i32>,
        pub metric: Vec<i32>,
        pub minimum: Vec<f64>,
        pub maximum: Vec<f64>,
        pub last: Vec<f64>,
        pub samples: Vec<i64>,
        pub nan_count: Vec<i64>,
    }

    impl SummaryRows {
        pub fn into_batch(self) -> Result<RecordBatch> {
            batch(
                vec![
                    ("writer", i32s(self.writer)),
                    ("metric", i32s(self.metric)),
                    ("minimum", Arc::new(Float64Array::from(self.minimum))),
                    ("maximum", Arc::new(Float64Array::from(self.maximum))),
                    ("last", Arc::new(Float64Array::from(self.last))),
                    ("samples", i64s(self.samples)),
                    ("nan_count", i64s(self.nan_count)),
                ],
                &[],
            )
        }
    }

    /// `layer bucket min max median count nan_count`, ordered `layer, bucket`. Always `f32`.
    #[derive(Clone, Debug, Default)]
    pub struct Heatmap {
        pub layer: Vec<i32>,
        pub bucket: Vec<i64>,
        pub min: Vec<f64>,
        pub max: Vec<f64>,
        pub median: Vec<f64>,
        pub count: Vec<i64>,
        pub nan_count: Vec<i64>,
    }

    impl Heatmap {
        pub fn into_batch(self) -> Result<RecordBatch> {
            let [min, max, median] = floats([self.min, self.max, self.median], PrecisionMode::F32Display);
            batch(
                vec![
                    ("layer", i32s(self.layer)),
                    ("bucket", i64s(self.bucket)),
                    ("min", min),
                    ("max", max),
                    ("median", median),
                    ("count", i64s(self.count)),
                    ("nan_count", i64s(self.nan_count)),
                ],
                &[],
            )
        }
    }

    /// `layer expert count observed_steps`, ordered `layer, expert`, in logical expert order.
    #[derive(Clone, Debug, Default)]
    pub struct RoutingSum {
        pub layer: Vec<i32>,
        pub expert: Vec<i32>,
        pub count: Vec<u64>,
        pub observed_steps: Vec<i64>,
    }

    impl RoutingSum {
        pub fn into_batch(self) -> Result<RecordBatch> {
            batch(
                vec![
                    ("layer", i32s(self.layer)),
                    ("expert", i32s(self.expert)),
                    ("count", Arc::new(UInt64Array::from(self.count))),
                    ("observed_steps", i64s(self.observed_steps)),
                ],
                &[],
            )
        }
    }

    /// `metric step writer attempt value? is_nan`, strictly ordered `metric, step, writer`.
    /// `step` holds milliseconds for wall-time metrics.
    #[derive(Clone, Debug, Default)]
    pub struct Find {
        pub metric: Vec<i32>,
        pub step: Vec<i64>,
        pub writer: Vec<i32>,
        pub attempt: Vec<i32>,
        pub value: Vec<f64>,
    }

    impl Find {
        pub fn into_batch(self) -> Result<RecordBatch> {
            let (value, is_nan) = value_and_is_nan(self.value);
            batch(
                vec![
                    ("metric", i32s(self.metric)),
                    ("step", i64s(self.step)),
                    ("writer", i32s(self.writer)),
                    ("attempt", i32s(self.attempt)),
                    ("value", Arc::new(value)),
                    ("is_nan", Arc::new(is_nan)),
                ],
                &["value"],
            )
        }
    }

    /// Fixed leading columns of `/runs/columns`; requested summary and config columns follow.
    pub fn runs_fields() -> Vec<Field> {
        vec![
            Field::new("run_id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("state", DataType::Utf8, false),
            Field::new("step", DataType::Int64, true),
            Field::new("spike_count", DataType::Int32, false),
            Field::new("nan_count", DataType::Int32, false),
        ]
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::{NULL, ipc};
        use arrow_array::{Array, cast::AsArray};

        fn bands(min: f64) -> Bands {
            Bands {
                metric: vec![1],
                bucket: vec![0],
                min: vec![min],
                max: vec![2.0],
                median: vec![f64::NAN],
                count: vec![3],
                nan_count: vec![1],
                max_step: vec![4],
                max_writer: vec![5],
                attempt: None,
            }
        }

        #[test]
        fn tiles_are_non_nullable_and_narrow_only_when_exact() {
            for (min, precision, ty) in [
                (0.5, PrecisionMode::Exact, DataType::Float32),
                (0.1, PrecisionMode::Exact, DataType::Float64),
                (0.1, PrecisionMode::F32Display, DataType::Float32),
            ] {
                let b = bands(min).into_batch(precision).unwrap();
                assert!(b.schema().fields().iter().all(|f| !f.is_nullable()));
                for name in ["min", "max", "median"] {
                    let c = b.column_by_name(name).unwrap();
                    assert_eq!((c.data_type(), c.null_count()), (&ty, 0), "{name}");
                }
            }
            let b = bands(0.5).into_batch(PrecisionMode::Exact).unwrap();
            assert!(
                b.column_by_name("median").unwrap().as_primitive::<arrow_array::types::Float32Type>().value(0).is_nan()
            );
        }

        #[test]
        fn raw_rows_pair_null_with_is_nan() {
            let scan = Scan {
                writer: vec![1, 1],
                metric: vec![2, 2],
                step: vec![3, 4],
                value: vec![f64::NAN, 1.0],
                time_ms: vec![NULL, 5],
                source_step: vec![NULL; 2],
                attempt: vec![1; 2],
                seq: vec![1; 2],
                revision: vec![1; 2],
            };
            let b = scan.into_batch().unwrap();
            let v = b.column_by_name("value").unwrap();
            assert!(v.is_null(0) && v.is_valid(1));
            assert!(b.column_by_name("is_nan").unwrap().as_boolean().value(0));
            assert!(b.column_by_name("time_ms").unwrap().is_null(0));
        }

        #[test]
        fn ipc_round_trips_both_ways() {
            let b = bands(0.1).into_batch(PrecisionMode::Exact).unwrap();
            let meta = vec![("k".to_owned(), "v".to_owned())];
            for c in [ipc::Compression::None, ipc::Compression::Lz4] {
                let (back, m) = ipc::read_file(&ipc::write_file(&b, c, &meta).unwrap()).unwrap();
                assert_eq!(back.schema(), b.schema());
                assert_eq!(back.column(2), b.column(2));
                assert_eq!(m, meta);
            }
            assert!(ipc::read_file(b"nonsense").is_err());
        }
    }
}

#[cfg(feature = "arrow")]
pub use arrow_schemas::*;
