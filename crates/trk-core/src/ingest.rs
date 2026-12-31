//! JSON ingest, for `curl`, debugging and adapters. The server resolves metric names, turns the
//! body into columns and logs the same TRKB frame a binary client would have sent.

use crate::{
    Counts, Error, FixedCountsBatch, FixedCountsSeries, NULL, Result, ScalarColumns, check_step, float::Float,
};
use serde::{Deserialize, Serialize};

/// Metrics can be named or addressed by interned id.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MetricRef {
    Id(i32),
    Name(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JsonPoint {
    pub metric: MetricRef,
    #[serde(default)]
    pub step: Option<i64>,
    #[serde(default)]
    pub time_ms: Option<i64>,
    #[serde(default)]
    pub source_step: Option<i64>,
    /// `null` means NaN; leaving the field out is an error.
    pub value: Float,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JsonSeries {
    pub metric: MetricRef,
    #[serde(default)]
    pub steps: Vec<i64>,
    #[serde(default)]
    pub times_ms: Vec<i64>,
    pub values: Vec<Float>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JsonCounts {
    pub metric: MetricRef,
    pub step: i64,
    #[serde(default)]
    pub time_ms: Option<i64>,
    pub schema_id: u32,
    #[serde(default)]
    pub placement_id: u32,
    pub counts: Vec<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonBatch {
    pub attempt: i32,
    pub writer: i32,
    pub seq: i64,
    #[serde(default)]
    pub points: Vec<JsonPoint>,
    #[serde(default)]
    pub series: Vec<JsonSeries>,
    #[serde(default)]
    pub fixed_counts: Vec<JsonCounts>,
}

impl JsonBatch {
    /// Every metric mentioned, so names can be interned in one call.
    pub fn metrics(&self) -> impl Iterator<Item = &MetricRef> {
        let scalars = self.points.iter().map(|p| &p.metric).chain(self.series.iter().map(|s| &s.metric));
        scalars.chain(self.fixed_counts.iter().map(|c| &c.metric))
    }

    pub fn into_columns(self, id: impl Fn(&MetricRef) -> Result<i32>) -> Result<(ScalarColumns, FixedCountsBatch)> {
        let mut c = ScalarColumns::with_capacity(self.points.len());
        for p in self.points {
            p.step.map_or(Ok(()), check_step)?;
            c.push(id(&p.metric)?, p.step, p.time_ms, p.source_step, p.value.0);
        }
        for s in self.series {
            let n = s.values.len();
            let column = |v: &[i64], name: &str| match v.len() {
                0 => Ok(vec![NULL; n]),
                len if len == n => Ok(v.to_vec()),
                len => Err(Error::Invalid(format!("series has {n} values but {len} {name}"))),
            };
            for step in &s.steps {
                check_step(*step)?;
            }
            c.step.extend(column(&s.steps, "steps")?);
            c.time_ms.extend(column(&s.times_ms, "times_ms")?);
            c.source_step.resize(c.source_step.len() + n, NULL);
            c.metric.resize(c.metric.len() + n, id(&s.metric)?);
            c.value.extend(s.values.iter().map(|v| v.0));
        }
        let mut counts = FixedCountsBatch::default();
        for f in self.fixed_counts {
            check_step(f.step)?;
            let narrow: Option<Vec<u32>> = f.counts.iter().map(|v| u32::try_from(*v).ok()).collect();
            counts.series.push(FixedCountsSeries {
                metric: id(&f.metric)?,
                schema_id: f.schema_id,
                placement_id: f.placement_id,
                width: f.counts.len() as u32,
                steps: vec![f.step],
                times_ms: vec![f.time_ms.unwrap_or(NULL)],
                counts: narrow.map_or(Counts::U64(f.counts), Counts::U32),
            });
        }
        Ok((c, counts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn points_series_and_counts_become_columns() {
        let body = r#"{"attempt":1,"writer":2,"seq":3,
            "points":[{"metric":"a","step":5,"value":"NaN"},{"metric":4,"time_ms":9,"value":null}],
            "series":[{"metric":"a","steps":[6,7],"values":[1,2.5]}],
            "fixed_counts":[{"metric":"r","step":5,"schema_id":1,"counts":[1,5000000000]}]}"#;
        let batch: JsonBatch = serde_json::from_str(body).unwrap();
        assert_eq!(batch.metrics().count(), 4);
        let id = |m: &MetricRef| Ok(if let MetricRef::Id(i) = m { *i } else { 0 });
        let (c, f) = batch.into_columns(id).unwrap();
        assert_eq!(c.metric, [0, 4, 0, 0]);
        assert_eq!(c.step, [5, NULL, 6, 7]);
        assert!(c.value[0].is_nan() && c.value[1].is_nan());
        assert_eq!(f.series[0].counts, Counts::U64(vec![1, 5_000_000_000]));
    }

    #[test]
    fn bad_input_is_rejected() {
        assert!(
            serde_json::from_str::<JsonBatch>(r#"{"attempt":1,"writer":1,"seq":1,"points":[{"metric":"a"}]}"#).is_err()
        );
        assert!(serde_json::from_str::<JsonBatch>(r#"{"attempt":1,"writer":1,"seq":1,"pts":[]}"#).is_err());
        let short = r#"{"attempt":1,"writer":1,"seq":1,"series":[{"metric":1,"steps":[1],"values":[1,2]}]}"#;
        assert!(serde_json::from_str::<JsonBatch>(short).unwrap().into_columns(|_| Ok(1)).is_err());
        let negative = r#"{"attempt":1,"writer":1,"seq":1,"points":[{"metric":1,"step":-4,"value":1}]}"#;
        assert!(serde_json::from_str::<JsonBatch>(negative).unwrap().into_columns(|_| Ok(1)).is_err());
    }
}
