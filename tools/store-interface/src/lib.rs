//! Compiles the interfaces in spec/data-access.md and tries them on three metric backends.
pub mod api {
    use crate::defaults;
    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use std::ops::Range;
    pub type RunId = u64;
    pub type ProjectId = u32;
    pub type WriterId = u32;
    pub type MetricId = u32;
    pub type TraceId = u64;
    pub type Version = u64;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct AttemptId {
        pub run: RunId,
        pub number: u32,
    }
    #[derive(Debug)]
    pub enum StoreError {
        Unavailable(String),
        NotFound,
        Conflict,
        Unsupported(&'static str),
        Corrupt(String),
    }
    pub type Result<T> = std::result::Result<T, StoreError>;
    #[derive(Debug)]
    pub struct MetricInfo {
        pub metric: MetricId,
        pub histogram: bool,
        pub writers: u32,
        pub first: u64,
        pub last: u64,
    }
    #[derive(Clone, Copy, Debug)]
    pub struct Bucket {
        pub min: f64,
        pub max: f64,
        pub last: f64,
        pub count: u64,
        pub nan: u64,
    }
    pub struct Chart {
        pub writer: WriterId,
        pub metric: MetricId,
        pub width: u64,
        pub buckets: Vec<(u64, Bucket)>,
    }
    pub struct Bands {
        pub metric: MetricId,
        pub width: u64,
        pub buckets: Vec<(u64, [f64; 3])>,
    }
    pub struct Heatmap {
        pub writer: WriterId,
        pub metric: MetricId,
        pub width: u64,
        pub buckets: Vec<(u64, Vec<u64>)>,
    }
    #[derive(Clone, Copy)]
    pub enum Test {
        Above(f64),
        Below(f64),
        NotANumber,
    }
    pub struct Hit {
        pub writer: WriterId,
        pub metric: MetricId,
        pub at: u64,
        pub value: f64,
    }
    pub struct RunRecord {
        pub id: RunId,
        pub project: ProjectId,
        pub name: String,
        pub state: String,
        pub config: String,
    }
    pub struct Column {
        pub key: String,
        pub runs: Vec<RunId>,
        pub values: Vec<String>,
    }
    pub struct Event {
        pub time_ms: i64,
        pub kind: String,
        pub step: Option<u64>,
        pub detail: String,
    }
    #[derive(Clone)]
    pub struct TraceEvent {
        pub gpu: u32,
        pub track: u32,
        pub start_ns: u64,
        pub dur_ns: u64,
        pub self_ns: u64,
        pub name: String,
        pub path: String,
    }
    pub struct TraceSelect {
        pub trace: TraceId,
        pub gpus: Option<Vec<u32>>,
        pub range_ns: Range<u64>,
    }
    pub struct Frame {
        pub path: String,
        pub self_ns: u64,
    }
    include!(concat!(env!("OUT_DIR"), "/spec.rs"));
}
pub mod backends;
pub mod defaults;
