//! Shared data model for `trk`: domain types, the TRKB ingest frame, layer-group folding, and the
//! Arrow schemas every query returns. Compiles for `wasm32-unknown-unknown`, so the UI reuses it.

pub mod api;
pub mod artifact;
pub mod auth;
pub mod batch;
pub mod bucket;
pub mod console;
mod error;
pub mod filter;
pub mod float;
pub mod fold;
pub mod frame;
#[cfg(all(feature = "http-client", not(target_arch = "wasm32")))]
pub mod http;
pub mod ingest;
#[cfg(feature = "arrow")]
pub mod ipc;
pub mod model;
pub mod redact;
pub mod rollout;
pub mod schema;
#[cfg(feature = "arrow")]
pub mod table;
pub mod trace;
pub mod trace_import;
pub mod watch;

#[cfg(feature = "arrow")]
pub use batch::{BatchV4, ScalarView};
pub use batch::{Counts, FixedCountsBatch, FixedCountsSeries, Receipt, ScalarColumns, Watermarks};
pub use error::{Error, Result};
pub use model::*;

/// Sentinel for "no value" in `i64` step/time columns held outside Arrow. Steps are `>= 0` and
/// real timestamps are nowhere near `i64::MIN`, so it cannot collide with data.
pub const NULL: i64 = i64::MIN;
/// Steps live in `[0, 2^60)`.
pub const MAX_STEP: i64 = 1 << 60;
