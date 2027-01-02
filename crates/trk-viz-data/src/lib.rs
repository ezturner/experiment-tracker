//! Everything the UI needs from the outside: a client for `trk serve` or a data directory, typed
//! columns decoded from Arrow, and filtering and sorting of the runs table on the client.
//!
//! Compiles for native targets and `wasm32-unknown-unknown`.

pub mod client;
mod columns;
#[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
mod local;
pub mod runs;
pub mod series;
pub mod watch;

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
pub use client::Client;
pub use client::{Answer, Ask, Failure, File, Meta, Of, Reply, Rows, TablePage, encode};
pub use runs::{Filter, RunsTable, Sort};
pub use series::{Bands, Hit, LayerGrid, Ranks, Routing};
pub use watch::LiveStatus;
