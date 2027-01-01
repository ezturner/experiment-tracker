//! What the UI shows and how it reacts, without any drawing: navigation and deep links, the shared
//! step axis, panel and heatmap models, anomalies, compute timings, and the loading of data.
//!
//! Nothing here depends on a UI toolkit or the network, so all of it is tested directly.

pub mod anomaly;
pub mod axis;
pub mod compare;
pub mod evals;
pub mod fleet;
pub mod format;
pub mod heat;
pub mod ledger;
pub mod link;
pub mod moe;
pub mod panels;
pub mod ranks;
pub mod rollouts;
pub mod router;
pub mod scene;
pub mod session;
pub mod theme;
pub mod timing;
pub mod traces;
pub mod tree;

pub use axis::Viewport;
pub use link::Link;
pub use scene::Scene;
pub use session::Session;
