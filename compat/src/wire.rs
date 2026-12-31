//! Names used on the wire and when resuming runs from earlier releases.

pub const INTERNAL: &str = "_wandb";
pub const VERSION: &str = "wandb_version";
pub const CONFIG: &str = "wandbConfig";
pub const HISTORY: &str = "wandb-history.jsonl";
pub const EVENTS: &str = "wandb-events.jsonl";
pub const SUMMARY: &str = "wandb-summary.json";
pub const METADATA: &str = "wandb-metadata.json";

// Writer labels determine the persisted logical slot and hence the resume offset.
pub(crate) const HISTORY_WRITER: &str = "wandb";
pub(crate) const SYSTEM_WRITER: &str = "wandb-system";
pub const CONFLICT_PREFIX: &str = "wandb/";
