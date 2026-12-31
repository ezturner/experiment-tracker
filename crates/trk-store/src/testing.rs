//! Helpers shared by unit and integration tests.

use crate::{catalog::pg, now_ms};

/// An empty Postgres namespace for one test. Without a reachable server the test is skipped with a
/// note, unless `TRK_REQUIRE_PG=1`.
pub struct PgSchema {
    pub url: String,
    pub schema: String,
}

impl PgSchema {
    pub async fn new(name: &str) -> Option<Self> {
        let url = std::env::var("TRK_DATABASE_URL").unwrap_or_else(|_| crate::DEFAULT_DATABASE_URL.into());
        // Postgres silently cuts identifiers at 63 bytes, so the unique part comes first.
        let schema = format!("trk_test_{}_{:x}_{name:.24}", std::process::id(), now_ms());
        match pg::drop_schema(&url, &schema).await {
            Ok(()) => Some(Self { url, schema }),
            Err(e) => {
                assert!(std::env::var_os("TRK_REQUIRE_PG").is_none(), "Postgres is required: {e}");
                eprintln!("SKIPPED {name}: Postgres is not reachable");
                None
            }
        }
    }

    pub async fn close(self) {
        if let Err(e) = pg::drop_schema(&self.url, &self.schema).await {
            eprintln!("could not drop test schema {}: {e}", self.schema);
        }
    }
}
