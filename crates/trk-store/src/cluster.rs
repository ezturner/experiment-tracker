//! Mode 3 hook: many pods over sharded Postgres and object storage.
//!
//! Nothing above [`RunStoreV4`](crate::RunStoreV4) and [`MetricStoreV4`](crate::MetricStoreV4) knows
//! which mode is running, so a cluster backend plugs in at two seams that already exist:
//!
//! * [`SegmentIo`] with [`ObjectIo`] over S3 or GCS. Segments, sidecars and the coalesced
//!   `get_ranges` reads stay as they are.
//! * A durable commit log in place of the local WAL. Pods lose their disks, so `local_wal` is not
//!   allowed here; each batch must be fenced by [`acquire_or_renew_lease`] and acknowledged only
//!   once it is in S3 Express or Postgres.
//!
//! [`acquire_or_renew_lease`]: crate::RunStoreV4::acquire_or_renew_lease

use crate::engine::io::SegmentIo;
use bytes::Bytes;
use std::{
    ops::Range,
    path::{Path, PathBuf},
};
use trk_core::{Error, Result};

pub fn unavailable() -> Error {
    Error::Unsupported("--mode cluster is not implemented yet; use --mode local or --mode file".into())
}

/// Object storage behind the segment seam. Every call reports `Unsupported` until a client is
/// wired in, so a misconfigured deployment fails loudly instead of losing data.
pub struct ObjectIo {
    pub bucket: String,
}

impl SegmentIo for ObjectIo {
    fn get_ranges(&self, _: &str, _: &[Range<u64>]) -> Result<Vec<Bytes>> {
        Err(unavailable())
    }
    fn size(&self, _: &str) -> Result<u64> {
        Err(unavailable())
    }
    fn staging(&self, _: &str) -> Result<PathBuf> {
        Err(unavailable())
    }
    fn publish(&self, _: &Path, _: &str) -> Result<()> {
        Err(unavailable())
    }
    fn put(&self, _: &str, _: &[u8]) -> Result<()> {
        Err(unavailable())
    }
    fn sync(&self, _: &[&str]) -> Result<()> {
        Err(unavailable())
    }
    fn remove(&self, _: &[String]) -> Result<()> {
        Err(unavailable())
    }
    fn list(&self, _: &str) -> Result<Vec<(String, u64, i64)>> {
        Err(unavailable())
    }
    fn counters(&self) -> (u64, u64) {
        (0, 0)
    }
}
