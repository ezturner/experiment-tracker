//! Non-blocking in-process store event bus for live control-plane notifications.
//!
//! Producers call [`EventBus::emit`] right after a durable commit/publish. Emission never blocks
//! writers: if a subscriber falls behind the bounded broadcast channel (`RecvError::Lagged`), it
//! simply marks its watched topics dirty and fetches a fresh snapshot from the store.

use tokio::sync::broadcast;
use trk_core::{ProjectId, RunId, RunState, Watermarks};

use crate::traits::TableKind;

const CHANNEL_CAPACITY: usize = 4096;

/// One committed mutation in `trk-store`.
#[derive(Clone, Debug)]
pub enum StoreEvent {
    RunMetrics {
        project: ProjectId,
        run: RunId,
        snapshot: i64,
        watermarks: Watermarks,
        received_ms: i64,
    },
    RunDetail {
        project: ProjectId,
        run: RunId,
        lineage_changed: bool,
        state: RunState,
        deleted: bool,
    },
    RunHeartbeat {
        project: ProjectId,
        run: RunId,
        at_ms: i64,
    },
    RunEvent {
        project: ProjectId,
        run: RunId,
    },
    RunTable {
        project: ProjectId,
        run: RunId,
        kind: TableKind,
        step: i64,
    },
    /// Bulk catalog replacement (e.g., `seed-marin` or file-catalog generation rollover).
    FleetReset {
        project: ProjectId,
    },
}

impl StoreEvent {
    pub fn project(&self) -> ProjectId {
        match *self {
            Self::RunMetrics { project, .. }
            | Self::RunDetail { project, .. }
            | Self::RunHeartbeat { project, .. }
            | Self::RunEvent { project, .. }
            | Self::RunTable { project, .. }
            | Self::FleetReset { project } => project,
        }
    }

    pub fn run(&self) -> Option<RunId> {
        match *self {
            Self::RunMetrics { run, .. }
            | Self::RunDetail { run, .. }
            | Self::RunHeartbeat { run, .. }
            | Self::RunEvent { run, .. }
            | Self::RunTable { run, .. } => Some(run),
            Self::FleetReset { .. } => None,
        }
    }
}

/// Fan-out bus owned by [`crate::Store`].
pub struct EventBus {
    tx: broadcast::Sender<StoreEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(CHANNEL_CAPACITY);
        Self { tx }
    }

    /// Broadcasts `event` without blocking. No-op when nobody is watching.
    pub fn emit(&self, event: StoreEvent) {
        if self.tx.receiver_count() > 0 {
            let _ = self.tx.send(event);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StoreEvent> {
        self.tx.subscribe()
    }

    pub fn subscribers(&self) -> usize {
        self.tx.receiver_count()
    }
}
