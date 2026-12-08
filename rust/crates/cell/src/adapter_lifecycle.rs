use async_trait::async_trait;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::Result, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

/// Where an erase a typed submit recorded stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureState {
    /// Masked at commit at `erased`; its physical purge aims at `target` and is owed by `erase_by`.
    Pending { erased: Cut, target: Timestamp, erase_by: Timestamp },
    /// The database's erase job covered the erase at `erased`, as observed at `observed`, with what it recorded and the
    /// target and legal bound it was owed by.
    Purged { erased: Cut, observed: Timestamp, target: Timestamp, erase_by: Timestamp, evidence: PurgeEvidence },
}

/// One surface RTDB keeps copies of an erased version on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StoreSurface {
    /// Table and index files at every level.
    Pages,
    /// Log segments and their frames on every replica.
    Log,
    /// Superseded objects.
    Objects,
    /// Backups: pins on the database's own history, whose files the page patch rewrites and whose superseded copies
    /// the object punctures cover.
    Backups,
    /// Sketch pages and other derived files.
    Derived,
}

/// What became of one surface's copies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SurfaceState {
    Pending,
    Deleted,
    Punctured,
}

/// One surface's line of the purge evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SurfaceLine {
    pub surface: StoreSurface,
    pub state: SurfaceState,
    /// Files rewritten or objects deleted.
    pub deleted: u64,
    /// Keys punctured.
    pub punctured: u64,
    /// The digest of the evidence the line counts, its settlement time included.
    pub digest: [u8; 32],
    /// When the surface settled, where it did: the keeper-witnessed time the erase job recorded after its passing
    /// audit, or for the log the read that found every puncture logged.
    pub settled: Option<Timestamp>,
}

/// What the erase job recorded for a purged erase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeEvidence {
    /// One line per store surface.
    pub surfaces: Vec<SurfaceLine>,
    /// The digest of the punctures' landings and their witnesses.
    pub key_posture: [u8; 32],
    /// Every database of the fork family the erase reached, the issuing root first.
    pub databases: Vec<uuid::Uuid>,
    /// The `sys.held` copies the erase made, where its batch is still retained.
    pub held: Option<u64>,
    /// The digest of the objects the audit read clean.
    pub audit: [u8; 32],
}

/// The attachment operations that maintain an adapter feed and its erases.
#[async_trait]
pub trait AdapterLifecycle: Send + Sync {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<Cut>;

    /// Release a feed pin by its scoped name. Releasing an absent pin succeeds.
    async fn release_pin(&self, name: String, cancellation: &CancellationToken) -> Result<()>;

    /// The state of the erase the batch at `position` recorded; a position not yet applied is refused not found.
    /// The held-copy count is read from the erase's own batch.
    async fn erase_status(&self, position: u64, cancellation: &CancellationToken) -> Result<ErasureState>;
}
