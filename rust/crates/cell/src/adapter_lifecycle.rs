use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::timestamp::Timestamp;

/// Where an erase a typed submit recorded stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureState {
    /// Masked at commit at `erased`; its physical purge aims at `target` and is owed by `erase_by`. It stays pending
    /// while any region still holds a copy, the recovery region's included, and while any member of the issuer's fork
    /// family has not purged its own resolution of an erase by unit. `family_masked` holds once every live member
    /// resolved it in its own log: from then no write carrying an erased unit commits, and no read returns one,
    /// anywhere in the family.
    Pending { erased: Cut, target: Timestamp, erase_by: Timestamp, family_masked: bool },
    /// The database's erase job covered the erase at `erased` and found every regional copy of its punctured keyrings
    /// holding the punctures, as observed at `observed`, with what it recorded and the target and legal bound it was
    /// owed by.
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
    /// Index sections beside every file, their summaries included: each the erase reached rewritten without the
    /// erased versions' entries (wave 46 I8).
    IndexSections,
    /// In-memory head index sections: the erase mask hides the erased versions' entries from the erase cut on.
    IndexHead,
    /// Learned router generations whose training units the erase closed.
    IndexRouters,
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
    /// The digest of the punctures' landings and their witnesses, and of the keyrings whose recovery-region copies
    /// hold the punctures.
    pub key_posture: [u8; 32],
    /// Every database of the fork family the erase reached, the issuing root first.
    pub databases: Vec<uuid::Uuid>,
    /// The `sys.held` copies the erase made, where its batch is still retained.
    pub held: Option<u64>,
    /// The digest of the objects the audit read clean.
    pub audit: [u8; 32],
    /// Totals whose owners confirmed a payload-free carry through this erase.
    pub kept_totals: std::collections::BTreeSet<rtdb_fold_core::index::kept_total::KeptTotalIdentity>,
}
