//! Durable purge evidence and the checks required to accept it.

#[path = "purge_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod purge_step;
use purge_step as step;
#[path = "purge_w31_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod purge_w31_step;
use purge_w31_step as report_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_storage_encoding::coord::{DatabaseId, TimedCut as Cut};
use rtdb_history::settle::record_at;
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

/// One line of a purge receipt whose evidence did not come before the records of the ended issuer went.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum MissingLine {
    /// No erase pass covered the files of `database`.
    Files { database: DatabaseId },
    /// `database` published a root over files of an older mask, and no audit passed over it.
    Root { database: DatabaseId },
    /// The files of `database` were not searched by unit.
    Search { database: DatabaseId },
    /// `database` was claimed for a rewrite, or its staging still held the units, and nothing recorded that it was done.
    Rewrite { database: DatabaseId },
    /// The settled disposal of `database` was not recorded for the erase.
    Disposal { database: DatabaseId },
    /// The frames of the log of `database` were not recorded as destroyed.
    Log { database: DatabaseId },
    /// The catalog images and uploads of `database` were not recorded as retired.
    Images { database: DatabaseId },
    /// No audit under the family's mask passed last.
    Audit,
    /// A learned router that the erase reached was not recorded as retired.
    Routers,
    /// The recovery region was not confirmed to hold the punctures.
    Recovery,
    /// An erase that names rows in place of this one did not settle.
    Resolutions,
    /// The lost region that the family was imported from, whose storage nobody stated destroyed.
    LostRegion { region: String },
    /// Every line has its evidence, and one of them has no recorded time.
    Undated,
}

/// One surface RTDB keeps copies of an erased version on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum StoreSurface {
    /// Table and index files at every level.
    Pages,
    /// Log segments and their frames on every replica.
    Log,
    /// Superseded objects, superseded catalog images with their census, and uploads no root names.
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
    /// Sealed history and checkpoint copies in the recovery region.
    Replica,
}

impl StoreSurface {
    /// Emitted even for zero work. Recovery history and router retirements add their own lines.
    pub const BASE: [Self; 7] = [
        Self::Pages, Self::Log, Self::Objects, Self::Backups, Self::Derived, Self::IndexSections, Self::IndexHead,
    ];
}

/// What became of one surface's copies.
///
/// The evidence separates four distinct guarantees:
/// 1. **Logical masking** (`ErasureState::Pending { family_masked: true, .. }`, logged `Punctured` records,
///    and live `StoreSurface::IndexHead` filtering): hides erased versions at commit, proving no physical removal.
/// 2. **Inaccessible ciphertext** (`SurfaceState::Punctured` on `Log`, `Objects`, `Backups`, `Replica`):
///    every relevant key is punctured or tombstoned in both key-home regions and its keeper-witnessed `L_KEY`
///    lease deadline is past, so no holder can decrypt stored frames, superseded objects, or late fenced uploads,
///    even where keepers or storage still retain ciphertext.
/// 3. **Rewritten/replaced live surfaces** (`SurfaceState::Deleted` on live `Pages`, `Derived`, `IndexSections`,
///    `IndexRouters`): the active surface no longer stores the erased rows; superseded copies are evidenced under
///    `Objects` as `Punctured` plus best-effort provider deletion.
/// 4. **Provider limits outside store evidence**: provider object versioning (refused on key-home buckets,
///    outside store control on data/backup buckets), provider-managed snapshots/backups, keeper-local ciphertext
///    retention, and unconfirmed physical erasure on underlying storage media.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SurfaceState {
    Pending,
    Deleted,
    Punctured,
}

/// One surface's line of the purge evidence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SurfaceLine {
    pub surface: StoreSurface,
    pub state: SurfaceState,
    /// Files rewritten or objects deleted.
    pub deleted: u64,
    /// Keys punctured.
    pub punctured: u64,
    /// The digest of the evidence the line counts, its settlement time included.
    pub digest: [u8; 32],
    /// When the surface settled, by the evidence that settled it: the keeper-witnessed upper bound recorded with that
    /// evidence (the passing audit, each log's frame destruction, each database's image retirement, each router
    /// retirement), or the erase's commit for the head index mask. `None` while the line is owed.
    pub settled: Option<Timestamp>,
}

/// The durable position that discharged a member database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberDischarge {
    /// The issuer's completed rewrite claim at this erase position.
    RewrittenAt(u64),
    /// The issuer's completed claim found the member clear at this erase position.
    ClearAt(u64),
    /// The issuer position recording disposal and the end in the member's own log.
    Disposed { at: u64, end: u64 },
    /// The member's audited coverage through this position.
    CoveredThrough(u64),
}

impl MemberDischarge {
    pub fn source(self, erased: u64) -> u64 {
        let recorded = match self {
            Self::CoveredThrough(_) => None,
            Self::RewrittenAt(at) | Self::ClearAt(at) | Self::Disposed { at, .. } => Some(at),
        };
        step::issuer_position(recorded, erased)
    }
}

/// Durable evidence for the issuer's erase and the databases it reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableSettlement {
    #[serde(with = "settlement_members")]
    pub members: BTreeMap<DatabaseId, MemberDischarge>,
    /// Issuer erase positions whose punctured keyrings settled in both regions.
    #[serde(deserialize_with = "decode_shredded_positions")]
    pub key_shredded_positions: BTreeSet<u64>,
}

impl DurableSettlement {
    /// Coverage watermarks and disposal ends are member coordinates, never issuer positions.
    pub fn settles(&self, issuer: DatabaseId, position: u64) -> bool {
        let mut sources = BTreeSet::from([position]);
        for discharge in self.members.values() {
            let at = discharge.source(position);
            if !step::current_source(at, position) { return false; }
            sources.insert(at);
        }
        step::settles(self.members.contains_key(&issuer), sources == self.key_shredded_positions)
    }
}

/// Refuse repetitions and permutations before collecting any evidence into a set.
pub fn shredded_positions(positions: &[u64]) -> Option<BTreeSet<u64>> {
    step::positions_rise(positions).then(|| positions.iter().copied().collect())
}

/// Shared by native archives and Store receipts.
pub fn decode_shredded_positions<'de, D: serde::Deserializer<'de>>(d: D) -> Result<BTreeSet<u64>, D::Error> {
    shredded_positions(&Vec::<u64>::deserialize(d)?)
        .ok_or_else(|| serde::de::Error::custom("shredded positions must strictly increase"))
}

fn valid_total(total: &KeptTotalIdentity) -> bool {
    step::kept_total_valid(total.database == [0; 16], total.generation)
        && rtdb_domain::typed_tables::typed_table(&total.table.schema, &total.table.table)
        && rtdb_domain::typed_tables::declared_identifier(&total.index)
}

/// Admit the complete identity, including projection, in native identity order.
pub fn kept_totals(ordered: Vec<KeptTotalIdentity>) -> Option<BTreeSet<KeptTotalIdentity>> {
    (ordered.is_sorted_by(|left, right| left < right) && ordered.iter().all(valid_total))
        .then(|| ordered.into_iter().collect())
}

pub fn decode_kept_totals<'de, D: serde::Deserializer<'de>>(d: D) -> Result<BTreeSet<KeptTotalIdentity>, D::Error> {
    kept_totals(Vec::deserialize(d)?)
        .ok_or_else(|| serde::de::Error::custom("kept total identities must be valid and strictly increasing"))
}

mod settlement_members {
    use super::{BTreeMap, DatabaseId, Deserialize, MemberDischarge};
    use serde::{Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(members: &BTreeMap<DatabaseId, MemberDischarge>, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(members.iter())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<DatabaseId, MemberDischarge>, D::Error> {
        let entries = Vec::<(DatabaseId, MemberDischarge)>::deserialize(deserializer)?;
        if !entries.is_sorted_by(|earlier, later| earlier.0 < later.0) {
            return Err(D::Error::custom("purge settlement members must be unique and ordered by database ID"));
        }
        Ok(entries.into_iter().collect())
    }
}

/// Why the log of one database still holds an erase's Log line open. Each names missing evidence, never a destruction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum FramesHeld {
    /// The log does not carry the erase's puncture yet.
    Unlogged,
    /// No review of the frames has recorded a finding.
    Unreviewed,
    /// No pass has recorded the rewrite of the database's files, whose publications can repeat what the erase reached.
    Unrewritten,
    /// No published root both covers the erase's time and reflects the erase, so nothing bounds the frames it covers.
    Unpublished,
    /// The segment the writer appends to holds a covered frame. It can be dropped only after it rolls.
    OpenSegment,
    /// A sealed segment holding a covered frame has no settled drop: a root, a reader's claim or a suspended writer needs it.
    Undropped,
    /// No keeper describes the history between the head and the first undestroyed frame. Its keys may still exist, and a
    /// live log is not deleted by listing.
    HistoryUnread,
    /// A drop was sent and the regions have not both acknowledged the key's tombstone.
    KeyTombstone,
    /// The key is tombstoned and a lease on it is not yet past by keeper time.
    KeyLease,
    /// The log ended in a declared loss whose release is not admitted, because its successor still rests on it.
    LossUnreleased,
    /// The log ended in a declared loss that does not name the segment it gave up, so no drop can be sent.
    DeclaredLoss,
}

/// What holds one database's frames, and since when a review has found it so.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogHold {
    pub database: DatabaseId,
    pub held: FramesHeld,
    /// The keeper-witnessed time of the review that first found this reason; `None` where no review did.
    pub since: Option<Timestamp>,
}

/// A lost Cell that the erase waited for, and when this storage domain recorded that everything it stored is destroyed.
/// The proof is an operator's signed statement, whose digest this names. No evidence of this storage domain covers it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestroyedLostRegion {
    pub cell: String,
    pub region: String,
    /// The operation of the declared loss.
    pub loss: [u8; 16],
    pub recorded_at: Timestamp,
    pub statement: [u8; 32],
}

/// Commitment to erase entries removed below a signed lineage floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retirement {
    pub floor: u64,
    pub digest: [u8; 32],
}

/// What the erase job recorded for a purged erase.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeEvidence {
    /// One line per store surface.
    pub surfaces: Vec<SurfaceLine>,
    /// The digest of the punctures' landings and their witnesses, and of the keyrings whose recovery-region copies
    /// hold the punctures.
    pub key_posture: [u8; 32],
    /// Every database of the fork family the erase reached, the issuing root first.
    pub databases: Vec<DatabaseId>,
    /// The digest of the objects the audit read clean.
    pub audit: [u8; 32],
    /// Totals whose owners confirmed a payload-free carry through this erase.
    #[serde(deserialize_with = "decode_kept_totals")]
    pub kept_totals: BTreeSet<KeptTotalIdentity>,
    pub durable_settlement: Option<DurableSettlement>,
    /// Digest of the committed family mask authenticated alongside hosted settlement.
    pub family_mask_digest: Option<[u8; 32]>,
    /// What still holds the Log line, one entry per database and in database order. Empty once the line has settled.
    pub log_holds: Vec<LogHold>,
    /// The lost regions the issuer's family was imported from, oldest first. A purged erase names every one of them.
    pub lost_regions: Vec<DestroyedLostRegion>,
    /// What the key custody of the settling store assures of a destroyed key, as it stated at open. `None` where it
    /// stated nothing. It speaks for that custody alone and not for that of a region in `lost_regions`.
    pub erasure_assurance: Option<rtdb_domain::erasure_assurance::ErasureAssurance>,
    pub retired: Option<Retirement>,
}

fn durable_line(line: &SurfaceLine, objects: &SurfaceLine) -> bool {
    if line.state == SurfaceState::Pending { return true; }
    match line.surface {
        StoreSurface::Log | StoreSurface::Objects | StoreSurface::Backups => line.state == SurfaceState::Punctured,
        StoreSurface::Replica => step::replica_matches(
            line.state == SurfaceState::Punctured, objects.state == line.state,
            line.settled == objects.settled, line.punctured, objects.punctured,
        ),
        StoreSurface::Pages | StoreSurface::Derived | StoreSurface::IndexSections
        | StoreSurface::IndexHead | StoreSurface::IndexRouters => line.state == SurfaceState::Deleted,
    }
}

/// Physical validity at a specific erase cut and observation. No variant authenticates a signer,
/// chooses a recovery policy, or decides whether the observed key home meets a deployment's requirements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PurgeReport {
    Pending,
    Volatile(Timestamp),
    Durable(Timestamp),
}

impl PurgeEvidence {
    /// A destruction certificate requires a complete durable report and distributed attestation.
    pub fn attests_destruction(&self, erased: Cut, observed: Timestamp) -> bool {
        let attested = self.erasure_assurance == Some(rtdb_domain::erasure_assurance::ErasureAssurance::DistributedAttested);
        let report = attested.then(|| self.report_at(erased, observed)).flatten();
        let durable = matches!(report, Some(PurgeReport::Durable(_)));
        step::attests_destruction(attested, durable)
    }

    /// Admit a report after transport or reconstruction. Missing lines and undated terminal claims
    /// are malformed. Only an explicit pending line can keep an otherwise valid report open.
    pub fn report_at(&self, erased: Cut, observed: Timestamp) -> Option<PurgeReport> {
        let issuer = DatabaseId(erased.basis.database_id());
        let misses = self.retired.is_some_and(|retired| !step::is_retired(erased.basis.position(), retired.floor));
        let admitted = step::report_admitted(
            self.receipt_stands(issuer, erased, observed), misses, self.holds_stand(observed), self.settlement_stands(issuer, erased),
        );
        admitted.then(|| self.standing())
    }

    /// What a report that stands says.
    fn standing(&self) -> PurgeReport {
        match self.line_stamp() {
            None => PurgeReport::Pending,
            Some(at) if self.durable_settlement.is_some() => PurgeReport::Durable(at),
            Some(at) => PurgeReport::Volatile(at),
        }
    }

    /// Whether the report has its shape, is of the erase of `issuer`, and states no time after `observed`.
    fn receipt_stands(&self, issuer: DatabaseId, erased: Cut, observed: Timestamp) -> bool {
        step::receipt_stands(
            self.well_formed() && self.databases.first() == Some(&issuer),
            step::times_in_order(erased.system_time.0, observed.0),
            self.surfaces.iter().all(|line| report_step::line_dated(
                line.state == SurfaceState::Pending, line.settled.map(|at| at.0), observed.0,
            )),
            self.lost_regions.iter().all(|lost| step::happened_by(Some(lost.recorded_at.0), observed.0)),
        )
    }

    /// Whether each hold is told once, in database order, of a database of the report.
    fn holds_stand(&self, observed: Timestamp) -> bool {
        self.log_holds.is_sorted_by(|a, b| a.database < b.database)
            && self.log_holds.iter().all(|hold| report_step::hold_stands(
                self.databases.contains(&hold.database), hold.since.map(|at| at.0), observed.0,
            ))
    }

    /// Whether the databases of a durable report are those of its settlement, at the erase of `issuer`.
    fn settlement_stands(&self, issuer: DatabaseId, erased: Cut) -> bool {
        let Some(settlement) = &self.durable_settlement else {
            return report_step::local_settled(self.lost_regions.len(), self.log_holds.len());
        };
        step::durable_settled(
            self.databases.iter().skip(1).is_sorted(), settlement.members.contains_key(&DatabaseId([0; 16])),
            settlement.settles(issuer, erased.basis.position()), self.log_stands(erased),
        )
    }

    /// Whether the Log line is still owed, or its frames are destroyed and nothing holds them.
    fn log_stands(&self, erased: Cut) -> bool {
        self.surfaces.iter().any(|line| line.surface == StoreSurface::Log && line.state == SurfaceState::Pending)
            || (self.log_holds.is_empty() && self.has_destroyed_log_line(erased))
    }

    /// The terminal Log line must describe this exact cut and the complete issuer-first census.
    pub fn has_destroyed_log_line(&self, erased: Cut) -> bool {
        self.surfaces.iter().any(|line| {
            line.surface == StoreSurface::Log
                && line.settled.is_some_and(|at| *line == destroyed_log_line(
                    erased, self.audit, self.key_posture, &self.databases, at,
                ))
        })
    }

    /// Shape is independent of completion. A dated pending line is malformed, while an
    /// absent witness for completed work still leaves the record open.
    pub fn well_formed(&self) -> bool {
        let named: BTreeMap<_, _> = self.surfaces.iter().map(|line| (line.surface, line)).collect();
        let databases: BTreeSet<_> = self.databases.iter().copied().collect();
        let inventory = step::inventory(
            self.databases.len(), databases.len(), self.surfaces.len(), named.len(),
            StoreSurface::BASE.iter().all(|surface| named.contains_key(surface)),
        );
        step::report_shape(
            inventory, self.lines_well_formed(), self.kept_totals.iter().all(valid_total),
            self.settlement_well_formed(&named, &databases),
        )
    }

    fn settlement_well_formed(&self, named: &BTreeMap<StoreSurface, &SurfaceLine>, databases: &BTreeSet<DatabaseId>) -> bool {
        let Some(settlement) = &self.durable_settlement else {
            return step::volatile_shape(
                self.family_mask_digest.is_some(), self.retired.is_some(), self.erasure_assurance.is_some(),
                named.contains_key(&StoreSurface::Replica), self.surfaces.iter().any(|line| line.state == SurfaceState::Punctured),
            );
        };
        let (Some(objects), Some(backups), Some(database)) =
            (named.get(&StoreSurface::Objects), named.get(&StoreSurface::Backups), self.databases.first())
        else {
            return false;
        };
        self.durable_shape(settlement, databases, database, objects, backups)
    }

    fn lines_well_formed(&self) -> bool {
        if self.surfaces.iter().any(|line| step::dated_pending(line.state == SurfaceState::Pending, line.settled.is_some())) {
            return false;
        }
        self.lost_regions.iter().enumerate().all(|(at, lost)| {
            let repeated = self.lost_regions.iter().take(at).any(|named| named.loss == lost.loss);
            step::valid_loss(lost.cell.len(), lost.region.len(), repeated)
        })
    }

    fn durable_shape(
        &self, settlement: &DurableSettlement, databases: &BTreeSet<DatabaseId>, issuer: &DatabaseId,
        objects: &SurfaceLine, backups: &SurfaceLine,
    ) -> bool {
        step::family(
            self.family_mask_digest.is_some(), settlement.members.contains_key(issuer),
            settlement.members.keys().all(|db| databases.contains(db)),
        ) && step::backup_matches(backups.state == objects.state, backups.settled == objects.settled, backups.punctured)
            && self.surfaces.iter().all(|line| durable_line(line, objects))
    }

    /// When the purge settled: [`record_at`] over its surface lines and its lost regions, `None` while any is owed. A pending line carries no
    /// settlement, and neither does a settled one whose evidence recorded no time.
    pub fn record_at(&self) -> Option<Timestamp> {
        if !self.log_holds.is_empty() || !self.well_formed() { return None; }
        self.line_stamp()
    }

    fn line_stamp(&self) -> Option<Timestamp> {
        record_at(self.surfaces.iter().map(|line| counted(line.state, line.settled))
            .chain(self.lost_regions.iter().map(|lost| Some(lost.recorded_at))))
    }
}

use sha2::{Digest, Sha256};

use rtdb_index::kept_total::KeptTotalIdentity;

/// A terminal durable Log line commits to the actual database identities in issuer-first order.
pub fn destroyed_log_line(
    erased: Cut, audit: [u8; 32], key_posture: [u8; 32], databases: &[DatabaseId], settled: Timestamp,
) -> SurfaceLine {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.purge.destroyed-logs.v1");
    hash.update(erased.basis.database_id());
    hash.update(erased.basis.position().to_be_bytes());
    hash.update(erased.system_time.0.to_be_bytes());
    hash.update(audit);
    hash.update(key_posture);
    hash.update(settled.0.to_be_bytes());
    for database in databases { hash.update(database.0); }
    SurfaceLine {
        surface: StoreSurface::Log, state: SurfaceState::Punctured, deleted: 0, punctured: databases.len() as u64,
        digest: hash.finalize().into(), settled: Some(settled),
    }
}

/// How a line digest names the time of its settlement. Zeros stand for none.
fn settled_bytes(settled: Option<Timestamp>) -> [u8; 8] {
    match settled {
        Some(at) => at.0.to_be_bytes(),
        None => [0; 8],
    }
}

/// Reconstructible while the selector still exists. Detailed retirement versions remain in the audit commitment.
pub fn router_line(
    erased: Cut, audit: [u8; 32], settled: Option<Timestamp>, models: impl Iterator<Item = rtdb_storage_encoding::id::Iid>,
) -> SurfaceLine {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.purge.index-routers.v2");
    hash.update(erased.basis.database_id());
    hash.update(erased.basis.position().to_be_bytes());
    hash.update(erased.system_time.0.to_be_bytes());
    hash.update(audit);
    hash.update(settled_bytes(settled));
    let mut deleted = 0;
    for model in models {
        hash.update(model.as_bytes());
        deleted += 1;
    }
    SurfaceLine {
        surface: StoreSurface::IndexRouters, state: SurfaceState::Deleted, deleted, punctured: 0,
        digest: hash.finalize().into(), settled,
    }
}

/// The time that a line in `state` counts with.
pub fn counted(state: SurfaceState, at: Option<Timestamp>) -> Option<Timestamp> {
    report_step::counted_time(state == SurfaceState::Pending, at.map(|at| at.0)).map(Timestamp)
}
