//! The typed data plane’s erasure outcome and purge evidence.

#[path = "purge_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_step;
use purge_step as step;
#[path = "purge_w31_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_w31_step;
use purge_w31_step as report_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_storage_encoding::coord::{DatabaseId, TimedCut as Cut};
use rtdb_history::settle::{join_line, record_at};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

/// Where an erase a typed submit recorded stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureState {
    /// Masked at commit at `erased`; its physical purge aims at `target` and is owed by `erase_by`. It stays pending
    /// while any region still holds a copy, the recovery region's included, and while any member of the issuer's fork
    /// family has not purged its own resolution of an erase by unit. The embedded engine keeps the key of an erased row until
    /// its retained floor reaches the erase, and an erase that reached a row stays pending there until then. `family_masked` acknowledges the issuer's
    /// committed family mask. Physical settlement continues to require each member's purge evidence. `requested_at` is
    /// when the erasure was asked for, where the submit said so: `erase_by` runs from it, and an erase past `erase_by` is
    /// late.
    Pending {
        erased: Cut, requested_at: Option<Timestamp>, target: Timestamp, erase_by: Timestamp, family_masked: bool,
        replica_unavailable_regions: BTreeMap<String, Timestamp>,
    },
    /// The database's erase job covered the erase at `erased` and found every regional copy of its punctured keyrings
    /// holding the punctures, with what it recorded and the target and legal bound it was owed by. `observed` is the
    /// record's time: the latest settlement of its lines ([`PurgeEvidence::record_at`]), never earlier than any line's
    /// own evidence.
    Purged {
        erased: Cut, requested_at: Option<Timestamp>, observed: Timestamp, target: Timestamp, erase_by: Timestamp,
        evidence: PurgeEvidence,
    },
    /// The issuer ended before destruction could be proved.
    /// A relative that `may_remain` names published a root since then whose files can still hold erased content. While it names
    /// one, nobody may say that the content is destroyed.
    Unproven {
        erased: Cut, requested_at: Option<Timestamp>, target: Timestamp, erase_by: Timestamp,
        missing: BTreeSet<MissingLine>, may_remain: BTreeMap<DatabaseId, Timestamp>,
    },
}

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
        && crate::model::typed_table(&total.table.schema, &total.table.table)
        && crate::model::declared_identifier(&total.index)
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
    pub fn attests_destruction(&self, erased: Cut, requested: Option<Timestamp>, observed: Timestamp) -> bool {
        let attested = self.erasure_assurance == Some(rtdb_domain::erasure_assurance::ErasureAssurance::DistributedAttested);
        let report = attested.then(|| self.report_at(erased, requested, observed)).flatten();
        let durable = matches!(report, Some(PurgeReport::Durable(_)));
        step::attests_destruction(attested, durable)
    }

    /// Admit a report after transport or reconstruction. Missing lines and undated terminal claims
    /// are malformed. Only an explicit pending line can keep an otherwise valid report open.
    pub fn report_at(&self, erased: Cut, requested: Option<Timestamp>, observed: Timestamp) -> Option<PurgeReport> {
        let issuer = DatabaseId(erased.basis.database_id());
        if !self.receipt_stands(issuer, erased, requested, observed)
            || self.retired.is_some_and(|retired| !step::is_retired(erased.basis.position(), retired.floor))
            || !self.holds_stand(observed)
            || !self.settlement_stands(issuer, erased)
        {
            return None;
        }
        Some(self.standing())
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
    fn receipt_stands(&self, issuer: DatabaseId, erased: Cut, requested: Option<Timestamp>, observed: Timestamp) -> bool {
        step::receipt_stands(
            self.well_formed() && self.databases.first() == Some(&issuer),
            step::times_in_order(requested.map(|at| at.0), erased.system_time.0, observed.0),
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
        self.databases.iter().skip(1).is_sorted() && !settlement.members.contains_key(&DatabaseId([0; 16]))
            && settlement.settles(issuer, erased.basis.position())
            && self.log_stands(erased)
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
        step::inventory(
            self.databases.len(), databases.len(), self.surfaces.len(), named.len(),
            StoreSurface::BASE.iter().all(|surface| named.contains_key(surface)),
        ) && self.lines_well_formed() && self.kept_totals.iter().all(valid_total)
            && self.settlement_well_formed(&named, &databases)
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

/// The unsigned typed content of an adapter purge receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeOutcome {
    pub erasure: [u8; 16],
    pub erased: Cut,
    pub requested_at: Option<Timestamp>,
    pub observed: Timestamp,
    pub target: Timestamp,
    pub erase_by: Timestamp,
    pub evidence: PurgeEvidence,
}

use sha2::{Digest, Sha256};

use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};

/// Independent evidence for one database. Logging the mask does not destroy a frame or retire an image.
pub struct LogReview {
    pub logged: bool,
    pub frames_destroyed_at: Option<Timestamp>,
    pub images_retired_at: Option<Timestamp>,
}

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
    hash.update(settled.map(|at| at.0.to_be_bytes()).unwrap_or_default());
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

/// Facts of a purge that used a durable log and object store.
pub struct DurablePurge<'a> {
    /// One review per database, including loss predecessors. Absence cannot be offset by another member.
    pub logs: BTreeMap<DatabaseId, LogReview>,
    pub log_holds: Vec<LogHold>,
    pub punctured: u64,
    pub landed: &'a BTreeSet<String>,
    pub judged: &'a BTreeSet<String>,
    pub keyrings: [u8; 32],
    pub landings_judged: bool,
    pub recovery_history: bool,
    pub settlement: DurableSettlement,
}

/// Attested facts counted by the common receipt projection.
pub struct PurgeFacts<'a> {
    pub erased: Cut,
    pub databases: Vec<DatabaseId>,
    pub backups: u64,
    pub pages: u64,
    pub derived: u64,
    pub sections: u64,
    pub settled: Option<Timestamp>,
    pub audited: &'a BTreeSet<String>,
    pub routers: &'a BTreeSet<RouterRetirement>,
    /// When the last of `routers` was retired, `None` while any recorded no time; with no router, none is owed.
    pub routers_at: Option<Timestamp>,
    pub kept_totals: BTreeSet<KeptTotalIdentity>,
    pub durable: Option<DurablePurge<'a>>,
    pub family_mask_digest: Option<[u8; 32]>,
}

fn names(set: &BTreeSet<String>) -> impl Iterator<Item = Vec<u8>> + '_ {
    set.iter().map(|name| name.as_bytes().to_vec())
}

/// The time that a line in `state` counts with.
fn counted(state: SurfaceState, at: Option<Timestamp>) -> Option<Timestamp> {
    report_step::counted_time(state == SurfaceState::Pending, at.map(|at| at.0)).map(Timestamp)
}

fn puncture_state(complete: bool) -> SurfaceState {
    if complete { SurfaceState::Punctured } else { SurfaceState::Pending }
}

impl PurgeFacts<'_> {
    fn digest(&self, tag: &str, parts: impl Iterator<Item = Vec<u8>>) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(format!("rtdb.purge.{tag}.v1").as_bytes());
        hash.update(self.erased.basis.database_id());
        hash.update(self.erased.basis.position().to_be_bytes());
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.finalize().into()
    }

    fn surface(
        &self, audit: [u8; 32], surface: StoreSurface, state: SurfaceState,
        deleted: u64, punctured: u64, at: Option<Timestamp>,
    ) -> SurfaceLine {
        let settled = counted(state, at);
        let counts = [
            format!("{surface:?}").into_bytes(), deleted.to_be_bytes().to_vec(), punctured.to_be_bytes().to_vec(),
            settled.map_or_else(Vec::new, |at| at.0.to_be_bytes().to_vec()), audit.to_vec(),
        ];
        SurfaceLine { surface, state, deleted, punctured, digest: self.digest("surface", counts.into_iter()), settled }
    }

    fn key_posture(&self, durable: &DurablePurge<'_>, frames_destroyed: u64) -> [u8; 32] {
        let logged = durable.logs.values().filter(|log| log.logged).count() as u64;
        let images_retired = durable.logs.values().filter(|log| log.images_retired_at.is_some()).count() as u64;
        self.digest("keys", names(durable.landed)
            .chain(std::iter::once(b"judged".to_vec()))
            .chain(names(durable.judged))
            .chain(std::iter::once(logged.to_be_bytes().to_vec()))
            .chain(std::iter::once(frames_destroyed.to_be_bytes().to_vec()))
            .chain(std::iter::once(images_retired.to_be_bytes().to_vec()))
            .chain(durable.logs.iter().map(|(database, review)| {
                let mut row = database.0.to_vec();
                row.push(u8::from(review.logged));
                for time in [review.frames_destroyed_at, review.images_retired_at] {
                    row.push(u8::from(time.is_some()));
                    if let Some(at) = time { row.extend(at.0.to_be_bytes()); }
                }
                row
            }))
            .chain(std::iter::once(b"recovery".to_vec()))
            .chain(std::iter::once(durable.keyrings.to_vec())))
    }

    fn reviews_complete(&self, durable: &DurablePurge<'_>) -> bool {
        step::complete_reviews(
            durable.logs.len(), self.databases.len(),
            self.databases.iter().all(|database| durable.logs.contains_key(database)),
            durable.settlement.members.keys().all(|database| durable.logs.contains_key(database)),
        )
    }

    fn storage_lines(&self, audit: [u8; 32], local: Option<Timestamp>) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        match &self.durable {
            Some(durable) => self.durable_lines(durable, audit),
            None => self.local_lines(audit, local),
        }
    }

    /// The lines of a purge without a durable log. Its files are gone once the memory settled and the image was replaced.
    fn local_lines(&self, audit: [u8; 32], local: Option<Timestamp>) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        let line = |surface, deleted, at| self.surface(audit, surface, SurfaceState::Deleted, deleted, 0, at);
        let removed = self.settled.map(|memory| {
            local.map_or(memory, |at| Timestamp(step::local_file_time(memory.0, at.0)))
        });
        let posture = match local {
            Some(at) => self.digest("keys", [b"local-files".to_vec(), at.0.to_be_bytes().to_vec()].into_iter()),
            None => self.digest("keys", std::iter::once(b"volatile".to_vec())),
        };
        (
            line(StoreSurface::Log, 0, removed),
            line(StoreSurface::Objects, 0, removed),
            line(StoreSurface::Backups, self.backups, removed),
            posture,
        )
    }

    fn durable_lines(&self, durable: &DurablePurge<'_>, audit: [u8; 32]) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        let line = |surface, state, deleted, punctured, at| self.surface(audit, surface, state, deleted, punctured, at);
        let complete = self.reviews_complete(durable);
        let frames_destroyed = durable.logs.values().filter(|log| log.frames_destroyed_at.is_some()).count() as u64;
        let frames_at = record_at(durable.logs.values().map(|log| log.frames_destroyed_at));
        let retired_at = record_at(durable.logs.values().map(|log| log.images_retired_at));
        let logged_all = durable.logs.values().all(|log| log.logged);
        let objects_state = puncture_state(step::objects_punctured(complete, durable.landings_judged, retired_at.is_some()));
        let key_posture = self.key_posture(durable, frames_destroyed);
        // Superseded objects, backups and the Replica line are punctured only once every database's images
        // retired, after the passing audit.
        let images_at = join_line(self.settled, retired_at);
        let log = match step::log_time(complete, logged_all, frames_at.map(|at| at.0)).map(Timestamp) {
            Some(at) => destroyed_log_line(self.erased, audit, key_posture, &self.databases, at),
            None => line(StoreSurface::Log, SurfaceState::Pending, 0, frames_destroyed, None),
        };
        (log,
            line(StoreSurface::Objects, objects_state, 0, durable.punctured, images_at),
            line(StoreSurface::Backups, objects_state, self.backups, 0, images_at),
            key_posture)
    }

    fn replica(&self, durable: &DurablePurge<'_>, audit: [u8; 32], objects: &SurfaceLine, key_posture: [u8; 32]) -> SurfaceLine {
        let logged = durable.logs.values().filter(|log| log.logged).count() as u64;
        let state = puncture_state(step::replica_punctured(
            objects.state == SurfaceState::Punctured, durable.logs.values().all(|log| log.logged),
        ));
        let mut replica = self.surface(audit, StoreSurface::Replica, state, 0, durable.punctured, objects.settled);
        replica.digest = self.digest("replica", [
            replica.digest.to_vec(), key_posture.to_vec(), logged.to_be_bytes().to_vec(),
        ].into_iter());
        replica
    }

    /// Each digest binds the issuing database, erase position and the ordered facts the line counts.
    pub fn evidence(self) -> PurgeEvidence {
        self.evidence_at_local_barrier(None)
    }

    /// Date the local file surfaces at the later of memory settlement and the
    /// post-publication witness. A local barrier confers no pool attestation.
    pub fn evidence_at_local_barrier(self, local: Option<Timestamp>) -> PurgeEvidence {
        let audit = self.digest("audit", names(self.audited));
        let (log, objects, backups, key_posture) = self.storage_lines(audit, local);
        // Local pages and derived sections can survive in the old image
        // until that same replacement. Head masking remains a logical fact.
        let physical = report_step::physical_time(
            self.durable.is_some(), objects.settled.map(|at| at.0), self.settled.map(|at| at.0),
        ).map(Timestamp);
        let mut surfaces = vec![
            self.surface(audit, StoreSurface::Pages, SurfaceState::Deleted, self.pages, 0, physical),
            log, objects.clone(), backups,
            self.surface(audit, StoreSurface::Derived, SurfaceState::Deleted, self.derived, 0, physical),
            self.surface(audit, StoreSurface::IndexSections, SurfaceState::Deleted, self.sections, 0, physical),
            // The erase mask hides the erased versions in the head index from the erase's commit on.
            self.surface(audit, StoreSurface::IndexHead, SurfaceState::Deleted, 0, 0, Some(self.erased.system_time)),
        ];
        if let Some(durable) = self.durable.as_ref().filter(|durable| durable.recovery_history) {
            surfaces.push(self.replica(durable, audit, &objects, key_posture));
        }
        if !self.routers.is_empty() {
            surfaces.push(router_line(self.erased, audit, self.routers_at, self.routers.iter().map(|retirement| retirement.model)));
        }
        let (durable_settlement, log_holds) = self.durable
            .map_or_else(Default::default, |durable| (Some(durable.settlement), durable.log_holds));
        PurgeEvidence {
            surfaces, key_posture, databases: self.databases, audit, kept_totals: self.kept_totals,
            durable_settlement, log_holds, lost_regions: Vec::new(), erasure_assurance: None,
            family_mask_digest: self.family_mask_digest,
            retired: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P5-10-log-frame-destruction: a logged puncture is not destruction, and the Replica line keeps its own evidence.
    #[test]
    fn each_line_settles_only_on_its_own_destruction_evidence() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let lines = |logged, frames_destroyed, images_retired| {
            let evidence = facts(&none, &routers, logged, frames_destroyed, images_retired, Some(Timestamp(85)), Some(Timestamp(95))).evidence();
            let state = |surface| evidence.surfaces.iter().find(|line| line.surface == surface).map(|line| (line.state, line.settled.is_some()));
            [StoreSurface::Log, StoreSurface::Objects, StoreSurface::Replica].map(state)
        };
        let (pending, punctured) = (Some((SurfaceState::Pending, false)), Some((SurfaceState::Punctured, true)));
        assert_eq!(lines(2, 1, 2), [pending, punctured, punctured]);
        assert_eq!(lines(1, 2, 2), [pending, punctured, pending]);
        assert_eq!(lines(2, 2, 2), [punctured, punctured, punctured]);
        assert_eq!(lines(2, 2, 1), [punctured, pending, pending], "one database still stores a census page from before the erase");
    }

    fn facts<'a>(
        none: &'a BTreeSet<String>, routers: &'a BTreeSet<RouterRetirement>, logged: u64, frames_destroyed: u64, images_retired: u64,
        frames_destroyed_at: Option<Timestamp>, images_retired_at: Option<Timestamp>,
    ) -> PurgeFacts<'a> {
        PurgeFacts {
            erased: Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 7), system_time: Timestamp(10) },
            databases: vec![DatabaseId([1; 16]), DatabaseId([2; 16])], backups: 0, pages: 0, derived: 0, sections: 0,
            settled: Some(Timestamp(80)), audited: none, routers, routers_at: None, kept_totals: BTreeSet::new(),
            durable: Some(DurablePurge {
                logs: (1..=2u64).map(|id| (DatabaseId([id as u8; 16]), LogReview {
                    logged: id <= logged,
                    frames_destroyed_at: frames_destroyed_at.filter(|_| id <= frames_destroyed),
                    images_retired_at: images_retired_at.filter(|_| id <= images_retired),
                })).collect(),
                log_holds: Vec::new(), punctured: 1, landed: none, judged: none, keyrings: [0; 32],
                landings_judged: true, recovery_history: true,
                settlement: DurableSettlement {
                    members: [(DatabaseId([1; 16]), MemberDischarge::CoveredThrough(7))].into(),
                    key_shredded_positions: [7].into(),
                },
            }),
            family_mask_digest: Some([2; 32]),
        }
    }

    #[test]
    fn archive_decode_preserves_retirement_and_refuses_normalization() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = facts(&none, &routers, 2, 2, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge.erased;
        let mut evidence = purge.evidence();
        let total = KeptTotalIdentity {
            database: [1; 16], table: rtdb_value::id::TableRef::new("app", "events"),
            index: "by_place".into(), generation: 1, projection: [7; 32],
        };
        evidence.kept_totals.insert(total.clone());
        evidence.retired = Some(Retirement { floor: 8, digest: [9; 32] });
        let value = serde_json::to_value(&evidence).unwrap();
        assert_eq!(serde_json::from_value::<PurgeEvidence>(value.clone()).unwrap(), evidence);
        for positions in [[7, 7], [8, 7]] {
            let mut bad = value.clone();
            bad["durable_settlement"]["key_shredded_positions"] = serde_json::json!(positions);
            assert!(serde_json::from_value::<PurgeEvidence>(bad).is_err());
        }
        let mut bad = value;
        bad["kept_totals"] = serde_json::json!([total, total]);
        assert!(serde_json::from_value::<PurgeEvidence>(bad).is_err());
        assert_eq!(evidence.report_at(erased, Some(Timestamp(11)), Timestamp(95)), None);
        evidence.retired.as_mut().unwrap().floor = 7;
        assert_eq!(evidence.report_at(erased, None, Timestamp(95)), None);
        evidence.retired = None;
        evidence.kept_totals.insert(KeptTotalIdentity { generation: 0, ..total });
        assert_eq!(evidence.report_at(erased, None, Timestamp(95)), None);
    }

    #[test]
    fn destruction_requires_attested_custody_and_a_complete_durable_report() {
        use rtdb_domain::erasure_assurance::ErasureAssurance;
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = |frames| facts(&none, &routers, 2, frames, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge(2).erased;
        let destroyed = |report: &PurgeEvidence| report.attests_destruction(erased, None, Timestamp(100));
        let mut complete = purge(2).evidence();
        assert!(!destroyed(&complete));
        complete.erasure_assurance = Some(ErasureAssurance::Local);
        assert!(!destroyed(&complete));
        complete.erasure_assurance = Some(ErasureAssurance::DistributedAttested);
        assert!(destroyed(&complete));
        let mut pending = purge(1).evidence();
        pending.erasure_assurance = complete.erasure_assurance;
        assert!(!destroyed(&pending));
        complete.family_mask_digest = None;
        assert!(!destroyed(&complete));
    }

    #[test]
    fn report_binds_the_cut_and_both_inventories_even_after_reconstruction() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = |frames| facts(&none, &routers, 2, frames, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge(2).erased;
        let observed = Timestamp(100);
        let mut open = purge(1).evidence();
        assert_eq!(open.report_at(erased, None, observed), Some(PurgeReport::Pending));
        open.family_mask_digest = None;
        assert_eq!(open.report_at(erased, None, observed), None);
        let mut evidence = purge(2).evidence();
        assert_eq!(evidence.report_at(erased, None, observed), Some(PurgeReport::Durable(Timestamp(95))));
        evidence.lost_regions.push(DestroyedLostRegion {
            cell: "cell".into(), region: "west".into(), loss: [3; 16], recorded_at: observed, statement: [4; 32],
        });
        assert_eq!(evidence.report_at(erased, None, observed), Some(PurgeReport::Durable(observed)));
        assert_eq!(evidence.report_at(erased, None, Timestamp(99)), None);
        evidence.audit = [7; 32];
        assert_eq!(evidence.report_at(erased, None, observed), None);

        let mut local = purge(2);
        local.durable = None;
        local.family_mask_digest = None;
        let mut volatile = local.evidence();
        assert_eq!(volatile.report_at(erased, None, observed), Some(PurgeReport::Volatile(Timestamp(80))));
        volatile.lost_regions = evidence.lost_regions;
        assert_eq!(volatile.report_at(erased, None, observed), None);
    }

    #[test]
    fn equal_log_counts_cannot_replace_a_missing_database() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let mut purge = facts(&none, &routers, 2, 2, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let logs = &mut purge.durable.as_mut().unwrap().logs;
        let other = logs.remove(&DatabaseId([2; 16])).unwrap();
        logs.insert(DatabaseId([3; 16]), other);
        assert_eq!(purge.evidence().record_at(), None);
    }

    /// The purge is dated by the latest proof of its lines and waits for every one: frames destroyed and images retired
    /// after the passing audit date it, and a settled line that recorded no time keeps it owed.
    #[test]
    fn the_purge_waits_for_every_line_and_is_dated_by_the_latest_proof() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let at = |frames, images| facts(&none, &routers, 2, 2, 2, frames, images).evidence().record_at();
        assert_eq!(at(Some(Timestamp(85)), Some(Timestamp(95))), Some(Timestamp(95)));
        assert_eq!(at(Some(Timestamp(99)), Some(Timestamp(95))), Some(Timestamp(99)), "the frames were destroyed last");
        assert_eq!(at(Some(Timestamp(20)), Some(Timestamp(30))), Some(Timestamp(80)), "never before the passing audit");
        assert_eq!(at(None, Some(Timestamp(95))), None, "a destruction that recorded no time is owed");
        assert_eq!(facts(&none, &routers, 2, 1, 2, Some(Timestamp(85)), Some(Timestamp(95))).evidence().record_at(), None,
            "a pending Log line is owed");
        assert_eq!(record_at([]), Some(Timestamp(0)));
    }
}
