//! Create-only archive of the settled R53 receipt, indexed on the issuer's erase ledger.

use rtdb_value::error::public;
use crate::ledger_storage::Entry;

use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};

const FAMILY: RegisterFamily = RegisterFamily::new(
    GrantClass::DomainMutable, WriteDiscipline::Cas, rtdb_register_schema::register_owner!(), "erase-receipt", 1,
);

use rtdb_store::register::{Attempts, Exchanged, Expected, RegisterStore, unsettled};
use crate::purge::{PurgeEvidence, PurgeReport, StoreSurface};
use rtdb_storage_encoding::coord::{DatabaseId, TimedCut};
use rtdb_value::{error::{Anomaly, Code, FaultKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_census;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

use log_census::Unopened;
use receipt_step::{Publication, Published, Stays, beside_debts, giving_up, owed, owing, proposing, publishing, withdrawing};

type Receipt = receipt_step::Receipt<ArchivedPurge>;
/// Each database that owed a root after the receipt was given up, with the time of its first such root.
type Late = std::collections::BTreeMap<Uuid, Timestamp>;
type Standing = receipt_step::Standing<ArchivedPurge, Late>;

const PURGE_ARCHIVE: Code = public::CORRUPT_OBJECT.named("rtdb.erasure/purge-archive");

/// The immutable facts authenticated by a pool signer when the archived receipt is served.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedPurge {
    /// Retained after the selector is removed, including the local-only case.
    pub recovery_bucket: Option<String>,
    pub erase_ordinals: std::collections::BTreeSet<u32>,
    pub erased: TimedCut,
    pub observed: Timestamp,
    pub target: Timestamp,
    pub erase_by: Timestamp,
    pub evidence: PurgeEvidence,
}

impl ArchivedPurge {
    /// What the receipt says of the erase of `issuer` at `position`.
    fn checked(&self, issuer: Uuid, position: u64) -> crate::finished::ReceiptCheck {
        let database = DatabaseId::from_uuid(issuer);
        let replica_mismatch = self.recovery_bucket.is_some() != self.evidence.surfaces.iter().any(|line| line.surface == StoreSurface::Replica);
        crate::finished::ReceiptCheck {
            same_erase: self.erased.basis.database_id() == database.0 && self.erased.basis.position() == position,
            replica_matches: !replica_mismatch,
            not_retired: self.evidence.retired.is_none(),
            durable: matches!(self.evidence.report_at(self.erased, self.observed), Some(PurgeReport::Durable(_))),
        }
    }

    fn check(&self, issuer: Uuid, position: u64) -> Result<()> {
        if !crate::finished::receipt_is_valid(self.checked(issuer, position)) {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The receipt does not settle the archived erase"));
        }
        Ok(())
    }

    fn routers_match(&self, entry: &Entry) -> bool {
        let has_routers = self.evidence.surfaces.iter().any(|line| line.surface == StoreSurface::IndexRouters);
        has_routers == entry.tables.iter().any(|(table, _)| *table == rtdb_index::generation::router_models_table())
    }

    /// Compare the installed winner with the immutable ledger before discarding the selector.
    pub(crate) fn covers(&self, entry: &Entry) -> bool {
        let same_ops_and_times = crate::operations::same(self.erased.system_time, &self.erase_ordinals, entry.t_e, &entry.erase_ordinals)
            && self.erase_by == entry.erase_by;
        let same_metadata = self.evidence.kept_totals == entry.kept_totals
            && self.recovery_bucket == entry.recovery_bucket;
        let discharged = self.evidence.durable_settlement.as_ref().is_some_and(|settlement| {
            entry.discharged_by(self.erased.basis.database_id(), settlement)
        });
        crate::finished::receipt_covers_entry(same_ops_and_times, same_metadata, self.routers_match(entry), discharged)
    }

    /// Only a whole, durably settled family receipt can be archived.
    pub fn is_settled(&self) -> bool {
        self.check(Uuid::from_bytes(self.erased.basis.database_id()), self.erased.basis.position()).is_ok()
    }
}

/// The late databases of `held` with `database`, which keeps the time of its first root.
fn late_with(held: Option<&Standing>, database: Uuid, at: Timestamp) -> Late {
    let mut late = match held.and_then(|held| held.late.clone()) {
        Some(late) => late,
        None => Late::new(),
    };
    late.entry(database).or_insert(at);
    late
}

/// What the archive stores of a receipt that was checked whole: its databases without the members of its settlement.
fn compact(mut receipt: ArchivedPurge) -> Result<ArchivedPurge> {
    let evidence = &mut receipt.evidence;
    let settlement = evidence.durable_settlement.as_ref().ok_or_else(missing_settlement)?;
    let members: BTreeSet<u128> = settlement.members.keys().map(number).collect();
    let databases: Vec<u128> = evidence.databases.iter().map(number).collect();
    evidence.databases = log_census::stored(&databases, &members).into_iter().map(numbered).collect();
    Ok(receipt)
}

/// A database as a number of the same order.
fn number(database: &DatabaseId) -> u128 { u128::from_be_bytes(database.0) }

fn numbered(number: u128) -> DatabaseId { DatabaseId(number.to_be_bytes()) }

fn missing_settlement() -> Anomaly {
    Anomaly::from_code(PURGE_ARCHIVE, "A published purge requires its member discharges")
}

/// What became of a receipt that was to be given up ([`PurgeArchive::give_up`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GaveUp {
    GivenUp,
    /// It was published first, and the erase is proved.
    Published,
    /// A relative owed a root since the caller read the count. Nothing changed, and the caller has to judge again.
    OwedSince,
}

/// Passive access to receipts. The first complete receipt wins, including its original observation time and counts.
pub struct PurgeArchive<'a> {
    registers: &'a RegisterStore,
    domain: &'a str,
    recovery_bucket: Option<String>,
}

impl<'a> PurgeArchive<'a> {
    pub(crate) fn new(registers: &'a RegisterStore, domain: &'a str, recovery_bucket: Option<String>) -> Self {
        Self { registers, domain, recovery_bucket }
    }

    fn check(&self, receipt: &ArchivedPurge, issuer: Uuid, position: u64) -> Result<()> {
        receipt.check(issuer, position)?;
        if self.recovery_bucket != receipt.recovery_bucket {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The archive and opener name different recovery media"));
        }
        Ok(())
    }

    fn check_live(&self, receipt: &ArchivedPurge, issuer: Uuid, position: u64, entry: &Entry) -> Result<()> {
        self.check(receipt, issuer, position)?;
        Self::check_entry(receipt, entry)
    }

    fn check_entry(receipt: &ArchivedPurge, entry: &Entry) -> Result<()> {
        if !receipt.covers(entry) {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The purge does not cover the committed erase inventory"));
        }
        Ok(())
    }

    fn key(&self, issuer: Uuid, position: u64) -> Result<RegisterKey> {
        FAMILY.key(self.domain, &[&issuer.simple().to_string(), &format!("{position:016x}")])
    }

    /// The whole receipt of what the archive stores. The Log line binds the databases that stood there before, so a stored list
    /// that is damaged is refused here.
    fn reopen(&self, mut receipt: ArchivedPurge, issuer: Uuid, position: u64) -> Result<ArchivedPurge> {
        let evidence = &mut receipt.evidence;
        let settlement = evidence.durable_settlement.as_ref().ok_or_else(missing_settlement)?;
        let extras: Vec<u128> = evidence.databases.iter().map(number).collect();
        let members: Vec<u128> = settlement.members.keys().map(number).collect();
        let databases = log_census::opened(issuer.as_u128(), &extras, &members).map_err(|refused| match refused {
            Unopened::Unordered => Anomaly::from_code(PURGE_ARCHIVE, "Unordered additional log reviews"),
            Unopened::NoIssuer => missing_settlement(),
        })?;
        evidence.databases = databases.into_iter().map(numbered).collect();
        self.check(&receipt, issuer, position)?;
        Ok(receipt)
    }

    /// [`Self::reopen`] for the erase that `entry` records.
    fn reopen_for(&self, receipt: ArchivedPurge, issuer: Uuid, position: u64, entry: &Entry) -> Result<ArchivedPurge> {
        let receipt = self.reopen(receipt, issuer, position)?;
        Self::check_entry(&receipt, entry)?;
        Ok(receipt)
    }

    pub async fn read(&self, issuer: Uuid, position: u64) -> Result<Option<ArchivedPurge>> {
        let Some(record) = self.registers.family::<Standing>(FAMILY).read(&self.key(issuer, position)?).await? else {
            return Ok(None);
        };
        let Receipt::PublishedDelta(receipt) = record.value.receipt else { return Ok(None) };
        self.reopen(receipt, issuer, position).map(Some)
    }

    /// The published receipt of the erase that `entry` records.
    pub async fn published(&self, issuer: Uuid, position: u64, entry: &Entry) -> Result<Option<ArchivedPurge>> {
        let receipt = self.read(issuer, position).await?;
        if let Some(receipt) = &receipt { Self::check_entry(receipt, entry)?; }
        Ok(receipt)
    }

    /// Proposes `receipt`. `judged` is the count of [`Self::debts`] that was read before its evidence. Where a root was owed since,
    /// nothing is proposed, and the erase has to be judged again.
    pub async fn prepare(&self, issuer: Uuid, position: u64, entry: &Entry, receipt: ArchivedPurge, judged: u64) -> Result<()> {
        if rtdb_buggify::buggify!("erase_ledger.purge_archive.yield_before_prepare", 120_000) {
            self.registers.space().monotonic().yield_now().await;
        }
        self.check_live(&receipt, issuer, position, entry)?;
        let key = self.key(issuer, position)?;
        match self.registers.family::<Standing>(FAMILY).exchange(&key, Attempts::UpTo(1), |held: Option<&Standing>| proposing(held, &receipt, judged)).await? {
            // Losing this write is safe: publish opens and checks the winner at this same key.
            Exchanged::Written(_) | Exchanged::Kept(_) | Exchanged::Contended | Exchanged::Refused(Published) => Ok(()),
            Exchanged::Unsettled => Err(unsettled(key.as_str())),
        }
    }

    /// Takes back a proposal that is not published, so that nobody publishes it later. Answers the published receipt where
    /// one stands: it is final.
    pub async fn withdraw(&self, issuer: Uuid, position: u64, entry: &Entry) -> Result<Option<ArchivedPurge>> {
        let key = self.key(issuer, position)?;
        match self.registers.family::<Standing>(FAMILY).exchange(&key, Attempts::Unbounded, |held: Option<&Standing>| {
            beside_debts(held, withdrawing(held.map(|held| &held.receipt)))
        }).await? {
            Exchanged::Written(_) | Exchanged::Kept(_) => Ok(None),
            Exchanged::Refused(Published) => self.published(issuer, position, entry).await,
            // The withdrawal may have landed. Unbounded attempts never end as contended. A repeat finds what stands.
            Exchanged::Contended | Exchanged::Unsettled => Err(unsettled(key.as_str())),
        }
    }

    /// How many roots were owed to the erase ([`Self::owe`]). Read it before the evidence that a receipt or a last word is judged on.
    pub async fn debts(&self, issuer: Uuid, position: u64) -> Result<u64> {
        let held = self.registers.family::<Standing>(FAMILY).read(&self.key(issuer, position)?).await?;
        Ok(owed(held.as_ref().map(|record| &record.value)))
    }

    /// Counts a root that `database` owes to the erase, once the fact that names the root is stored. Whoever reads the count
    /// afterwards finds the fact, and a last word that was judged on an earlier count does not land. After a last word the
    /// database stands beside it, with the time `at` of its first root since.
    /// If this would reuse an earlier count, refuse the debt and leave the root unpublished.
    pub async fn owe(&self, issuer: Uuid, position: u64, database: Uuid, at: Timestamp) -> Result<()> {
        let key = self.key(issuer, position)?;
        match self.registers.family::<Standing>(FAMILY).exchange(&key, Attempts::Unbounded, |held: Option<&Standing>| {
            owing(held, late_with(held, database, at))
        }).await? {
            Exchanged::Written(_) | Exchanged::Kept(_) => Ok(()),
            Exchanged::Refused(receipt_step::DebtExhausted) => Err(Anomaly::from_code(
                Kind::Fault(FaultKind::UnrecordableDecision).code(), "The purge archive cannot count another owed root",
            )),
            // It may have landed. A repeat needs another count before publication.
            Exchanged::Contended | Exchanged::Unsettled => Err(unsettled(key.as_str())),
        }
    }

    /// Each database that owed a root after the receipt was given up, with the time of the first one. It stays here when the debt
    /// is settled, so the caller asks the progress whether it is.
    pub async fn owed_late(&self, issuer: Uuid, position: u64) -> Result<std::collections::BTreeMap<DatabaseId, Timestamp>> {
        let held = self.registers.family::<Standing>(FAMILY).read(&self.key(issuer, position)?).await?;
        Ok(held.and_then(|record| record.value.late).unwrap_or_default().into_iter()
            .map(|(database, at)| (DatabaseId::from_uuid(database), at)).collect())
    }

    /// Gives up the receipt of an erase that can not be proved, before anybody is told so. `judged` is the count of
    /// [`Self::debts`] that was read before the lines that are missing.
    pub async fn give_up(&self, issuer: Uuid, position: u64, judged: u64) -> Result<GaveUp> {
        let key = self.key(issuer, position)?;
        match self.registers.family::<Standing>(FAMILY).exchange(&key, Attempts::Unbounded, |held: Option<&Standing>| giving_up(held, judged)).await? {
            Exchanged::Written(_) | Exchanged::Kept(_) => Ok(GaveUp::GivenUp),
            Exchanged::Refused(Stays::Published) => Ok(GaveUp::Published),
            Exchanged::Refused(Stays::OwedSince) => Ok(GaveUp::OwedSince),
            // It may have landed. Unbounded attempts never end as contended. A repeat finds what stands.
            Exchanged::Contended | Exchanged::Unsettled => Err(unsettled(key.as_str())),
        }
    }

    /// Whether the receipt was given up ([`Self::give_up`]).
    pub async fn given_up(&self, issuer: Uuid, position: u64) -> Result<bool> {
        let held = self.registers.family::<Standing>(FAMILY).read(&self.key(issuer, position)?).await?;
        Ok(held.is_some_and(|record| matches!(record.value.receipt, Receipt::GivenUp)))
    }

    /// Publishes the prepared receipt, or answers the one that is published. `None` where the proposal was withdrawn, or the
    /// receipt given up.
    pub async fn publish(&self, issuer: Uuid, position: u64, entry: &Entry) -> Result<Option<ArchivedPurge>> {
        let key = self.key(issuer, position)?;
        let missing = || Anomaly::from_code(PURGE_ARCHIVE, "A prepared purge receipt disappeared");
        let record = self.registers.family::<Standing>(FAMILY).read(&key).await?.ok_or_else(missing)?;
        match publishing(&record.value, |proposed: &ArchivedPurge| {
            self.check_live(proposed, issuer, position, entry)?;
            compact(proposed.clone())
        })? {
            Publication::Stands(delta) => self.reopen_for(delta.clone(), issuer, position, entry).map(Some),
            Publication::Nothing => Ok(None),
            Publication::Write(published, proposed) => {
                if self.registers.family::<Standing>(FAMILY).cas(Expected::held(&record.tag), &published).await?.applied().is_some() {
                    return Ok(Some(proposed.clone()));
                }
                // Another publisher won, or the proposal was withdrawn.
                self.published(issuer, position, entry).await
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::purge::{DurableSettlement, MemberDischarge, SurfaceLine, SurfaceState, destroyed_log_line};
    use rtdb_storage_encoding::coord::Cut;

    pub(crate) fn entry(issuer: Uuid) -> Entry {
        Entry {
            number: 1, erase_ordinals: [2, 7].into(), tables: vec![], t_e: Timestamp(10), erase_by: Timestamp(200),
            scope: vec![issuer.into_bytes()], recovery_bucket: None, inflight_micros: 3_600_000_000,
            units: vec![], resolves: vec![], rows_owed: false, part_of: None, kept_totals: Default::default(),
            page_set: 0,
        }
    }

    pub(crate) fn receipt(issuer: Uuid, position: u64) -> ArchivedPurge {
        let database = DatabaseId::from_uuid(issuer);
        let erased = TimedCut { basis: Cut::new(database.0, position), system_time: Timestamp(10) };
        ArchivedPurge {
            recovery_bucket: None, erase_ordinals: [2, 7].into(), erased,
            observed: Timestamp(90), target: Timestamp(100), erase_by: Timestamp(200),
            evidence: PurgeEvidence {
                surfaces: StoreSurface::BASE.into_iter().map(|surface| if surface == StoreSurface::Log {
                    destroyed_log_line(erased, [5; 32], [4; 32], &[database], Timestamp(80))
                } else { SurfaceLine {
                    surface, state: match surface {
                        StoreSurface::Objects | StoreSurface::Backups | StoreSurface::Replica => SurfaceState::Punctured,
                        _ => SurfaceState::Deleted,
                    }, deleted: 0, punctured: u64::from(surface == StoreSurface::Objects || surface == StoreSurface::Replica),
                    digest: [3; 32], settled: Some(Timestamp(80)),
                } }).collect(),
                key_posture: [4; 32], databases: vec![database], audit: [5; 32],
                kept_totals: Default::default(), family_mask_digest: Some([6; 32]), log_holds: Vec::new(), lost_regions: Vec::new(), erasure_assurance: None, retired: None,
                durable_settlement: Some(DurableSettlement {
                    members: [(database, MemberDischarge::CoveredThrough(position))].into(),
                    key_shredded_positions: [position].into(),
                }),
            },
        }
    }

    #[test]
    fn archive_is_create_only_and_bound_to_the_exact_erase() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let issuer = Uuid::from_u128(1);
            let child = DatabaseId::from_uuid(Uuid::from_u128(2));
            let mut original = receipt(issuer, 8);
            let mut malformed = original.clone();
            malformed.evidence.retired = Some(crate::purge::Retirement { floor: 9, digest: [3; 32] });
            assert!(!malformed.is_settled());
            original.evidence.databases.push(child);
            original.evidence.durable_settlement.as_mut().unwrap().members.insert(child, MemberDischarge::Disposed { at: 8, end: 12 });
            assert!(!original.is_settled());
            let line = original.evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Log).unwrap();
            *line = destroyed_log_line(original.erased, [5; 32], [4; 32], &original.evidence.databases, Timestamp(80));
            let mut lost = original.clone();
            lost.evidence.durable_settlement.as_mut().unwrap().members.remove(&child);
            assert!(lost.is_settled() && lost.covers(&entry(issuer)));
            let mut scoped = entry(issuer);
            scoped.scope.push(child.0);
            assert!(!lost.covers(&scoped));
            assert!(original.covers(&scoped));
            let mut watermark = original.clone();
            watermark.evidence.durable_settlement.as_mut().unwrap().members.insert(child, MemberDischarge::CoveredThrough(12));
            assert!(watermark.covers(&scoped));
            scoped.units.push([1; 32]);
            assert!(!watermark.covers(&scoped));
            assert!(original.covers(&scoped));
            let mut substituted = original.clone();
            substituted.evidence.databases[1] = DatabaseId([9; 16]);
            substituted.evidence.durable_settlement.as_mut().unwrap().members.remove(&child);
            assert!(!substituted.is_settled());
            let mut repeated = original.clone();
            repeated.evidence.databases[1] = repeated.evidence.databases[0];
            assert!(!repeated.is_settled());
            let archive = PurgeArchive::new(&registers, "domain", None);
            assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
            assert!(archive.prepare(issuer, 9, &entry(issuer), original.clone(), 0).await.is_err());
            let mut other = entry(issuer);
            other.erase_ordinals = [2, 8].into();
            assert!(archive.prepare(issuer, 8, &other, original.clone(), 0).await.is_err());
            archive.prepare(issuer, 8, &entry(issuer), original.clone(), 0).await.unwrap();
            assert!(archive.publish(issuer, 8, &other).await.is_err());
            assert_eq!(archive.read(issuer, 8).await.unwrap(), None);

            let later = ArchivedPurge { observed: Timestamp(91), ..original.clone() };
            let reopened = PurgeArchive::new(&registers, "domain", None);
            reopened.prepare(issuer, 8, &entry(issuer), later, 0).await.unwrap();
            assert_eq!(reopened.publish(issuer, 8, &entry(issuer)).await.unwrap(), Some(original.clone()));
            assert_eq!(archive.publish(issuer, 8, &entry(issuer)).await.unwrap(), Some(original.clone()));
            assert!(archive.publish(issuer, 8, &other).await.is_err());
            assert_eq!(reopened.read(issuer, 8).await.unwrap(), Some(original));
        })
    }

    #[test]
    fn a_withdrawn_proposal_is_never_published_and_a_published_receipt_is_never_withdrawn() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let archive = PurgeArchive::new(&registers, "domain", None);
            let issuer = Uuid::from_u128(1);
            let (entry, early) = (entry(issuer), receipt(issuer, 8));
            assert_eq!(archive.withdraw(issuer, 8, &entry).await.unwrap(), None);
            archive.prepare(issuer, 8, &entry, early.clone(), 0).await.unwrap();
            for _ in 0..2 { assert_eq!(archive.withdraw(issuer, 8, &entry).await.unwrap(), None); }
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None);
            assert_eq!(archive.read(issuer, 8).await.unwrap(), None);

            let audited_again = ArchivedPurge { observed: Timestamp(95), ..early };
            archive.prepare(issuer, 8, &entry, audited_again.clone(), 0).await.unwrap();
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), Some(audited_again.clone()));
            assert_eq!(archive.withdraw(issuer, 8, &entry).await.unwrap(), Some(audited_again.clone()));
            assert_eq!(archive.read(issuer, 8).await.unwrap(), Some(audited_again));
        })
    }

    /// Whoever is told that there is no proof is never shown a receipt later, and the other way round.
    #[test]
    fn a_receipt_that_was_given_up_is_never_published_and_a_published_one_is_never_given_up() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let archive = PurgeArchive::new(&registers, "domain", None);
            let issuer = Uuid::from_u128(1);
            let entry = entry(issuer);
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), 0).await.unwrap();
            assert!(!archive.given_up(issuer, 8).await.unwrap(), "a proposal is no such word");
            for _ in 0..2 {
                assert_eq!(archive.give_up(issuer, 8, 0).await.unwrap(), GaveUp::GivenUp);
                assert!(archive.given_up(issuer, 8).await.unwrap());
            }
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None, "the proposal of another node is lost");
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), 0).await.unwrap();
            assert_eq!(archive.withdraw(issuer, 8, &entry).await.unwrap(), None);
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None);
            assert_eq!(archive.give_up(issuer, 8, 0).await.unwrap(), GaveUp::GivenUp);

            archive.prepare(issuer, 9, &entry, receipt(issuer, 9), 0).await.unwrap();
            let published = archive.publish(issuer, 9, &entry).await.unwrap();
            assert!(published.is_some());
            assert_eq!(archive.give_up(issuer, 9, 0).await.unwrap(), GaveUp::Published);
            assert_eq!(archive.read(issuer, 9).await.unwrap(), published);
        })
    }

    #[test]
    fn exhausted_debt_cannot_readmit_a_judgement_from_zero() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let archive = PurgeArchive::new(&registers, "domain", None);
            let [issuer, relative] = [1, 2].map(Uuid::from_u128);
            let key = archive.key(issuer, 8).unwrap();
            let old = Standing { owed: u64::MAX - 1, receipt: Receipt::Withdrawn, late: None };
            assert!(registers.family(FAMILY).create(&key, &old).await.unwrap().applied().is_some());
            archive.owe(issuer, 8, relative, Timestamp(20)).await.unwrap();
            assert_eq!(archive.debts(issuer, 8).await.unwrap(), u64::MAX);
            let error = archive.owe(issuer, 8, relative, Timestamp(30)).await.unwrap_err();
            assert!(error.is(&Kind::Fault(FaultKind::UnrecordableDecision)));
            assert_eq!(archive.debts(issuer, 8).await.unwrap(), u64::MAX);
            assert_eq!(archive.give_up(issuer, 8, 0).await.unwrap(), GaveUp::OwedSince);
            let entry = entry(issuer);
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), 0).await.unwrap();
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None);
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), u64::MAX).await.unwrap();
            let published = archive.publish(issuer, 8, &entry).await.unwrap();
            assert!(published.is_some());
            archive.owe(issuer, 8, relative, Timestamp(40)).await.unwrap();
            assert_eq!(archive.read(issuer, 8).await.unwrap(), published);
        })
    }

    /// The disposal reads the count, then what is missing, and a relative owes a root in between.
    #[test]
    fn a_root_owed_since_the_judgement_stops_the_last_word_and_one_owed_later_stands_beside_it() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let archive = PurgeArchive::new(&registers, "domain", None);
            let [issuer, relative] = [1, 2].map(Uuid::from_u128);
            let entry = entry(issuer);
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), 0).await.unwrap();
            let judged = archive.debts(issuer, 8).await.unwrap();
            archive.owe(issuer, 8, relative, Timestamp(20)).await.unwrap();
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None, "the proposal did not know of the root");
            assert_eq!(archive.give_up(issuer, 8, judged).await.unwrap(), GaveUp::OwedSince);
            assert!(!archive.given_up(issuer, 8).await.unwrap());

            // A receipt whose evidence was read before the root is not proposed, and nothing is published.
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), judged).await.unwrap();
            assert_eq!(archive.publish(issuer, 8, &entry).await.unwrap(), None);

            // A proposal and its withdrawal do not bring the old count back.
            let known = archive.debts(issuer, 8).await.unwrap();
            archive.prepare(issuer, 8, &entry, receipt(issuer, 8), known).await.unwrap();
            archive.withdraw(issuer, 8, &entry).await.unwrap();
            assert_eq!(archive.give_up(issuer, 8, judged).await.unwrap(), GaveUp::OwedSince);
            let judged = archive.debts(issuer, 8).await.unwrap();
            assert_eq!(archive.give_up(issuer, 8, judged).await.unwrap(), GaveUp::GivenUp);
            assert!(archive.owed_late(issuer, 8).await.unwrap().is_empty(), "the word was judged with that root");

            for at in [30, 40] { archive.owe(issuer, 8, relative, Timestamp(at)).await.unwrap(); }
            assert!(archive.given_up(issuer, 8).await.unwrap());
            assert_eq!(archive.owed_late(issuer, 8).await.unwrap(), [(DatabaseId::from_uuid(relative), Timestamp(30))].into());

            archive.prepare(issuer, 9, &entry, receipt(issuer, 9), 0).await.unwrap();
            let published = archive.publish(issuer, 9, &entry).await.unwrap();
            archive.owe(issuer, 9, relative, Timestamp(20)).await.unwrap();
            assert_eq!(archive.read(issuer, 9).await.unwrap(), published, "a published receipt stays");
        })
    }

    #[test]
    fn published_delta_preserves_log_only_reviews_and_rejects_a_changed_census() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let archive = PurgeArchive::new(&registers, "domain", None);
            let issuer = Uuid::from_u128(4);
            let [lost, child, later] = [1, 2, 3].map(|id| DatabaseId::from_uuid(Uuid::from_u128(id)));
            let mut scoped = entry(issuer);
            scoped.scope.push(child.0);
            let mut original = receipt(issuer, 8);
            original.evidence.databases.extend([lost, child, later]);
            original.evidence.durable_settlement.as_mut().unwrap().members.insert(child,
                MemberDischarge::Disposed { at: 8, end: 12 });
            let sign_log = |record: &mut ArchivedPurge| {
                let evidence = &mut record.evidence;
                let line = evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Log).unwrap();
                *line = destroyed_log_line(record.erased, evidence.audit, evidence.key_posture, &evidence.databases, Timestamp(80));
            };
            sign_log(&mut original);
            let mut reordered = original.clone();
            reordered.evidence.databases.swap(1, 2);
            sign_log(&mut reordered);
            assert!(archive.prepare(issuer, 8, &scoped, reordered, 0).await.is_err());
            let mut partial = original.clone();
            partial.evidence.durable_settlement.as_mut().unwrap().members.remove(&child);
            assert!(archive.prepare(issuer, 8, &scoped, partial, 0).await.is_err());
            archive.prepare(issuer, 8, &scoped, original.clone(), 0).await.unwrap();
            let changed = Entry { scope: vec![issuer.into_bytes(), lost.0], ..scoped.clone() };
            let mut challenger = original.clone();
            let claims = &mut challenger.evidence.durable_settlement.as_mut().unwrap().members;
            claims.remove(&child);
            claims.insert(lost, MemberDischarge::Disposed { at: 8, end: 13 });
            archive.prepare(issuer, 8, &changed, challenger, 0).await.unwrap();
            assert!(archive.publish(issuer, 8, &changed).await.is_err());
            assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
            assert_eq!(archive.publish(issuer, 8, &scoped).await.unwrap(), Some(original.clone()));
            let key = archive.key(issuer, 8).unwrap();
            let stored = registers.family::<Standing>(FAMILY).read(&key).await.unwrap().unwrap();
            let Receipt::PublishedDelta(delta) = stored.value.receipt else { panic!("expected published receipt") };
            assert_eq!(delta.evidence.databases, [lost, later]);
            for extras in [vec![lost], vec![lost, lost], vec![lost, child, later], vec![later, lost]] {
                let mut damaged = delta.clone();
                damaged.evidence.databases = extras;
                assert!(archive.reopen(damaged, issuer, 8).is_err());
            }
            assert!(archive.publish(issuer, 8, &changed).await.is_err());
            assert_eq!(archive.read(issuer, 8).await.unwrap(), Some(original));
        })
    }

    #[test]
    fn reopening_interleaves_reviews_on_both_sides_of_the_issuer_without_deduplication() {
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let archive = PurgeArchive::new(&registers, "domain", None);
        let issuer = Uuid::from_u128(4);
        let mut original = receipt(issuer, 8);
        let evidence = &mut original.evidence;
        for id in [1, 2, 3, 5, 6, 7] {
            let db = DatabaseId::from_uuid(Uuid::from_u128(id));
            evidence.databases.push(db);
            if id == 2 || id == 6 {
                evidence.durable_settlement.as_mut().unwrap().members.insert(db, MemberDischarge::CoveredThrough(8));
            }
        }
        let line = evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Log).unwrap();
        *line = destroyed_log_line(original.erased, evidence.audit, evidence.key_posture, &evidence.databases, Timestamp(80));
        let mut delta = compact(original.clone()).unwrap();
        assert_eq!(archive.reopen(delta.clone(), issuer, 8).unwrap(), original);
        delta.evidence.durable_settlement.as_mut().unwrap().members.remove(&DatabaseId::from_uuid(issuer));
        assert!(archive.reopen(delta, issuer, 8).is_err());
    }

    #[test]
    fn recovery_history_cannot_publish_or_reopen_a_proposal_missing_replica() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let issuer = Uuid::from_u128(1);
            let local = PurgeArchive::new(&registers, "domain", None);
            let recovery = PurgeArchive::new(&registers, "domain", Some("east".into()));
            let proposed = receipt(issuer, 8);
            assert!(recovery.prepare(issuer, 8, &entry(issuer), proposed.clone(), 0).await.is_err());
            local.prepare(issuer, 8, &entry(issuer), proposed, 0).await.unwrap();
            assert!(recovery.publish(issuer, 8, &entry(issuer)).await.is_err());
            let required = Entry { recovery_bucket: Some("east".into()), ..entry(issuer) };
            assert!(local.publish(issuer, 8, &required).await.is_err());
            assert_eq!(local.read(issuer, 8).await.unwrap(), None);
            local.publish(issuer, 8, &entry(issuer)).await.unwrap();
            assert!(recovery.read(issuer, 8).await.is_err());

            let mut complete = receipt(issuer, 9);
            let replica = SurfaceLine { surface: StoreSurface::Replica, ..complete.evidence.surfaces[2].clone() };
            complete.evidence.surfaces.push(replica);
            assert!(recovery.prepare(issuer, 9, &required, complete.clone(), 0).await.is_err());
            complete.recovery_bucket = required.recovery_bucket.clone();
            recovery.prepare(issuer, 9, &required, complete.clone(), 0).await.unwrap();
            let other = PurgeArchive::new(&registers, "domain", Some("west".into()));
            assert!(other.publish(issuer, 9, &required).await.is_err());
            assert!(local.publish(issuer, 9, &required).await.is_err());
            assert_eq!(recovery.publish(issuer, 9, &required).await.unwrap(), Some(complete));
            assert!(other.read(issuer, 9).await.is_err());
            assert!(local.read(issuer, 9).await.is_err());
        })
    }

    #[test]
    fn archive_needs_a_unique_dated_census_even_after_reopen() {
        let original = receipt(Uuid::from_u128(1), 8);
        assert!(original.is_settled());
        let mut invalid = original.clone();
        let backup = invalid.evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Backups).unwrap();
        backup.settled = Some(Timestamp(79));
        assert!(!invalid.is_settled());
        let mut invalid = original.clone();
        invalid.evidence.surfaces[0].state = SurfaceState::Punctured;
        assert!(!invalid.is_settled());
        for index in 0..original.evidence.surfaces.len() {
            let mut missing = original.clone();
            missing.evidence.surfaces.remove(index);
            assert!(!missing.is_settled());
            let mut duplicate = original.clone();
            duplicate.evidence.surfaces.push(original.evidence.surfaces[index].clone());
            assert!(!duplicate.is_settled());
            for settled in [None, Some(Timestamp(91))] {
                let mut undated = original.clone();
                undated.evidence.surfaces[index].settled = settled;
                assert!(!undated.is_settled());
            }
        }
    }

    #[test]
    fn archive_refuses_a_receipt_with_unsettled_surfaces() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let issuer = Uuid::from_u128(1);
            let mut pending = receipt(issuer, 8);
            pending.evidence.surfaces[0].state = SurfaceState::Pending;
            let archive = PurgeArchive::new(&registers, "domain", None);
            assert!(archive.prepare(issuer, 8, &entry(issuer), pending, 0).await.is_err());
            assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
        })
    }
}
