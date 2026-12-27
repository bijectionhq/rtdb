//! What an ended log still owes its relatives, judged before its masking mark closes.
//!
//! A writer that stops between the commit of an erase and its mark leaves the erase owed. The next writer publishes it, but a
//! drop can end the log first. The disposal is then the last one that can: once the mark is closed, the erase reaches nobody.

#[path = "owed_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_erase_step;
#[path = "owed_erase_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_erase_w34_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_log::physical::BoxFuture;
use rtdb_erase_ledger::{erase_ledger::{self, MaskingMarks}, failed_read::FailedRead, masking_mark::{ClosedMark, MarkStanding}};
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_lineage::lineage_secrets;
use rtdb_lineage::lineage::{self, fork_fence::ForkFence, unconfirmed_holds::UnconfirmedHolds, owed_erase::{NamedErase, OwedErase}, unread::{UnreadableProof, UnreadableRange}};
use rtdb_log::{DatabaseLog, ended::{EndKind, LogEnded}, lost_end::LostEnd, unread::{Accounting, Asked}};
use rtdb_reclaim::{FamilyReaders, MarkCloseAdmission, OwedFacts, OwedVerdict, owed_verdict};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, ordered_hex::hex_bytes, outcome::Turn};
use uuid::Uuid;

use super::{
    collection::{coverage::StoredGenerations, disposal_evidence::{Relatives, UnreadWait, readers, relatives, unreadable}},
    collector::{Collector, DropOrder}, erasure::ErasureIncident,
};

/// Replays an ended log and publishes the erase it still owes, as its next writer would have.
pub trait OwedErases: Send + Sync {
    /// `Ok` means that `log`, replayed to its End, owes no erase any more.
    fn publish<'a>(&'a self, log: &'a DatabaseLog, ended: LogEnded) -> BoxFuture<'a, Result<()>>;
}

/// A caller that can open no database. An erase that is still owed keeps the disposal waiting for one that can.
pub struct NoPublisher;

impl OwedErases for NoPublisher {
    fn publish<'a>(&'a self, _: &'a DatabaseLog, _: LogEnded) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(kept("This disposal cannot open the database to publish an erase it owes")) })
    }
}

fn kept(reason: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::UNCERTIFIED_COVERAGE, format!("The database is kept. {reason}"))
}

/// The erases of `database` past `published` that the ledger describes. An entry is written before its mark rises, so an
/// erase can be named here although the log that committed it is lost.
///
/// An entry that is damaged for good is named by its position and by what of it still opens, and raises an incident of its
/// own. It must not keep the database: the files of the family would then outlive every deadline for one that nobody can read.
/// An entry that opens and that this build does not understand keeps the database: a newer build can name its erase.
/// A refusal that can pass ends the reading instead, because the record is stored once and would lack what a later pass finds.
async fn named_erases(storage: &crate::ErasureStorage, database: Uuid, published: u64) -> Result<Vec<NamedErase>> {
    let (store, domain) = (storage.store().as_ref(), storage.domain_name());
    let mut named = Vec::new();
    let listed = storage.told_of_ledger(database, erase_ledger::listed(store, domain, database).await)?;
    for position in listed.into_iter().filter(|&position| owed_erase_step::unpublished(position, published)) {
        named.push(named_erase(storage, database, position).await?);
    }
    Ok(named)
}

async fn named_erase(storage: &crate::ErasureStorage, database: Uuid, position: u64) -> Result<NamedErase> {
    let (store, domain) = (storage.store().as_ref(), storage.domain_name());
    let (entry, subjects, unread) = match erase_ledger::subjects(store, domain, database, position).await {
        Ok((entry, subjects)) => (Some(entry), Some(subjects), None),
        Err(error) if lost_for_good(&error) => {
            raise_unread(storage, database, position, &error);
            let entry = still_opens(erase_ledger::written_entry(store, domain, database, position).await)?;
            (entry, None, Some(error.code.name.to_owned()))
        }
        Err(error) => {
            // No retry of this build ends it, so an operator is told that the disposal waits for it.
            if error.code == rtdb_erase_ledger::errors::ERASE_LEDGER { raise_unread(storage, database, position, &error); }
            return Err(error);
        }
    };
    let mut rows: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for subjects in &subjects {
        let whole = subjects.tables.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        let exact = subjects.versions.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        for (table, iid) in whole.chain(exact) {
            rows.entry(format!("{}.{}", table.schema, table.table)).or_default().insert(hex_bytes(&iid.0));
        }
    }
    Ok(NamedErase {
        position,
        erase_ids: entry.iter().flat_map(|entry| &entry.erase_ordinals)
            .map(|&ordinal| hex_bytes(&rtdb_typed::submit::erasure_id(Version(position), ordinal))).collect(),
        rows, units: entry.iter().flat_map(|entry| &entry.units).map(|unit| hex_bytes(unit)).collect(), unread,
    })
}

fn raise_unread(storage: &crate::ErasureStorage, database: Uuid, position: u64, error: &Anomaly) {
    ErasureIncident::LedgerShort {
        issuer: database, code: error.code.name.to_owned(),
        refusal: format!("The entry at {position} cannot be read. {}", error.message.clone().unwrap_or_default()),
    }.raise(storage.incidents());
}

/// Whether no later read of a ledger entry can end otherwise.
fn lost_for_good(error: &Anomaly) -> bool { FailedRead::of(error).is_final() }

/// Whether the record of a declared loss was read and does not say where the successor starts. Its End was checked before, so a
/// CA that is missing here is not the cause. The relatives are then flagged from position zero, which is more than was lost.
pub(super) fn start_is_lost(error: &Anomaly) -> bool {
    owed_erase_step::lost_start(
        lost_for_good(error), error.code.is(&rtdb_log::errors::REFUSED_FAULT), error.code.is(&rtdb_log::errors::FENCE_CERTIFICATE),
    )
}

/// What of a damaged entry still opens: nothing, once it is lost for good.
fn still_opens<T>(read: Result<Option<T>>) -> Result<Option<T>> {
    match read {
        Ok(entry) => Ok(entry),
        Err(error) => crate::overlooked::unread_entry(lost_for_good(&error), error),
    }
}

/// Whether the stored incident of `database` flags every relative.
async fn flagged(store: &UnitStore, database: Uuid, end: u64, relatives: &Relatives) -> Result<bool> {
    let Relatives::Named(relatives) = relatives else { return Ok(false) };
    Ok(owed_erase_step::flagged_family(OwedErase::of(store, database).await?.map(|record| record.covers(end, relatives))))
}

fn known(relatives: &Relatives) -> FamilyReaders {
    match relatives {
        Relatives::Named(relatives) => readers(relatives),
        Relatives::Open | Relatives::UnderWay | Relatives::Unlisted => FamilyReaders::Unknown,
    }
}

/// The log position of the erase that the mark stands at. A mark names a version, and the End of a lost log counts log
/// positions, which stand lower in a database that was imported from another region. `None` where the version `line` is not
/// known, so the mark then excuses no lost record.
fn marked_at(line: Option<FrameCoordinates>, erased_through: Option<u64>) -> Option<u64> {
    line?.lsn(Version(erased_through?)).map(|at| at.0)
}

/// Puts on record what a declared loss may have taken from the relatives of the lost database: the erases that its ledger
/// still describes and its mark never covered, and everything past the point that survived, which nobody can name.
/// Every living relative is flagged, a fork that is older than the loss as well as the successor. Answers false while
/// somebody may still be born of the lost database.
///
/// The record is stored for every loss, because nobody can say what stood past the surviving point. The alert is raised only
/// where an erase is known to be lost: the ledger names one above the mark, or the End knew of a masking record above both the
/// mark and that point.
pub(super) async fn record_lost_erases(storage: &crate::ErasureStorage, lost: LostEnd) -> Result<bool> {
    let (store, database) = (storage.store().as_ref(), lost.db());
    lineage::close_to_readers(store, database).await?;
    let relatives = match relatives(store, &CollectionRecords::new(store), database).await? {
        Relatives::Named(relatives) => relatives,
        unknown => {
            let wait = unknown.wait().unwrap_or(UnreadWait::Family);
            tracing::warn!(%database, %wait, "A lost database is not released, because its readers are not all known");
            ErasureIncident::DisposalWaits { database, wait }.raise(storage.incidents());
            return Ok(false);
        }
    };
    let marks = storage.masking_marks().ok_or_else(|| kept(UnreadWait::MaskingMark))?;
    let erased_through = marks.read(database).await?.erase;
    let line = loss_coordinates(store, database).await?;
    let incident = OwedErase {
        database, end: lost.end(), erased_through, last_masking: lost.last_masking(),
        unreadable: vec![UnreadableRange {
            from: owed_erase_step::first_lost(lost.durable()), through: u64::MAX,
            proof: UnreadableProof::DeclaredLost { successor: lost.successor() },
        }],
        named: named_erases(storage, database, owed_erase_step::ledger_floor(erased_through)).await?,
        refusal: "declared-loss".into(), relatives,
    };
    let same = OwedErase::of(store, database).await?.map(|stored| stored == incident);
    if owed_erase_step::already_recorded(same) { return Ok(true); }
    // The alert goes first. A stored record ends this review, so a pass that stops between the two repeats the alert.
    if crate::overlooked::took_an_erase(owed_erase_step::named_loss(incident.named.len()), lost.last_masking(), marked_at(line, erased_through), lost.durable()) {
        ErasureIncident::OwedErase { incident: incident.clone() }.raise(storage.incidents());
    } else {
        tracing::info!(%database, relatives = ?incident.relatives, "A declared loss is recorded on the relatives, and no erase is known to be lost");
    }
    incident.record(store).await?;
    Ok(true)
}

async fn loss_coordinates(store: &UnitStore, database: Uuid) -> Result<Option<FrameCoordinates>> {
    Ok(match rtdb_fold_persisted::durable_roots::newest_readable(store, database).await? {
        Some(Ok(root)) => Some(root.version_line()?),
        Some(Err(_)) | None => None,
    })
}

/// Takes the instances of the ended database, whose mark is `closed`, out of the fence slot of `family`, and tells an operator
/// of the legal holds among them that wait for a decision, or that the record of them failed.
pub(super) async fn settle_slot(storage: &crate::ErasureStorage, database: Uuid, closed: &ClosedMark, family: Uuid) -> Result<()> {
    let wait = match closed.settle_instances(storage.store().as_ref(), family).await {
        Ok(record) => {
            let (holds, units) = record.waiting();
            if !owed_erase_step::holds_pending(holds) { return Ok(()); }
            UnreadWait::UnconfirmedHolds { holds, units }
        }
        Err(error) if error.fate().turn() == Turn::Stop => UnreadWait::UnconfirmedHoldsUnread { code: error.code.name.to_owned() },
        Err(error) => return Err(error),
    };
    ErasureIncident::DisposalWaits { database, wait }.raise(storage.incidents());
    Ok(())
}

/// Whether a legal hold that the lost `database` left waits for the custodian: on its record or still in the slot of the family,
/// or the record is missing or can not be read. A database without a birth record has no family whose slot it could stand in.
pub(super) async fn holds_wait(store: &UnitStore, database: Uuid) -> Result<bool> {
    use owed_erase_step::HoldAction;
    let kept = match UnconfirmedHolds::of(store, database).await {
        Ok(record) => record.map(|record| record.kept().next().is_some()),
        Err(error) if error.fate().turn() == Turn::Stop => return Ok(true),
        Err(error) => return Err(error),
    };
    match owed_erase_step::hold_action(kept) {
        HoldAction::Wait => Ok(true),
        HoldAction::CheckBirth => lineage_secrets::has_birth(store, database).await,
        HoldAction::CheckSlot => {
            let born = lineage_secrets::has_birth(store, database).await?;
            let standing = born && ForkFence::stands(store, lineage_secrets::lineage_of(store, database).await?, database).await?;
            Ok(owed_erase_step::slot_wait(born, standing))
        }
    }
}

/// Releases the holds of a lost database that the custodian decided about. The call that recorded the decision can have stopped
/// before it did.
async fn release_decided_holds(records: &CollectionRecords<'_>, database: Uuid) -> Result<()> {
    let holds = records.loss_holds(database).await;
    if holds.is_ok_and(|holds| owed_erase_w34_step::releases(holds.map(|holds| holds.decided()))) {
        records.release_lost_holds(database).await?;
    }
    Ok(())
}

/// Tells an operator of an instance that a database without its masking mark still has in the fence slot of its family.
async fn tell_standing_instance(storage: &crate::ErasureStorage, database: Uuid, born: bool) -> Result<()> {
    let store = storage.store().as_ref();
    if born && ForkFence::stands(store, lineage_secrets::lineage_of(store, database).await?, database).await? {
        ErasureIncident::DisposalWaits { database, wait: UnreadWait::HoldInstance }.raise(storage.incidents());
    }
    Ok(())
}

/// Frees what a lost database left in the fence slot of its family. Each instance gates the writes of its descendants, its
/// successor among them. So this waits for neither a root of the successor nor the decision about legal holds. The instance of
/// a hold leaves the slot too, but its units stay gated from the record of the lost database until that decision
/// ([`settle_slot`]).
///
/// The End in `lost` comes first. Then every living relative is flagged with what the lost database never published. Then it is
/// stored whether a commit above the end can have been answered, so whether somebody may have been told of a hold. Then the
/// masking mark is closed, and only then the instances go. Each step is stored, so a pass that stops is taken up by the next.
/// The settlement closes the slot for the lost database, so a delayed writer of it adds nothing later. While a fork is under
/// way nobody can be flagged for certain, and the slot stays. So it does without a mark: then its descendants cannot read the
/// ledger either.
pub(super) async fn settle_lost_issuer(storage: &crate::ErasureStorage, lost: LostEnd) -> Result<()> {
    let (store, database) = (storage.store().as_ref(), lost.db());
    let records = CollectionRecords::new(store);
    release_decided_holds(&records, database).await?;
    let born = lineage_secrets::has_birth(store, database).await?;
    // Its disposal closed the mark before it forgot the family.
    if !born && records.fork_staging_closed(database).await? { return Ok(()); }
    let marks = storage.masking_marks().ok_or_else(|| kept(UnreadWait::MaskingMark))?;
    let closed = match storage.told_of_ledger(database, marks.standing(store, lost).await)? {
        MarkStanding::Closed(closed) => closed,
        MarkStanding::Open(_) => {
            if !record_lost_erases(storage, lost).await? { return Ok(()); }
            UnconfirmedHolds::open(store, database, !lost.sealed_at_end()).await?;
            marks.close(store, lost).await?
        }
        MarkStanding::Lost => {
            // Its holds have a record too. Otherwise a loss that left none looks like one whose record was lost.
            UnconfirmedHolds::open(store, database, !lost.sealed_at_end()).await?;
            tell_standing_instance(storage, database, born).await?;
            return Ok(());
        }
    };
    // Without its birth record nobody can name the slot of its family, which the disposal tells. The mark is closed all the same.
    if !born { return Ok(()); }
    settle_slot(storage, database, &closed, lineage_secrets::lineage_of(store, database).await?).await
}

/// Refuses to admit the disposal of the ended `database` while its masking mark is open, and tells an operator. A publisher that
/// was delayed since before the end could still raise an open mark, over an erase that the disposal never judged. Each end closes
/// the mark on its way here, so this meets only one that forgot to. A lost mark cannot be closed, and its end flagged the
/// relatives. A database that was never born has none.
pub(super) async fn require_ended_mark(
    storage: &crate::ErasureStorage, database: Uuid, ending: rtdb_reclaim_ledger::collection::DisposalEnd,
) -> Result<()> {
    use rtdb_reclaim_ledger::collection::DisposalEnd;
    match ending {
        DisposalEnd::Unborn => return Ok(()),
        DisposalEnd::Dropped { .. } | DisposalEnd::UnsealedFork { .. } | DisposalEnd::DeclaredLoss => {}
    }
    if let Some(marks) = storage.masking_marks() && !marks.is_left_open(storage.store().as_ref(), database).await? { return Ok(()); }
    ErasureIncident::DisposalWaits { database, wait: UnreadWait::MaskingMark }.raise(storage.incidents());
    Err(kept(UnreadWait::MaskingMark))
}

/// The code of the refusal to publish the erase that `log` may owe, or `None` once it owes none. A lost mark leaves nothing to raise.
async fn publication_refused(log: &DatabaseLog, ended: LogEnded, order: &DropOrder<'_>, lost_mark: bool) -> Option<String> {
    let database = ended.db();
    if lost_mark {
        Some(rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name.to_string())
    } else {
        order.owed.publish(log, ended).await.err().map(|error| {
            tracing::warn!(%database, code = %error.code.name, "The erase that a dropped database may owe was not published");
            error.code.name.to_string()
        })
    }
}

/// What the judgement of a close goes on from once the publication was refused.
struct Unpublished<'a> {
    marks: &'a MaskingMarks,
    log: &'a DatabaseLog,
    ended: LogEnded,
    order: &'a DropOrder<'a>,
    erased_through: Option<u64>,
    lost_mark: bool,
    /// The newest stored root.
    rooted: u64,
    /// The code of the refusal.
    refusal: String,
}

impl Collector {
    pub(super) fn keeps_open(&self, database: Uuid, wait: UnreadWait) -> Anomaly {
        tracing::warn!(%database, %wait, "A dropped database is kept");
        let refused = kept(&wait);
        ErasureIncident::DisposalWaits { database, wait }.raise(self.storage.incidents());
        refused
    }

    /// Admits the close of the ended database's masking mark: nobody misses an erase through it, or every living relative is
    /// flagged with the one that can never be published. `lost_mark` says that no mark is left to raise.
    ///
    /// "Nobody" is only said of a database that [`lineage::close_to_readers`] closed. While a retention hold still admits
    /// forks of it, the erase has to be published.
    ///
    /// Only the loss of the mark or of a part of the log is for good. Any refusal of the publication can pass, whatever its
    /// kind says about a retry by the caller, so over a whole log it only makes the disposal wait.
    pub(super) async fn admit_close(
        &self, marks: &MaskingMarks, log: &DatabaseLog, ended: LogEnded, order: &DropOrder<'_>,
        erased_through: Option<u64>, lost_mark: bool,
    ) -> Result<MarkCloseAdmission> {
        let (store, database) = (self.storage.store().as_ref(), ended.db());
        let rooted = StoredGenerations::read(store, self.storage.domain_name(), database).await?.newest_root();
        let rooted = owed_erase_step::ledger_floor(rooted);
        let mut facts = OwedFacts {
            readers: FamilyReaders::Unknown,
            masked: owed_erase_w34_step::masked_above(ended.kind() == EndKind::Dropped, ended.last_masking().0, rooted),
            published: false, opened_clear: false, impossible: false, recorded: false,
        };
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        let records = CollectionRecords::new(store);
        facts.readers = known(&relatives(store, &records, database).await?);
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        let refused = publication_refused(log, ended, order, lost_mark).await;
        facts.published = refused.is_none();
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }
        let owed = Unpublished { marks, log, ended, order, erased_through, lost_mark, rooted, refusal: refused.unwrap_or_default() };
        self.judge_unpublished(owed, facts).await
    }

    /// Judges the close where the owed erase was not published, by what still opens of the log above the newest root.
    async fn judge_unpublished(&self, owed: Unpublished<'_>, mut facts: OwedFacts) -> Result<MarkCloseAdmission> {
        let Unpublished { marks, log, ended, order, erased_through, lost_mark, rooted, refusal } = owed;
        let (store, database, end) = (self.storage.store().as_ref(), ended.db(), ended.end().0);
        let above_root = [(rooted + 1, end)];
        let history = match log.account_uncovered(ended, &above_root, Asked::Every, erased_through, order.destroyed).await? {
            Accounting::Whole(history) => history,
            Accounting::Undecided(segment) => return Err(self.keeps_open(database, UnreadWait::Segment(segment))),
        };
        // Another pass can have closed the mark and retired the keys. Then neither the refusal nor a lost range says anything
        // about the erase. The accounting is over here, so under a mark that is still open no disposal retired what it read.
        if matches!(marks.standing(store, ended).await?, MarkStanding::Closed(_)) {
            return Err(kept("Another disposal pass closed its masking mark meanwhile, and the next pass goes on from there"));
        }
        let lost = unreadable(&history);
        facts.opened_clear = lost.is_empty() && !history.owes_erase();
        facts.impossible = lost_mark || !lost.is_empty();
        self.record_or_keep(ended, (erased_through, rooted), lost, refusal, facts).await
    }

    /// Flags every living relative with an erase that can never be published, and admits the close if that settles it. Otherwise
    /// the disposal waits.
    async fn record_or_keep(
        &self, ended: LogEnded, (erased_through, rooted): (Option<u64>, u64), lost: Vec<UnreadableRange>, refusal: String,
        mut facts: OwedFacts,
    ) -> Result<MarkCloseAdmission> {
        let (store, database, end) = (self.storage.store().as_ref(), ended.db(), ended.end().0);
        let records = CollectionRecords::new(store);
        // The attempt can have taken long, and a fork taken meanwhile needs a flag too. So the family is read again, and once
        // more after the flags are stored.
        let mut family = relatives(store, &records, database).await?;
        facts.readers = known(&family);
        facts.recorded = flagged(store, database, end, &family).await?;
        if owed_verdict(database, &facts) == OwedVerdict::Record && let Relatives::Named(living) = &family {
            let incident = OwedErase {
                database, end, erased_through, last_masking: ended.last_masking().0, unreadable: lost, refusal: refusal.clone(),
                named: named_erases(&self.storage, database, owed_erase_w34_step::unnamed_above(erased_through, rooted)).await?,
                relatives: living.clone(),
            };
            // The alert goes first. A stored record closes the mark, so a pass that stops between the two repeats the alert.
            ErasureIncident::OwedErase { incident: incident.clone() }.raise(self.storage.incidents());
            incident.record(store).await?;
            family = relatives(store, &records, database).await?;
            facts.readers = known(&family);
            facts.recorded = flagged(store, database, end, &family).await?;
        }
        match owed_verdict(database, &facts) {
            OwedVerdict::Close(admission) => Ok(admission),
            OwedVerdict::Record | OwedVerdict::Wait => {
                let owed = UnreadWait::OwedErase { code: refusal };
                Err(self.keeps_open(database, owed_erase_w34_step::told_wait(facts.impossible, family.wait(), owed)))
            }
        }
    }
}

#[cfg(test)]
#[test]
fn an_owed_erase_is_recorded_without_its_names_only_if_they_are_lost_for_good() {
    let refused = |code| Err::<Option<u8>, _>(Anomaly::from_code(code, "refused"));
    for lost in [rtdb_blob::error::UNIT_UNREADABLE, rtdb_blob::error::CORRUPT_UNIT, rtdb_blob::error::MISSING_OBJECT] {
        assert_eq!(still_opens(refused(lost)).unwrap(), None);
    }
    // A stopped task, a key home that an operator can repair and a ledger object that a newer build reads are faults too.
    for passes in [
        rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::SEAL_UNAVAILABLE, rtdb_blob::error::TASK,
        rtdb_blob::error::KEY_HOME_DAMAGED, rtdb_blob::error::INVALID_INVENTORY, rtdb_blob::error::PERMISSION_DENIED,
    ] {
        assert_eq!(still_opens(refused(passes.clone())).unwrap_err().code, passes);
        assert!(!start_is_lost(&Anomaly::from_code(passes, "refused")));
    }
    assert!(start_is_lost(&Anomaly::from_code(rtdb_log::errors::REFUSED_FAULT, "the control record does not decode")));
    assert_eq!(still_opens(Ok(Some(5))).unwrap(), Some(5));
}

/// The versions of an imported database stand above its log positions, here by 100.
#[cfg(test)]
#[test]
fn a_mark_of_an_imported_database_excuses_no_erase_that_was_lost_after_it() {
    use crate::overlooked::took_an_erase;

    let line = Some(FrameCoordinates::aligned(100));
    assert_eq!(marked_at(line, Some(105)), Some(5));
    assert!(!took_an_erase(false, 5, marked_at(line, Some(105)), Some(3)), "the mark reached the last erase");
    assert!(took_an_erase(false, 7, marked_at(line, Some(105)), Some(3)), "an erase after the mark is lost");
    assert!(took_an_erase(false, 5, marked_at(None, Some(105)), Some(3)), "without a line the mark says nothing");
    assert_eq!(marked_at(line, None), None);
}
