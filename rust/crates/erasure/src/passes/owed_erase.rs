//! What an ended log still owes its relatives, judged before its masking mark closes.
//!
//! A writer that stops between the commit of an erase and its mark leaves the erase owed. The next writer publishes it, but a
//! drop can end the log first. The disposal is then the last one that can: once the mark is closed, the erase reaches nobody.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::future::BoxFuture;
use rtdb_erase_ledger::{erase_ledger::{self, MaskingMarks}, failed_read::FailedRead, masking_mark::{ClosedMark, MarkStanding}};
use rtdb_gc::{coverage::StoredGenerations, owed_erase_step, owed_erase_w34_step};
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_unit_store::birth_records;
use rtdb_unit_store::lineage::{self, fork_fence::ForkFence, unconfirmed_holds::UnconfirmedHolds, owed_erase::{self, NamedErase, OwedErase}, unread::{UnreadableProof, UnreadableRange}};
use rtdb_log::RtdbLog;
use rtdb_reclaim::{FamilyReaders, MarkCloseAdmission, OwedFacts, OwedVerdict, owed_verdict};
use rtdb_reclaim_ledger::collection::{CollectionRecords, ContinuedLoss, DisposalEnd};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::coord::Version;
use {rtdb_value::{error::{Anomaly, Result}, outcome::Turn}, rtdb_storage_encoding::ordered_hex::hex_bytes};
use uuid::Uuid;

use super::{
    collection::{disposal_evidence::{Relatives, UnreadWait, readers, relatives, uncertified::{self, Accounting, Asked}}},
    collector::{Collector, DropOrder}, erasure::ErasureIncident,
};

/// Replays an ended log and publishes the erase it still owes, as its next writer would have.
pub trait OwedErases: Send + Sync {
    /// `Ok` means that the log of `ended`, replayed to its end, owes no erase any more.
    fn publish<'a>(&'a self, log: &'a Arc<dyn RtdbLog>, ended: EndedDatabase) -> BoxFuture<'a, Result<()>>;
}

/// A caller that can open no database. An erase that is still owed keeps the disposal waiting for one that can.
pub struct NoPublisher;

impl OwedErases for NoPublisher {
    fn publish<'a>(&'a self, _: &'a Arc<dyn RtdbLog>, _: EndedDatabase) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(kept("This disposal cannot open the database to publish an erase it owes")) })
    }
}

fn kept(reason: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE, format!("The database is kept. {reason}"))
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
            report_ledger_failure(storage, database, position, &error);
            return Err(error);
        }
    };
    Ok(incident_entry(position, entry.as_ref(), named_rows(subjects.as_ref()), unread))
}

fn incident_entry(
    position: u64, entry: Option<&erase_ledger::Entry>, rows: BTreeMap<String, BTreeSet<String>>, unread: Option<String>,
) -> NamedErase {
    NamedErase {
        position,
        erase_ids: entry.iter().flat_map(|entry| &entry.erase_ordinals)
            .map(|&ordinal| hex_bytes(&rtdb_submit::submit::erasure_id(Version(position), ordinal))).collect(),
        rows, units: entry.iter().flat_map(|entry| &entry.units).map(|unit| hex_bytes(unit)).collect(), unread,
    }
}

fn report_ledger_failure(storage: &crate::ErasureStorage, database: Uuid, position: u64, error: &Anomaly) {
    // No retry of this build ends it, so an operator is told that the disposal waits for it.
    if error.code == rtdb_erase_ledger::errors::ERASE_LEDGER { raise_unread(storage, database, position, error); }
}

fn named_rows(subjects: Option<&rtdb_fold_core::erasure::ErasedSubjects>) -> BTreeMap<String, BTreeSet<String>> {
    let mut rows: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    if let Some(subjects) = subjects {
        let whole = subjects.tables.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        let exact = subjects.versions.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        for (table, iid) in whole.chain(exact) {
            rows.entry(format!("{}.{}", table.schema, table.table)).or_default().insert(hex_bytes(&iid.0));
        }
    }
    rows
}

fn raise_unread(storage: &crate::ErasureStorage, database: Uuid, position: u64, error: &Anomaly) {
    ErasureIncident::LedgerShort {
        issuer: database, code: error.code.name.to_owned(),
        refusal: format!("The entry at {position} cannot be read. {}", error.message.clone().unwrap_or_default()),
    }.raise(storage.incidents());
}

/// Whether no later read of a ledger entry can end otherwise.
fn lost_for_good(error: &Anomaly) -> bool { FailedRead::of(error).is_final() }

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
    Ok(owed_erase_step::flagged_family(owed_erase::of(store, database).await?.map(|record| owed_erase::covers(&record, end, relatives))))
}

fn known(relatives: &Relatives) -> FamilyReaders {
    match relatives {
        Relatives::Named(relatives) => readers(relatives),
        Relatives::Open | Relatives::UnderWay | Relatives::Unlisted => FamilyReaders::Unknown,
    }
}

/// Puts on record what a declared loss may have taken from the relatives of the lost database: the erases that its ledger
/// still describes and its mark never covered, and everything past the point that survived, which nobody can name.
/// Every living relative is flagged, a fork that is older than the loss as well as the successor. Answers false while
/// somebody may still be born of the lost database.
///
/// The record is stored for every loss, because nobody can say what stood past the surviving point. The alert is raised only
/// where an erase is known to be lost: the ledger names one above the mark. The proof of the loss tells of no record past its cut.
pub(super) async fn record_lost_erases(storage: &crate::ErasureStorage, lost: ContinuedLoss) -> Result<bool> {
    let (store, database) = (storage.store().as_ref(), lost.database());
    lineage::close_to_readers(store, database).await?;
    let relatives = match relatives(store, &CollectionRecords::new(store), database).await? {
        Relatives::Named(relatives) => relatives,
        unknown => {
            report_missing_readers(storage, database, unknown);
            return Ok(false);
        }
    };
    let marks = storage.masking_marks().ok_or_else(|| kept(UnreadWait::MaskingMark))?;
    let erased_through = marks.read(database).await?.erase;
    let incident = OwedErase {
        database, end: lost.end().0, erased_through, last_masking: lost.end().0,
        unreadable: vec![UnreadableRange {
            from: owed_erase_step::first_lost(Some(lost.end().0)), through: u64::MAX,
            proof: UnreadableProof::DeclaredLost { successor: lost.successor() },
        }],
        named: named_erases(storage, database, owed_erase_step::ledger_floor(erased_through)).await?,
        refusal: "declared-loss".into(), relatives,
    };
    persist_loss(storage, incident).await
}

fn report_missing_readers(storage: &crate::ErasureStorage, database: Uuid, unknown: Relatives) {
    let wait = unknown.wait().unwrap_or(UnreadWait::Family);
    tracing::warn!(%database, %wait, "A lost database is not released, because its readers are not all known");
    ErasureIncident::DisposalWaits { database, wait }.raise(storage.incidents());
}

async fn persist_loss(storage: &crate::ErasureStorage, incident: OwedErase) -> Result<bool> {
    let (store, database) = (storage.store().as_ref(), incident.database);
    let same = owed_erase::of(store, database).await?.map(|stored| stored == incident);
    if owed_erase_step::already_recorded(same) { return Ok(true); }
    // The alert goes first. A stored record ends this review, so a pass that stops between the two repeats the alert.
    if owed_erase_step::named_loss(incident.named.len()) {
        ErasureIncident::OwedErase { incident: incident.clone() }.raise(storage.incidents());
    } else {
        tracing::info!(%database, relatives = ?incident.relatives, "A declared loss is recorded on the relatives, and no erase is known to be lost");
    }
    owed_erase::record(store, &incident).await?;
    Ok(true)
}

/// Takes the instances of the dropped database, whose mark is `closed`, out of the fence slot of `family`, and tells an operator
/// of the retention holds among them that wait for a decision, or that the record of them failed.
pub(super) async fn settle_slot(storage: &crate::ErasureStorage, database: Uuid, closed: &ClosedMark, family: Uuid) -> Result<()> {
    let wait = match closed.settle_instances(storage.store().as_ref(), family).await {
        Ok(record) => {
            report_waiting_holds(storage, database, record.waiting());
            return Ok(());
        }
        Err(error) if error.fate().turn() == Turn::Stop => UnreadWait::UnconfirmedHoldsUnread { code: error.code.name.to_owned() },
        Err(error) => return Err(error),
    };
    ErasureIncident::DisposalWaits { database, wait }.raise(storage.incidents());
    Ok(())
}

fn report_waiting_holds(storage: &crate::ErasureStorage, database: Uuid, (holds, units): (usize, usize)) {
    if owed_erase_step::holds_pending(holds) {
        let wait = UnreadWait::UnconfirmedHolds { holds, units };
        ErasureIncident::DisposalWaits { database, wait }.raise(storage.incidents());
    }
}

/// Tells an operator of an instance that a database without its masking mark still has in the fence slot of its family.
async fn tell_standing_instance(storage: &crate::ErasureStorage, database: Uuid, born: bool) -> Result<()> {
    let store = storage.store().as_ref();
    if born && ForkFence::stands(store, birth_records::lineage_of(store, database).await?, database).await? {
        ErasureIncident::DisposalWaits { database, wait: UnreadWait::HoldInstance }.raise(storage.incidents());
    }
    Ok(())
}

/// Frees what a lost database left in the fence slot of its family. Each instance gates the writes of its descendants, its
/// successor among them. So this does not wait for a root of the successor. The instance of a hold leaves the slot too, but its
/// units stay gated from the record of the lost database until the cut of the loss names it
/// ([`CollectionRecords::release_lost_pins`]).
///
/// The End in `lost` comes first. Then every living relative is flagged with what the lost database never published. Then it is
/// stored that a commit above the end can have been answered, so somebody may have been told of a hold: the proof of a loss
/// never says that nothing was acknowledged past its cut. Then the masking mark is closed, and only then the instances go. Each step is stored, so a pass that stops is taken up by the next.
/// The settlement closes the slot for the lost database, so a delayed writer of it adds nothing later. While a fork is under
/// way nobody can be flagged for certain, and the slot stays. So it does without a mark: then its descendants cannot read the
/// ledger either.
pub(super) async fn settle_lost_issuer(storage: &crate::ErasureStorage, lost: ContinuedLoss) -> Result<()> {
    let (store, database) = (storage.store().as_ref(), lost.database());
    let records = CollectionRecords::new(store);
    let born = birth_records::has_birth(store, database).await?;
    // Its disposal closed the mark before it forgot the family.
    if !born && records.disposal_started(database).await? { return Ok(()); }
    let Some(closed) = close_lost_mark(storage, lost, born).await? else { return Ok(()) };
    // Without its birth record nobody can name the slot of its family, which the disposal tells. The mark is closed all the same.
    if !born { return Ok(()); }
    settle_lost_instances(store, database, closed).await
}

async fn close_lost_mark(storage: &crate::ErasureStorage, lost: ContinuedLoss, born: bool) -> Result<Option<ClosedMark>> {
    let (store, database) = (storage.store().as_ref(), lost.database());
    let marks = storage.masking_marks().ok_or_else(|| kept(UnreadWait::MaskingMark))?;
    let closed = match storage.told_of_ledger(database, marks.standing(store, lost).await)? {
        MarkStanding::Closed(closed) => closed,
        MarkStanding::Open(_) => {
            if !record_lost_erases(storage, lost).await? { return Ok(None); }
            UnconfirmedHolds::open(store, database, true).await?;
            marks.close(store, lost).await?
        }
        MarkStanding::Lost => {
            // Its holds have a record too. Otherwise a loss that left none looks like one whose record was lost.
            UnconfirmedHolds::open(store, database, true).await?;
            tell_standing_instance(storage, database, born).await?;
            return Ok(None);
        }
    };
    Ok(Some(closed))
}

async fn settle_lost_instances(store: &UnitStore, database: Uuid, closed: ClosedMark) -> Result<()> {
    // A record that failed keeps the instances in the slot. The release of the lost pins writes it anew, and a later pass goes on.
    match closed.settle_instances(store, birth_records::lineage_of(store, database).await?).await {
        Ok(_) => Ok(()),
        Err(error) if error.fate().turn() == Turn::Stop => {
            tracing::warn!(%database, code = error.code.name, "The record of the pins that a lost database left failed, so its cut can not name them all");
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Refuses to admit the disposal of the ended `database` while its masking mark is open, and tells an operator. A publisher that
/// was delayed since before the end could still raise an open mark, over an erase that the disposal never judged. Each end closes
/// the mark on its way here, so this meets only one that forgot to. A lost mark cannot be closed, and its end flagged the
/// relatives. A database that was never born has none.
pub(super) async fn require_ended_mark(
    storage: &crate::ErasureStorage, database: Uuid, ending: DisposalEnd,
) -> Result<()> {
    match ending {
        DisposalEnd::Unborn => return Ok(()),
        DisposalEnd::Dropped { .. } | DisposalEnd::UnsealedFork { .. } | DisposalEnd::DeclaredLoss => {}
    }
    if let Some(marks) = storage.masking_marks() && !marks.is_left_open(storage.store().as_ref(), database).await? { return Ok(()); }
    ErasureIncident::DisposalWaits { database, wait: UnreadWait::MaskingMark }.raise(storage.incidents());
    Err(kept(UnreadWait::MaskingMark))
}

/// The code of the refusal to publish the erase that the log may owe, or `None` once it owes none. A lost mark leaves nothing to raise.
async fn publication_refused(log: &Arc<dyn RtdbLog>, ended: EndedDatabase, order: &DropOrder<'_>, lost_mark: bool) -> Option<String> {
    let database = ended.database();
    if lost_mark {
        Some(rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name.to_string())
    } else {
        order.owed.publish(log, ended).await.err().map(|error| {
            tracing::warn!(%database, code = error.code.name, "The erase that a dropped database may owe was not published");
            error.code.name.to_string()
        })
    }
}

/// The last position of the log. A database that was never born has none.
fn end_of(ended: EndedDatabase) -> u64 {
    match ended.ending() {
        DisposalEnd::Dropped { end } | DisposalEnd::UnsealedFork { end } => end,
        DisposalEnd::Unborn | DisposalEnd::DeclaredLoss => 0,
    }
}

/// What the judgement of a close goes on from once the publication was refused.
struct Unpublished<'a> {
    marks: &'a MaskingMarks,
    ended: EndedDatabase,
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
        &self, marks: &MaskingMarks, ended: EndedDatabase, order: &DropOrder<'_>,
        erased_through: Option<u64>, lost_mark: bool,
    ) -> Result<MarkCloseAdmission> {
        let (store, database) = (self.storage.store().as_ref(), ended.database());
        let rooted = self.rooted_floor(database).await?;
        let mut facts = OwedFacts {
            readers: FamilyReaders::Unknown,
            masked: owed_erase_w34_step::masked_above(matches!(ended.ending(), DisposalEnd::Dropped { .. }), ended.last_masking().0, rooted),
            published: false, opened_clear: false, impossible: false, recorded: false,
        };
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        let records = CollectionRecords::new(store);
        facts.readers = known(&relatives(store, &records, database).await?);
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        self.try_publish(marks, ended, order, (erased_through, rooted), lost_mark, facts).await
    }

    async fn try_publish(
        &self, marks: &MaskingMarks, ended: EndedDatabase, order: &DropOrder<'_>,
        (erased_through, rooted): (Option<u64>, u64), lost_mark: bool, mut facts: OwedFacts,
    ) -> Result<MarkCloseAdmission> {
        let database = ended.database();
        let refused = publication_refused(&self.time, ended, order, lost_mark).await;
        facts.published = refused.is_none();
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }
        let owed = Unpublished { marks, ended, erased_through, lost_mark, rooted, refusal: refused.unwrap_or_default() };
        self.judge_unpublished(owed, facts).await
    }

    async fn rooted_floor(&self, database: Uuid) -> Result<u64> {
        let store = self.storage.store().as_ref();
        let rooted = super::collection::newest_rooted(store, database).await?;
        let generations = StoredGenerations::read(store, self.storage.domain_name(), database, self.time.as_ref(), rooted).await?;
        Ok(owed_erase_step::ledger_floor(generations.newest_root()))
    }

    /// Judges the close where the owed erase was not published, by what still opens of the log above the newest root.
    async fn judge_unpublished(&self, owed: Unpublished<'_>, mut facts: OwedFacts) -> Result<MarkCloseAdmission> {
        let Unpublished { marks, ended, erased_through, lost_mark, rooted, refusal } = owed;
        let (store, database, end) = (self.storage.store().as_ref(), ended.database(), end_of(ended));
        let above_root = [(rooted + 1, end)];
        let history = match uncertified::account(self.time.as_ref(), ended, end, &above_root, Asked::Every, erased_through).await? {
            Accounting::Whole(history) => history,
            Accounting::Undecided(records) => return Err(self.keeps_open(database, UnreadWait::Records(records))),
        };
        // Another pass can have closed the mark and retired the keys. Then neither the refusal nor a lost range says anything
        // about the erase. The accounting is over here, so under a mark that is still open no disposal retired what it read.
        if matches!(marks.standing(store, ended).await?, MarkStanding::Closed(_)) {
            return Err(kept("Another disposal pass closed its masking mark meanwhile, and the next pass goes on from there"));
        }
        let lost = history.unreadable;
        (facts.opened_clear, facts.impossible) =
            super::collector::collector_w50_step::publication_facts(lost_mark, lost.len(), history.owes_erase);
        self.record_or_keep(ended, (erased_through, rooted), lost, refusal, facts).await
    }

    /// Flags every living relative with an erase that can never be published, and admits the close if that settles it. Otherwise
    /// the disposal waits.
    async fn record_or_keep(
        &self, ended: EndedDatabase, (erased_through, rooted): (Option<u64>, u64), lost: Vec<UnreadableRange>, refusal: String,
        mut facts: OwedFacts,
    ) -> Result<MarkCloseAdmission> {
        let (store, database, end) = (self.storage.store().as_ref(), ended.database(), end_of(ended));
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
            owed_erase::record(store, &incident).await?;
            family = relatives(store, &records, database).await?;
            facts.readers = known(&family);
            facts.recorded = flagged(store, database, end, &family).await?;
        }
        self.finish_recording(database, facts, family, refusal)
    }

    fn finish_recording(&self, database: Uuid, facts: OwedFacts, family: Relatives, refusal: String) -> Result<MarkCloseAdmission> {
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
    for lost in [rtdb_unit_contract::error::UNIT_UNREADABLE, rtdb_unit_contract::error::CORRUPT_UNIT, rtdb_unit_contract::error::MISSING_OBJECT] {
        assert_eq!(still_opens(refused(lost)).unwrap(), None);
    }
    // A stopped task, a key home that an operator can repair and a ledger object that a newer build reads are faults too.
    for passes in [
        rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::SEAL_UNAVAILABLE, rtdb_unit_contract::error::TASK,
        rtdb_unit_contract::error::KEY_HOME_DAMAGED, rtdb_unit_contract::error::INVALID_INVENTORY, rtdb_unit_contract::error::PERMISSION_DENIED,
    ] {
        assert_eq!(still_opens(refused(passes.clone())).unwrap_err().code, passes);
    }
    assert_eq!(still_opens(Ok(Some(5))).unwrap(), Some(5));
}
