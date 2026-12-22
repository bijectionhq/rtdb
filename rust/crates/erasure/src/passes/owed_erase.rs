//! What an ended log still owes its relatives, judged before its masking mark closes.
//!
//! A writer that stops between the commit of an erase and its mark leaves the erase owed. The next writer publishes it, but a
//! drop can end the log first. The disposal is then the last one that can: once the mark is closed, the erase reaches nobody.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::BoxFuture;
use rtdb_erase_ledger::{erase_ledger::{self, MaskingMarks}, masking_mark::MarkStanding};
use rtdb_lineage::lineage::{self, owed_erase::{NamedErase, OwedErase}, unread::{UnreadableProof, UnreadableRange}};
use rtdb_log::{DatabaseLog, ended::{EndKind, LogEnded}, lost_end::LostEnd, unread::{Accounting, Asked}};
use rtdb_reclaim::{FamilyReaders, MarkCloseAdmission, OwedFacts, OwedVerdict, owed_verdict};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, ordered_hex::hex_bytes};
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
    Anomaly::from_code(crate::errors::UNCERTIFIED_COVERAGE, format!("The database's masking mark stays open. {reason}"))
}

/// The erases of `database` past `published` that the ledger describes. An entry is written before its mark rises, so an
/// erase can be named here although the log that committed it is lost.
async fn named_erases(storage: &crate::ErasureStorage, database: Uuid, published: u64) -> Result<Vec<NamedErase>> {
    let (store, domain) = (storage.store().as_ref(), storage.domain_name());
    let mut named = Vec::new();
    for position in erase_ledger::listed(store, domain, database).await?.into_iter().filter(|&position| position > published) {
        let (entry, subjects) = erase_ledger::subjects(store, domain, database, position).await?;
        let mut rows: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let whole = subjects.tables.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        let exact = subjects.versions.iter().flat_map(|(table, iids)| iids.keys().map(move |iid| (table, iid)));
        for (table, iid) in whole.chain(exact) {
            rows.entry(format!("{}.{}", table.schema, table.table)).or_default().insert(hex_bytes(&iid.0));
        }
        named.push(NamedErase {
            position,
            erase_ids: entry.erase_ordinals.iter()
                .map(|&ordinal| hex_bytes(&rtdb_typed::submit::erasure_id(Version(position), ordinal))).collect(),
            rows, units: entry.units.iter().map(|unit| hex_bytes(unit)).collect(),
        });
    }
    Ok(named)
}

/// Whether the stored incident of `database` flags every relative.
async fn flagged(store: &UnitStore, database: Uuid, end: u64, relatives: &Relatives) -> Result<bool> {
    let Relatives::Named(relatives) = relatives else { return Ok(false) };
    Ok(OwedErase::of(store, database).await?.is_some_and(|record| record.covers(end, relatives)))
}

fn known(relatives: &Relatives) -> FamilyReaders {
    match relatives {
        Relatives::Named(relatives) => readers(relatives),
        Relatives::Open | Relatives::UnderWay | Relatives::Abroad => FamilyReaders::Unknown,
    }
}

/// Puts on record what a declared loss may have taken from the relatives of the lost database: the erases that its ledger
/// still describes and its mark never covered, and everything past the point that survived, which nobody can name.
/// Every living relative is flagged, a fork that is older than the loss as well as the successor. Answers false while
/// somebody may still be born of the lost database.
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
    let incident = OwedErase {
        database, end: lost.end(), erased_through, last_masking: lost.last_masking(),
        unreadable: vec![UnreadableRange {
            from: lost.durable().map_or(0, |durable| durable.saturating_add(1)), through: u64::MAX,
            proof: UnreadableProof::DeclaredLost { successor: lost.successor() },
        }],
        named: named_erases(storage, database, erased_through.unwrap_or(0)).await?,
        refusal: "declared-loss".into(), relatives,
    };
    if OwedErase::of(store, database).await?.is_some_and(|stored| stored == incident) { return Ok(true); }
    incident.record(store).await?;
    ErasureIncident::OwedErase { incident }.raise(storage.incidents());
    Ok(true)
}

impl Collector {
    pub(super) fn keeps_open(&self, database: Uuid, wait: UnreadWait) -> Anomaly {
        tracing::warn!(%database, %wait, "A dropped database's masking mark stays open");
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
        let (store, database, end) = (self.storage.store().as_ref(), ended.db(), ended.end().0);
        let rooted = StoredGenerations::read(store, self.storage.domain_name(), database).await?.newest_root().unwrap_or(0);
        let mut facts = OwedFacts {
            readers: FamilyReaders::Unknown,
            masked: ended.kind() == EndKind::Dropped && ended.last_masking().0 > rooted,
            published: false, opened_clear: false, impossible: false, recorded: false,
        };
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        let records = CollectionRecords::new(store);
        facts.readers = known(&relatives(store, &records, database).await?);
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }

        let refused = if lost_mark {
            Some(rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name.to_string())
        } else {
            order.owed.publish(log, ended).await.err().map(|error| {
                tracing::warn!(%database, code = %error.code.name, "The erase that a dropped database may owe was not published");
                error.code.name.to_string()
            })
        };
        facts.published = refused.is_none();
        if let OwedVerdict::Close(admission) = owed_verdict(database, &facts) { return Ok(admission); }
        let refusal = refused.unwrap_or_default();
        let above_root = [(rooted + 1, end)];
        let history = match log.account_uncovered(ended, &above_root, Asked::Every, erased_through, order.destroyed).await? {
            Accounting::Whole(history) => history,
            Accounting::Undecided(segment) => return Err(self.keeps_open(database, UnreadWait::Segment(segment))),
        };
        // Another pass can have closed the mark and retired the keys. Then neither the refusal nor a lost range says anything
        // about the erase. The accounting is over here, so under a mark that is still open no disposal retired what it read.
        if matches!(marks.standing(store, ended).await?, MarkStanding::Closed(_)) {
            return Err(kept("Another disposal pass closed it meanwhile, and the next pass goes on from there"));
        }
        let lost = unreadable(&history);
        facts.opened_clear = lost.is_empty() && !history.owes_erase();
        facts.impossible = lost_mark || !lost.is_empty();
        // The attempt can have taken long, and a fork taken meanwhile needs a flag too. So the family is read again, and once
        // more after the flags are stored.
        let mut family = relatives(store, &records, database).await?;
        facts.readers = known(&family);
        facts.recorded = flagged(store, database, end, &family).await?;
        if owed_verdict(database, &facts) == OwedVerdict::Record && let Relatives::Named(living) = &family {
            let incident = OwedErase {
                database, end, erased_through, last_masking: ended.last_masking().0, unreadable: lost, refusal: refusal.clone(),
                named: named_erases(&self.storage, database, erased_through.unwrap_or(0).max(rooted)).await?,
                relatives: living.clone(),
            };
            incident.record(store).await?;
            ErasureIncident::OwedErase { incident }.raise(self.storage.incidents());
            family = relatives(store, &records, database).await?;
            facts.readers = known(&family);
            facts.recorded = flagged(store, database, end, &family).await?;
        }
        match owed_verdict(database, &facts) {
            OwedVerdict::Close(admission) => Ok(admission),
            OwedVerdict::Record | OwedVerdict::Wait => Err(self.keeps_open(database, match family.wait() {
                Some(wait) if facts.impossible => wait,
                _ => UnreadWait::OwedErase { code: refusal },
            })),
        }
    }
}
