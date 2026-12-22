//! What an ended log still owes its relatives, judged before its masking mark closes.
//!
//! A writer that stops between the commit of an erase and its mark leaves the erase owed. The next writer publishes it, but a
//! drop can end the log first. The disposal is then the last one that can: once the mark is closed, the erase reaches nobody.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::BoxFuture;
use rtdb_erase_ledger::{erase_ledger::{self, MaskingMarks}, masking_mark::MarkStanding};
use rtdb_lineage::lineage::owed_erase::{NamedErase, OwedErase};
use rtdb_log::{DatabaseLog, ended::{EndKind, LogEnded}, unread::{Accounting, Asked}};
use rtdb_reclaim::{FamilyReaders, MarkCloseAdmission, OwedFacts, OwedVerdict, owed_verdict};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, ordered_hex::hex_bytes};
use uuid::Uuid;

use super::{
    collection::{Reclamation, coverage::StoredGenerations, disposal_evidence::{UnreadWait, living_relatives, readers, unborn_fork, unreadable}},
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

/// Who else reads through a dropped database. `relatives` is `None` while nobody can name them all.
struct Family {
    relatives: Option<BTreeSet<Uuid>>,
    staging: bool,
}

impl Family {
    fn readers(&self) -> FamilyReaders { self.relatives.as_ref().map_or(FamilyReaders::Unknown, readers) }

    /// Whether the stored incident of `database` flags every relative.
    async fn flagged(&self, store: &UnitStore, database: Uuid, end: u64) -> Result<bool> {
        let Some(relatives) = &self.relatives else { return Ok(false) };
        Ok(OwedErase::of(store, database).await?.is_some_and(|record| record.covers(end, relatives)))
    }
}

impl Collector {
    async fn family(&self, reclamation: &Reclamation<'_>, database: Uuid) -> Result<Family> {
        let store = self.storage.store().as_ref();
        // The staging scan comes first: a fork that finishes its staging in between is then in the register.
        let mut staging = reclamation.fork_uploads_in_flight(database).await?;
        let records = CollectionRecords::new(store);
        let relatives = living_relatives(store, &records, database).await?;
        // A fork whose edge stands before its birth is registered needs the erase as well, and no flag can name it yet.
        if let Some(relatives) = &relatives { staging |= unborn_fork(store, &records, database, relatives).await?; }
        Ok(Family { relatives: relatives.filter(|_| !staging), staging })
    }

    /// The erases of `database` past `published` that the ledger describes. An entry is written before its mark rises, so an
    /// erase can be named here although the log that committed it is lost.
    async fn named_erases(&self, database: Uuid, published: u64) -> Result<Vec<NamedErase>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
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

    fn keeps_open(&self, database: Uuid, wait: UnreadWait) -> Anomaly {
        tracing::warn!(%database, %wait, "A dropped database's masking mark stays open");
        let refused = kept(&wait);
        ErasureIncident::DisposalWaits { database, wait }.raise(self.storage.incidents());
        refused
    }

    /// Admits the close of the ended database's masking mark: nobody misses an erase through it, or every living relative is
    /// flagged with the one that can never be published. `lost_mark` says that no mark is left to raise.
    ///
    /// Only the loss of the mark or of a part of the log is for good. Any refusal of the publication can pass, whatever its
    /// kind says about a retry by the caller, so over a whole log it only makes the disposal wait.
    pub(super) async fn admit_close(
        &self, reclamation: &Reclamation<'_>, marks: &MaskingMarks, log: &DatabaseLog, ended: LogEnded, order: &DropOrder<'_>,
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

        facts.readers = self.family(reclamation, database).await?.readers();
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
        let mut family = self.family(reclamation, database).await?;
        facts.readers = family.readers();
        facts.recorded = family.flagged(store, database, end).await?;
        if owed_verdict(database, &facts) == OwedVerdict::Record {
            let incident = OwedErase {
                database, end, erased_through, last_masking: ended.last_masking().0, unreadable: lost, refusal: refusal.clone(),
                named: self.named_erases(database, erased_through.unwrap_or(0).max(rooted)).await?,
                relatives: family.relatives.clone().unwrap_or_default(),
            };
            incident.record(store).await?;
            ErasureIncident::OwedErase { incident }.raise(self.storage.incidents());
            family = self.family(reclamation, database).await?;
            facts.readers = family.readers();
            facts.recorded = family.flagged(store, database, end).await?;
        }
        match owed_verdict(database, &facts) {
            OwedVerdict::Close(admission) => Ok(admission),
            OwedVerdict::Record | OwedVerdict::Wait => Err(self.keeps_open(database, match family.relatives {
                None if facts.impossible && family.staging => UnreadWait::ForkStaging,
                None if facts.impossible => UnreadWait::Family,
                _ => UnreadWait::OwedErase { code: refusal },
            })),
        }
    }
}
