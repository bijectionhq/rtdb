//! Names the lines of an erase's receipt whose evidence is not there.
//!
//! [`ErasureRecords::settlement`] decides alone whether an erase settled, and it stops at the first line that is open. This only
//! names all of them for a person, so it reads on. An erase that it finds nothing open of is still not settled by it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::{erase_ledger, purge_archive::GaveUp};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_typed::purge::{MemberDischarge, MissingLine};
use rtdb_value::{coord::{DatabaseId, Version}, error::Result, timestamp::Timestamp};

use super::{CommittedErase, ErasureRecords, MemberPurge, durable_settlement, lost_regions::LostRegions};
use crate::{progress::EraseProgressRecords, receipt::Owed};

fn line_of(owed: Owed) -> MissingLine {
    match owed {
        Owed::Unread => MissingLine::Undated,
        Owed::Rewrite { database } | Owed::StagingHeld { database } => MissingLine::Rewrite { database: DatabaseId(database) },
        Owed::Disposal { database } => MissingLine::Disposal { database: DatabaseId(database) },
        Owed::Shredding { .. } => MissingLine::Recovery,
    }
}

impl ErasureRecords<'_> {
    /// Every line of the receipt of `committed` that is open. Never empty: the caller asks it of an erase that did not settle.
    pub(crate) async fn missing_lines(&self, committed: &CommittedErase) -> Result<BTreeSet<MissingLine>> {
        let (position, entry) = (committed.basis.position(), committed.entry());
        let issuer = DatabaseId::from_uuid(self.issuer);
        let evidence = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?;
        let mut missing = BTreeSet::new();
        let by_unit = super::settlement_step::originates(entry.units.len(), entry.resolves.len());
        let family = if by_unit {
            match self.family_receipt(position, entry, &evidence).await? {
                Ok(receipt) => Some(receipt),
                Err(owed) => {
                    missing.insert(line_of(owed));
                    None
                }
            }
        } else {
            None
        };
        if entry.recovery_bucket.as_deref() != self.store.recovery_bucket() || !evidence.recovery_settled() {
            missing.insert(MissingLine::Recovery);
        }
        if !evidence.covered.contains_key(&self.issuer) { missing.insert(MissingLine::Files { database: issuer }); }
        missing.extend(evidence.owed_roots.keys().filter(|database| evidence.database_owes_a_root(**database))
            .map(|database| MissingLine::Root { database: DatabaseId::from_uuid(*database) }));
        if evidence.owes_search(self.issuer, position, entry) { missing.insert(MissingLine::Search { database: issuer }); }
        let (_, subjects) = erase_ledger::subjects(self.store, self.domain, self.issuer, position).await?;
        if !evidence.audited_under(&erase_ledger::family_mask_digest(self.issuer, &entry.units, &subjects)) {
            missing.insert(MissingLine::Audit);
        }
        let models = subjects.reach(&rtdb_index::generation::router_models_table()).unwrap_or_default();
        if evidence.retired_routers(*self.issuer.as_bytes(), Version(position), models.into_keys()).is_none() {
            missing.insert(MissingLine::Routers);
        }
        let settlement = durable_settlement(position, &evidence, family.as_ref().map(|(receipt, _)| receipt));
        missing.extend(evidence.rewrite_retired.iter().map(|database| DatabaseId(*database))
            .filter(|database| !matches!(settlement.members.get(database), Some(MemberDischarge::Disposed { .. })))
            .map(|database| MissingLine::Disposal { database }));
        let scope = entry.scope().into_iter().filter(|_| by_unit).map(DatabaseId::from_uuid);
        missing.extend(evidence.claimed_members().into_iter().map(DatabaseId).chain(scope)
            .filter(|database| *database != issuer && !settlement.members.contains_key(database))
            .map(|database| MissingLine::Rewrite { database }));
        let mut purge = MemberPurge::read(self, position, evidence).await?;
        for (at, evidence) in family.into_iter().flat_map(|(_, later)| later) {
            purge.include(MemberPurge::read(self, at, evidence).await?)?;
        }
        for (&database, log) in &purge.logs {
            let database = DatabaseId::from_uuid(database);
            if log.hold(database).is_some() { missing.insert(MissingLine::Log { database }); }
            if log.facts.images_retired.is_none() { missing.insert(MissingLine::Images { database }); }
        }
        if self.resolutions_settled(position, entry, &settlement).await?.is_none() { missing.insert(MissingLine::Resolutions); }
        missing.extend(LostRegions::read(self.store, self.issuer).await?.outstanding.iter()
            .map(|lost| MissingLine::LostRegion { region: lost.region().to_owned() }));
        if missing.is_empty() { missing.insert(MissingLine::Undated); }
        Ok(missing)
    }

    /// Publishes the receipt of `committed` where the erase settled, and answers whether one stands. The disposal of the issuer
    /// asks, so no invitation is armed: a pass that stops in between is repeated.
    pub(crate) async fn publish_settled(&self, committed: &CommittedErase) -> Result<bool> {
        use rtdb_typed::purge::ErasureState;
        if self.published(committed).await?.is_some() { return Ok(true); }
        let judged = self.debts(committed).await?;
        let state = match self.state(committed.basis, committed, |_| 0).await {
            Err(error) if error.code == crate::errors::ERASE_STAGING_HELD => return Ok(false),
            state => state?,
        };
        if !matches!(state, ErasureState::Purged { .. }) { return Ok(false); }
        let answered = self.archive_settled(committed.basis.position(), committed, judged, state, std::future::ready(Ok(()))).await?;
        Ok(matches!(answered, ErasureState::Purged { .. }))
    }

    /// Stores that the receipt of `committed` can not be made, with the lines that are `missing`, where the receipt is given up.
    /// `judged` is the count of [`Self::debts`] that was read before the lines. A status on another node can have published the
    /// receipt since, and a relative can have owed a root. Then nothing is stored. A store without marks keeps no last word.
    pub(crate) async fn record_unproven(
        &self, committed: &CommittedErase, missing: BTreeSet<MissingLine>, judged: u64,
    ) -> Result<Option<GaveUp>> {
        let (Some(marks), Some(archive)) = (self.marks, self.purge_archive()) else { return Ok(None) };
        let (basis, entry) = (committed.basis, committed.entry());
        match archive.give_up(self.issuer, basis.position(), judged).await? {
            GaveUp::GivenUp => {}
            stays @ (GaveUp::Published | GaveUp::OwedSince) => return Ok(Some(stays)),
        }
        marks.unproven().record(self.issuer, basis.position(), &rtdb_erase_ledger::unproven::UnprovenErase {
            erased: rtdb_value::coord::TimedCut { basis, system_time: entry.t_e },
            requested_at: entry.requested_at,
            target: rtdb_history::erasure_time::purge_target(entry.t_e).unwrap_or(entry.erase_by),
            erase_by: entry.erase_by,
            erase_ordinals: entry.erase_ordinals.clone(), held_losses: entry.held_losses.clone(), missing,
        }).await?;
        Ok(Some(GaveUp::GivenUp))
    }

    /// How many roots relatives owed to `committed`. Read it before [`Self::state`] and [`Self::missing_lines`].
    pub async fn debts(&self, committed: &CommittedErase) -> Result<u64> {
        match self.purge_archive() {
            Some(archive) => archive.debts(self.issuer, committed.basis.position()).await,
            None => Ok(0),
        }
    }

    /// Each relative that published a root after the last word on the erase at `position` and still can hold what the erase
    /// covers, with the time since when. It is settled once an audit judged the roots or the relative is gone. The progress goes
    /// only once no relative reads it.
    pub(super) async fn owed_since_the_last_word(&self, position: u64) -> Result<BTreeMap<DatabaseId, Timestamp>> {
        let Some(archive) = self.purge_archive() else { return Ok(BTreeMap::new()) };
        let late = archive.owed_late(self.issuer, position).await?;
        if late.is_empty() { return Ok(late); }
        let evidence = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?;
        let ledger = CollectionRecords::new(self.store);
        let mut open = BTreeMap::new();
        for (database, since) in late {
            if evidence.database_owes_a_root(database.uuid()) && ledger.disposal_settled(database.uuid()).await?.is_none() {
                open.insert(database, since);
            }
        }
        Ok(open)
    }

    /// Whether an earlier pass gave up the receipt of `committed` for good.
    pub(crate) async fn receipt_given_up(&self, committed: &CommittedErase) -> Result<bool> {
        match self.purge_archive() {
            Some(archive) => archive.given_up(self.issuer, committed.basis.position()).await,
            None => Ok(false),
        }
    }

    /// Whether the last word on the erase at `position` is stored.
    pub(crate) async fn has_last_word(&self, position: u64) -> Result<bool> { Ok(self.last_word(position).await?.is_some()) }
}
