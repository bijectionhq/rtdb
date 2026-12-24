//! Names the lines of an erase's receipt whose evidence is not there.
//!
//! [`ErasureRecords::settlement`] decides alone whether an erase settled, and it stops at the first line that is open. This only
//! names all of them for a person, so it reads on. An erase that it finds nothing open of is still not settled by it.

use std::collections::BTreeSet;

use rtdb_erase_ledger::erase_ledger;
use rtdb_typed::purge::{MemberDischarge, MissingLine};
use rtdb_value::{coord::{DatabaseId, Version}, error::Result};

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
        let by_unit = !entry.units.is_empty() && entry.resolves.is_empty();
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
        let state = match self.state(committed.basis, committed, |_| 0).await {
            Err(error) if error.code == crate::errors::ERASE_STAGING_HELD => return Ok(false),
            state => state?,
        };
        if !matches!(state, ErasureState::Purged { .. }) { return Ok(false); }
        let answered = self.archive_settled(committed.basis.position(), committed, state, std::future::ready(Ok(()))).await?;
        Ok(matches!(answered, ErasureState::Purged { .. }))
    }

    /// Stores that the receipt of `committed` can not be made, with the lines that are `missing`, and answers whether it did. A
    /// status on another node can have published the receipt since the lines were read. Then the erase is proved.
    pub(crate) async fn record_unproven(&self, committed: &CommittedErase, missing: BTreeSet<MissingLine>) -> Result<bool> {
        let (Some(marks), Some(archive)) = (self.marks, self.purge_archive()) else { return Ok(false) };
        let (basis, entry) = (committed.basis, committed.entry());
        if !archive.give_up(self.issuer, basis.position()).await? { return Ok(false); }
        marks.unproven().record(self.issuer, basis.position(), &rtdb_erase_ledger::unproven::UnprovenErase {
            erased: rtdb_value::coord::TimedCut { basis, system_time: entry.t_e },
            requested_at: entry.requested_at,
            target: rtdb_history::erasure_time::purge_target(entry.t_e).unwrap_or(entry.erase_by),
            erase_by: entry.erase_by,
            erase_ordinals: entry.erase_ordinals.clone(), held_losses: entry.held_losses.clone(), missing,
        }).await?;
        Ok(true)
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
