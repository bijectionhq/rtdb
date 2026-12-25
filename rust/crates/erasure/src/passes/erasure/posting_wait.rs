//! The members whose resolution the unit postings of an erase wait for.
//!
//! An entry of an erase by unit takes the posting of a row whole. A member below its issuer can hold other versions of the row
//! under that posting, and it names them only when it resolves the erase, however long it sleeps. A pass looks at the members
//! before it plans, and again right before it writes: one that was born, restored or woken in between counts as well.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::erase_ledger::Entry;
use rtdb_lineage::lineage::{self, Birth};
use rtdb_typed::seek::is_units;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{plan::{ErasePlan, Member, family, in_subtree}, taken_step::{Below, Standing, may_take, waits_for}};
use crate::passes::collector::Collector;

/// The erases by unit whose rows an entry of `issuer` names, and which its members resolve each for itself.
pub(super) struct PostingWait<'a> {
    collector: &'a Collector,
    issuer: Uuid,
    erases: BTreeSet<(Uuid, u64)>,
}

impl<'a> PostingWait<'a> {
    /// The wait of the entry of `issuer` at `position`: for its own erase by unit, for one that it resolves, and for one of
    /// which it names a part. An erase of whole rows waits for nobody.
    pub(super) fn of(collector: &'a Collector, issuer: Uuid, position: u64, entry: &Entry) -> Self {
        let own = (!entry.units.is_empty() && entry.resolves.is_empty()).then_some((issuer, position));
        let named = entry.resolves.iter().copied().chain(entry.part_of).map(|(database, at)| (Uuid::from_bytes(database), at));
        Self { collector, issuer, erases: own.into_iter().chain(named).collect() }
    }

    /// The living members below the issuer whose newest root does not show one of the erases resolved, as they stand now, and the
    /// forks under way that can still show a version which nobody named. None where the postings may go.
    ///
    /// The edges are read before the members. An edge goes only after its child is linked, so an attempt that opened its edge
    /// before is seen here as the one or the other. One that opens its edge later judges its parent again behind it, and is
    /// refused at a cut that a restore took back (`Seats::require_fork_parent`). Any other cut shows only versions that an entry
    /// of the parent names, and a fork resolves the erase before it writes a version of its own.
    pub(super) async fn members(&self) -> Result<BTreeSet<Uuid>> {
        if self.erases.is_empty() { return Ok(BTreeSet::new()); }
        let store = self.collector.storage.store().as_ref();
        let plan = ErasePlan::over(&self.collector.storage);
        let (mut replaced, mut attempts) = (BTreeSet::new(), Vec::new());
        for database in plan.scope(self.issuer).await? {
            let recorded = lineage::lineage(store, database).await?;
            // The successor counts after its own disposal too, so a database that was lost before it is never waited for.
            replaced.extend(recorded.born_of.filter(|birth| birth.birth == Birth::DeclaredLoss).map(|birth| birth.database));
            attempts.extend(recorded.edges.into_iter().filter(|(_, edge)| !edge.loss).map(|(child, _)| (database, child)));
        }
        let members = plan.members(self.issuer, &plan.scope(self.issuer).await?).await?;
        let family = match members.iter().find(|member| member.database == self.issuer) {
            Some(own) => family(self.issuer, &own.losses(store).await?),
            None => BTreeSet::from([self.issuer]),
        };
        let mut standing = BTreeMap::new();
        for member in members.iter().filter(|member| member.database != self.issuer && in_subtree(&family, member)) {
            let ended = replaced.contains(&member.database) || self.collector.ended(member.database).await?;
            let unposted = !member.catalog.table_catalog().tables().keys().any(is_units);
            let resolved = !ended && !unposted && self.resolved(member).await?;
            standing.insert(member.database, Below::Rooted(Standing { ended, resolved, unposted }));
        }
        for (parent, child) in attempts {
            let child = Uuid::parse_str(&child).map_err(|_| super::corrupt("A fork edge names no database"))?;
            if members.iter().any(|member| member.database == child) { continue; }
            let Some(parent) = members.iter().find(|member| member.database == parent && in_subtree(&family, member)) else { continue };
            let parent_restored = self.collector.storage.open_head(&parent.catalog)?.is_some_and(|image| image.restore_links().next().is_some());
            standing.insert(child, Below::Unborn { parent_restored });
        }
        if may_take(&standing.values().copied().collect::<Vec<_>>()) { return Ok(BTreeSet::new()); }
        Ok(standing.into_iter().filter(|(_, member)| waits_for(*member)).map(|(database, _)| database).collect())
    }

    /// Whether the newest root of `member` shows each of the erases resolved. An erase leaves the ledger only after every
    /// member's review of it ended, so a retired one is resolved.
    async fn resolved(&self, member: &Member) -> Result<bool> {
        if member.owing { return Ok(false); }
        let Some(image) = self.collector.storage.open_head(&member.catalog)? else { return Ok(false) };
        for &(issuer, position) in &self.erases {
            let resolutions = match self.collector.resolutions(member.database, issuer, position).await {
                Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => continue,
                read => read?,
            };
            if !resolutions.shown(&image) { return Ok(false); }
        }
        Ok(true)
    }

    /// Refuses where the postings would have to wait after all, right before a pass that takes them writes.
    pub(super) async fn require_nobody(&self) -> Result<()> {
        let members = self.members().await?;
        if members.is_empty() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::ERASE_MEMBER_UNRESOLVED,
            format!("{} databases below {} have not resolved its erase, so it leaves the unit postings: {:?}",
                members.len(), self.issuer, named(&members))))
    }
}

/// The members that a message names. A family can have thousands.
pub(super) fn named(members: &BTreeSet<Uuid>) -> Vec<Uuid> { members.iter().take(32).copied().collect() }
