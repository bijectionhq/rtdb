//! The members whose resolution the unit postings of an erase wait for.
//!
//! An entry of an erase by unit takes the posting of a row whole. A member below its issuer can hold other versions of the row
//! under that posting, and it names them only when it resolves the erase, however long it sleeps. A pass looks at the members
//! before it plans, and again right before it writes: one that was born, restored or woken in between counts as well.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::erase_ledger::Entry;
use rtdb_lineage::Birth;
use rtdb_unit_store::lineage;
use rtdb_domain::typed_tables::is_units;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{
    images::owes_no_resolution,
    plan::{ErasePlan, Member, in_subtree},
    taken_step::{Below, ResolutionReading, Standing, all_shown, may_take, needs_evidence, resolution_left, waits_for},
};
use crate::passes::collector::Collector;

/// The erases by unit whose rows an entry of `issuer` names, and which its members resolve each for itself.
pub(super) struct PostingWait<'a> {
    collector: &'a Collector,
    issuer: Uuid,
    /// The databases whose descendants the erase reaches, as the pass itself takes them ([`super::plan::family`]).
    family: &'a BTreeSet<Uuid>,
    erases: BTreeSet<(Uuid, u64)>,
}

impl<'a> PostingWait<'a> {
    /// The wait of the entry of `issuer` at `position`: for its own erase by unit, for one that it resolves, and for one of
    /// which it names a part. An erase of whole rows waits for nobody.
    pub(super) fn of(collector: &'a Collector, issuer: Uuid, family: &'a BTreeSet<Uuid>, position: u64, entry: &Entry) -> Self {
        let own = (!owes_no_resolution(entry)).then_some((issuer, position));
        let named = entry.resolves.iter().copied().chain(entry.part_of).map(|(database, at)| (Uuid::from_bytes(database), at));
        Self { collector, issuer, family, erases: own.into_iter().chain(named).collect() }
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
        let plan = ErasePlan::over(&self.collector.storage);
        let (replaced, attempts) = self.fork_edges(&plan).await?;
        let members = plan.members(self.issuer, &plan.scope(self.issuer).await?).await?;
        let mut standing = self.rooted(&members, &replaced).await?;
        self.unborn(&members, attempts, &mut standing)?;
        Ok(Self::waiters(standing))
    }

    async fn fork_edges(&self, plan: &ErasePlan<'_>) -> Result<(BTreeSet<Uuid>, Vec<(Uuid, String)>)> {
        let store = self.collector.storage.store().as_ref();
        let (mut replaced, mut attempts) = (BTreeSet::new(), Vec::new());
        for database in plan.scope(self.issuer).await? {
            let recorded = lineage::lineage(store, database).await?;
            Self::record_edges(database, recorded, &mut replaced, &mut attempts);
        }
        Ok((replaced, attempts))
    }

    fn record_edges(database: Uuid, recorded: lineage::Lineage, replaced: &mut BTreeSet<Uuid>, attempts: &mut Vec<(Uuid, String)>) {
        // The successor counts after its own disposal too, so a database that was lost before it is never waited for.
        replaced.extend(recorded.born_of.filter(|birth| birth.birth == Birth::DeclaredLoss).map(|birth| birth.database));
        attempts.extend(recorded.edges.into_iter().filter(|(_, edge)| !edge.loss).map(|(child, _)| (database, child)));
    }

    async fn rooted(&self, members: &[Member], replaced: &BTreeSet<Uuid>) -> Result<BTreeMap<Uuid, Below>> {
        let mut standing = BTreeMap::new();
        for member in members.iter().filter(|member| super::taken_step::posting_relative(member.database == self.issuer, in_subtree(self.family, member))) {
            standing.insert(member.database, self.rooted_member(member, replaced).await?);
        }
        Ok(standing)
    }

    async fn rooted_member(&self, member: &Member, replaced: &BTreeSet<Uuid>) -> Result<Below> {
        let ended = replaced.contains(&member.database) || self.collector.ended(member.database).await?;
        let unposted = !member.catalog.table_catalog().tables().keys().any(is_units);
        let resolved = needs_evidence(ended, unposted, member.owing) && self.shown(member).await?;
        Ok(Below::Rooted(Standing { ended, resolved, unposted }))
    }

    fn unborn(&self, members: &[Member], attempts: Vec<(Uuid, String)>, standing: &mut BTreeMap<Uuid, Below>) -> Result<()> {
        for (parent, child) in attempts {
            let child = Self::edge_child(&child)?;
            standing.extend(self.parent_restored(members, parent, child)?);
        }
        Ok(())
    }

    fn edge_child(child: &str) -> Result<Uuid> {
        Uuid::parse_str(child).map_err(|_| super::corrupt("A fork edge names no database"))
    }

    fn parent_restored(&self, members: &[Member], parent: Uuid, child: Uuid) -> Result<Option<(Uuid, Below)>> {
        let Some(parent) = self.fork_parent(members, parent, child) else { return Ok(None) };
        let parent_restored = self.collector.storage.open_head(&parent.catalog)?.is_some_and(|image| image.restore_links().next().is_some());
        Ok(Some((child, Below::Unborn { parent_restored })))
    }

    fn fork_parent<'m>(&self, members: &'m [Member], parent: Uuid, child: Uuid) -> Option<&'m Member> {
        if members.iter().any(|member| member.database == child) { return None; }
        members.iter().find(|member| member.database == parent && in_subtree(self.family, member))
    }

    fn waiters(standing: BTreeMap<Uuid, Below>) -> BTreeSet<Uuid> {
        if may_take(&standing.values().copied().collect::<Vec<_>>()) { return BTreeSet::new(); }
        standing.into_iter().filter(|(_, member)| waits_for(*member)).map(|(database, _)| database).collect()
    }

    /// Whether the newest root of `member` shows each of the erases resolved. An erase leaves the ledger only after every
    /// member's review of it ended, so a retired one is resolved.
    async fn shown(&self, member: &Member) -> Result<bool> {
        let remaining = if let Some(image) = self.collector.storage.open_head(&member.catalog)? {
            let mut left = self.erases.len();
            for &(issuer, position) in &self.erases {
                let reading = self.read_resolution(member.database, issuer, position, &image).await?;
                let Some(next) = resolution_left(left, reading) else { return Ok(false) };
                left = next;
            }
            Some(left)
        } else {
            None
        };
        Ok(all_shown(remaining))
    }

    async fn read_resolution(
        &self, database: Uuid, issuer: Uuid, position: u64, image: &rtdb_fold_persisted::history::DbHead,
    ) -> Result<ResolutionReading> {
        match self.collector.resolutions(database, issuer, position).await {
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => Ok(ResolutionReading::Retired),
            read => Ok(ResolutionReading::Current(read?.shown(image))),
        }
    }

    /// Refuses where the postings would have to wait after all, right before a pass that takes them writes.
    pub(super) async fn require_nobody(&self) -> Result<()> {
        let members = self.members().await?;
        if super::taken_step::clear_to_write(members.len()) { return Ok(()); }
        Err(Anomaly::from_code(rtdb_fold_persisted::errors::ERASE_MEMBER_UNRESOLVED,
            format!("{} databases below {} have not resolved its erase, so it leaves the unit postings: {:?}",
                members.len(), self.issuer, named(&members))))
    }
}

/// The members that a message names. A family can have thousands.
pub(super) fn named(members: &BTreeSet<Uuid>) -> Vec<Uuid> { members.iter().take(32).copied().collect() }
