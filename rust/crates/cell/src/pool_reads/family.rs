//! Family intake, authoritative pool routing, and no-wake member reads.

use std::collections::BTreeSet;

use bincode::Options;
use logkeeper_contract::Head;
use rtdb_database::serving::FamilySubjectHistory;
use rtdb_log::{DatabaseLog, FreshCut, FreshProbe, log_error};
use rtdb_lineage::lineage;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use {rtdb_value::error::{Code, Kind, UnsupportedKind}, rtdb_domain::scope::ProtectedRowUnreadable};
use serde::{Deserialize, Serialize};

use rtdb_cell_records::{records::DatabaseBinding, standing::Standing};
use super::*;
use super::family_step::{
    Climb, Evidence, Met, Passes, Prefix, ReadBy, Rest, Rise, Rung, Takes, member_gate, passes, read_by, resumes_roster, takes,
};
use crate::cut_views::{CutView, HeadSelector};
use family_w34_step::{Asked, asks_for, climb_breaks, is_overfull};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_w34_step;

const CROSS_POOL: Code = Code::new(
    "typed.family-subject-scan.cross-pool",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

pub enum FamilyMember {
    Hot,
    /// A parked or ended member, read through one cut view held for the scan's page.
    Dormant(CutView),
}

/// Passive progress collecting a fixed roster before opening member cuts.
#[derive(Serialize, Deserialize)]
pub struct FamilyRoster {
    root: DatabaseId,
    ancestors: BTreeSet<DatabaseId>,
    ancestor: Option<DatabaseId>,
    pending: BTreeSet<DatabaseId>,
    members: BTreeSet<DatabaseId>,
    active: Option<(DatabaseId, lineage::FamilyEdges)>,
}

impl FamilyRoster {
    pub fn new(root: DatabaseId) -> Self {
        Self {
            root, ancestors: BTreeSet::new(), ancestor: Some(root),
            pending: [root].into(), members: BTreeSet::new(), active: None,
        }
    }

    fn encoding() -> impl Options {
        bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(1 << 20)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        Self::encoding().serialize(self).map_err(|_| incomplete())
    }

    pub fn decode(bytes: &[u8], root: DatabaseId) -> Option<Self> {
        let roster: Self = Self::encoding().deserialize(bytes).ok()?;
        resumes_roster(roster.root.uuid().as_u128(), root.uuid().as_u128()).then_some(roster)
    }
}

/// What a request that gives `root_name` says of a root that was born under `name`.
fn asked_as(root_name: Option<&str>, name: Option<&str>) -> Asked {
    let Some(wanted) = root_name else { return Asked::Unnamed };
    super::named_id(wanted).map_or_else(|| Asked::Name(name == Some(wanted)), |id| Asked::Id(id.uuid().as_u128()))
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "A family member has no settled readable head",
    )
}

impl PoolReads {
    pub fn family_subject_history(&self, member: DatabaseId) -> FamilySubjectHistory {
        FamilySubjectHistory::new(self.log.database(member.uuid()))
    }

    pub async fn member_read_skew(
        &self,
        member: DatabaseId,
    ) -> Result<Option<std::time::Duration>> {
        self.opener.member_read_skew(member.uuid()).await
    }

    /// Resolve the root and its paging keys without taking a seat.
    pub async fn family_root(
        &self,
        name: &str,
        account: Option<rtdb_domain::tenant::TenantMember<'_>>,
        capability: &rtdb_trust::trust_roots::AdmittedCapability,
    ) -> Result<(DatabaseId, rtdb_database::read_tokens::ReadTokens)> {
        let (root, _) = self.admit(name, account, Some(capability)).await?;
        let state = self.opener.reader_state(root.uuid()).await?;
        let tokens = rtdb_database::read_tokens::ReadTokens::new(
            root.uuid(),
            state.token_keys(),
            self.opener.store().ephemeral_custody(),
            std::sync::Arc::clone(self.opener.store().keys().entropy()),
            self.opener.object_names(root.uuid()).await?,
        );
        Ok((root, tokens))
    }

    /// Enumerate the live, disposing, and declared-loss descendants before taking member cuts.
    pub async fn family_members(
        &self, roster: &mut FamilyRoster, visits: &mut u32, max_members: usize,
    ) -> Result<Option<BTreeSet<DatabaseId>>> {
        self.climb_ancestors(roster, visits, max_members).await?;
        while *visits > 0 {
            if let Some((parent, after)) = roster.active.take() {
                self.list_children(roster, (parent, after), visits, max_members).await?;
                continue;
            }
            let Some(member) = roster.pending.pop_first() else {
                return Ok(Some(std::mem::take(&mut roster.members)));
            };
            *visits -= 1;
            match takes(self.met(roster.root, member).await?) {
                Takes::Nothing => continue,
                Takes::Children => {}
                Takes::Both => { roster.members.insert(member); }
            }
            roster.active = Some((member, lineage::FamilyEdges::Start));
        }
        Ok(None)
    }

    /// Goes up from the root until the records are sure that nothing bore the last one. A living ancestor refuses.
    async fn climb_ancestors(&self, roster: &mut FamilyRoster, visits: &mut u32, max_members: usize) -> Result<()> {
        let store = self.opener.store().as_ref();
        while *visits > 0 && let Some(parent) = roster.ancestor {
            *visits -= 1;
            if climb_breaks(roster.ancestors.insert(parent), roster.ancestors.len(), max_members) { return Err(incomplete()); }
            let ended = if parent == roster.root { None } else {
                Some(matches!(self.family_head(parent).await?.1.value, Head::Ended { .. }))
            };
            match passes(ended) {
                Passes::On => {}
                Passes::HasLiveAncestor => return Err(ProtectedRowUnreadable.into()),
            }
            // A lost record refuses here. It does not make this ancestor the last one.
            roster.ancestor = lineage::recorded_parent(store, parent.uuid(), parent != roster.root).await?.map(DatabaseId::from);
        }
        if roster.ancestor.is_none() {
            roster.ancestors.clear();
        }
        Ok(())
    }

    /// Reads one page of the children of `parent`, and has the new ones wait.
    async fn list_children(
        &self, roster: &mut FamilyRoster, (parent, after): (DatabaseId, lineage::FamilyEdges), visits: &mut u32, max_members: usize,
    ) -> Result<()> {
        let page = lineage::family_edges(self.opener.store().as_ref(), parent.uuid(), after, *visits).await?;
        *visits -= page.visits;
        roster.pending.extend(page.members.into_iter().map(DatabaseId::from)
            .filter(|member| !roster.members.contains(member)));
        if is_overfull(roster.pending.len(), roster.members.len(), max_members) {
            return Err(incomplete());
        }
        roster.active = page.next.map(|next| (parent, next));
        Ok(())
    }

    /// What the records of its disposal say of `member`. The root is read whatever they say.
    async fn met(&self, root: DatabaseId, member: DatabaseId) -> Result<Met> {
        let receipts = CollectionRecords::new(self.opener.store().as_ref());
        Ok(if member == root {
            Met::Root
        } else if receipts.disposal_settled(member.uuid()).await?.is_some() {
            Met::Disposed
        } else if receipts.disposal_admitted(member.uuid()).await? {
            Met::Disposing
        } else {
            Met::Live
        })
    }

    /// The current route of a fixed logical member, independent of its intake ceiling.
    pub async fn family_member_pool(&self, member: DatabaseId) -> Result<Pool> {
        let route = self.registers.control_records().read_route(&self.cell, Db(member.uuid())).await?;
        Ok(route.map_or_else(|| self.pool.clone(), |route| route.value.pool))
    }

    /// Rebind the client's authorized pool to the root and prove the member's lineage in this cell.
    pub async fn admit_routed_family(
        &self, root: DatabaseId, root_name: Option<&str>, member: DatabaseId, home: &Pool, account: Option<rtdb_domain::tenant::TenantMember<'_>>,
        coverage: &rtdb_trust::capability::Coverage,
    ) -> Result<()> {
        let records = self.registers.control_records();
        let db = Db(root.uuid());
        let route = records.read_route(&self.cell, db).await?.ok_or(ProtectedRowUnreadable)?;
        let binding = records.binding(&self.cell, db).await?.ok_or(ProtectedRowUnreadable)?;
        if route.value.pool != *home || *home == self.pool || root == member
            || !binding.access.admits(account)
            || !reaches(coverage, root, &rtdb_log::feed_key::at_birth(&binding.birth.feed_key, db.0))
        {
            return Err(ProtectedRowUnreadable.into());
        }
        self.require_named_root(root, root_name, home, &binding).await?;
        if CollectionRecords::new(self.opener.store().as_ref()).disposal_admitted(member.uuid()).await? {
            return Err(ProtectedRowUnreadable.into());
        }
        self.climb_to_root(member, root).await
    }

    /// Refuses a root that its name no longer serves in `home`, and one that the request did not mean.
    async fn require_named_root(&self, root: DatabaseId, root_name: Option<&str>, home: &Pool, binding: &DatabaseBinding) -> Result<()> {
        let records = self.registers.control_records();
        let db = Db(root.uuid());
        // The route above already places a root without a name in its home.
        let served = match &binding.birth.name {
            Some(name) => records.name(home, name).await?.and_then(|name| name.value.serving()) == Some(db),
            None => true,
        };
        let asked = asks_for(asked_as(root_name, binding.birth.name.as_deref()), root.uuid().as_u128());
        if !served || !asked {
            return Err(ProtectedRowUnreadable.into());
        }
        Ok(())
    }

    /// Follows the recorded births from `member` up to `root`.
    async fn climb_to_root(&self, member: DatabaseId, root: DatabaseId) -> Result<()> {
        let store = self.opener.store().as_ref();
        let receipts = CollectionRecords::new(store);
        let mut climb = Climb::from(member.uuid().as_u128(), lineage::MAX_CLOSURE_MEMBERS);
        loop {
            let current = uuid::Uuid::from_u128(climb.at());
            let rung = if receipts.disposal_settled(current).await?.is_some() {
                Rung::Disposed
            } else if let Some(parent) = lineage::recorded_parent(store, current, current != member.uuid()).await? {
                let listed = lineage::has_child(store, parent, current).await?
                    || lineage::disposing_children(store, parent).await?.contains(&current);
                Rung::Child { parent: parent.as_u128(), listed }
            } else {
                Rung::Founder
            };
            match climb.rise(rung, root.uuid().as_u128()) {
                Rise::On => {}
                Rise::Reached => return Ok(()),
                Rise::Refused => return Err(ProtectedRowUnreadable.into()),
            }
        }
    }

    async fn family_head(
        &self,
        member: DatabaseId,
    ) -> Result<(DatabaseLog, logkeeper_contract::Versioned<Head>)> {
        let db = Db(member.uuid());
        let records = self.registers.control_records();
        let cross_pool =
            || Anomaly::from_code(CROSS_POOL, "A family member belongs to another pool");
        let local = records.read_route(&self.cell, db).await?.map(|route| route.value.pool == self.pool);
        if !member_gate(Evidence::Route(local)) {
            return Err(cross_pool());
        }
        let log = self.log.database(member.uuid());
        let head = log.head().await.map_err(log_error)?;
        log.check_head(&head.value).map_err(log_error)?;
        if !log.holds_pool(&head) {
            return Err(cross_pool());
        }
        Standing::read_live(&log, &head).await?.require_unquarantined(db)?;
        Ok((log, head))
    }

    /// Check the same tenant admission as a direct read by name. The audience and the coverage are judged before the disposal,
    /// the route and the head are read, so a caller who may not read the member hears one refusal wherever it stands.
    pub async fn admit_family_member(
        &self,
        member: DatabaseId,
        account: Option<rtdb_domain::tenant::TenantMember<'_>>,
        coverage: &rtdb_trust::capability::Coverage,
    ) -> Result<()> {
        let binding = self.registers.control_records().binding(&self.cell, Db(member.uuid())).await?;
        let covered = binding.filter(|binding| binding.access.admits(account)).map(|binding| {
            reaches(coverage, member, &rtdb_log::feed_key::at_birth(&binding.birth.feed_key, member.uuid()))
        });
        let audience = member_gate(Evidence::Coverage(covered));
        if !audience {
            return Err(ProtectedRowUnreadable.into());
        }
        if CollectionRecords::new(self.opener.store().as_ref()).disposal_admitted(member.uuid()).await? {
            return Err(ProtectedRowUnreadable.into());
        }
        self.family_head(member).await?;
        if !self.attachment_access(Db(member.uuid())).await?.admits(account) {
            return Err(ProtectedRowUnreadable.into());
        }
        Ok(())
    }

    /// Inspect the local pool's head and, if it has no writer, open a cut view of its recorded or ended prefix.
    pub async fn family_member(&self, member: DatabaseId) -> Result<FamilyMember> {
        let (log, head) = self.family_head(member).await?;
        let rest = match &head.value {
            Head::Open { .. } => Rest::Awake,
            Head::Sealed { cut, .. } => Rest::Parked {
                recorded: cut.through.0,
                answered: match FreshProbe::new(log).cut().await? {
                    FreshCut::Cold { through, .. } => Some(through.0),
                    FreshCut::Hot { .. } => None,
                },
            },
            Head::Ended { .. } => Rest::Ended,
        };
        let selector = match read_by(rest) {
            ReadBy::Writer => return Ok(FamilyMember::Hot),
            ReadBy::Nobody => return Err(incomplete()),
            ReadBy::Prefix(Prefix::Ended) => HeadSelector::Ended(head),
            ReadBy::Prefix(Prefix::Recorded) => HeadSelector::Recorded(head),
        };
        Ok(FamilyMember::Dormant(self.views.open_cut_view(member, selector).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_roster_resumes_only_at_its_root_and_with_no_trailing_bytes() {
        let root = DatabaseId([1; 16]);
        let mut bytes = FamilyRoster::new(root).encode().unwrap();
        assert!(FamilyRoster::decode(&bytes, root).is_some());
        assert!(FamilyRoster::decode(&bytes, DatabaseId([2; 16])).is_none());
        bytes.push(0);
        assert!(FamilyRoster::decode(&bytes, root).is_none());
    }

    #[test]
    fn an_absent_route_can_reach_the_head_but_absent_coverage_cannot() {
        assert!(member_gate(Evidence::Route(None)));
        assert!(!member_gate(Evidence::Coverage(None)));
        for allowed in [true, false] {
            assert_eq!(member_gate(Evidence::Route(Some(allowed))), allowed);
            assert_eq!(member_gate(Evidence::Coverage(Some(allowed))), allowed);
        }
    }

    #[test]
    fn only_a_confirmed_parked_prefix_opens_a_recorded_view() {
        assert_eq!(read_by(Rest::Ended), ReadBy::Prefix(Prefix::Ended));
        assert_eq!(read_by(Rest::Awake), ReadBy::Writer);
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: Some(7) }), ReadBy::Prefix(Prefix::Recorded));
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: Some(8) }), ReadBy::Nobody);
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: None }), ReadBy::Nobody);
    }
}
