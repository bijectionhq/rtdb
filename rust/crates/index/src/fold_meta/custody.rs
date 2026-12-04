use std::sync::Arc;

use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Iid, Result, TableRef, Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::store::store_table;

use super::{Addresses, Cut, FoldMeta, Map, custody_placement::{CustodyOccurrence, CustodyPlacementEntry, CustodyPlacementId, ReservedPlacement, placed_by}, custody_release::CustodyRelease, entries};

pub type CustodyGroupId = [u8; 16];

/// The database's custody groups, the newest revocation among them and every placement an occurrence or reservation
/// has used.
#[derive(Clone, Debug, Default)]
pub(super) struct Custody {
    pub(super) groups: Map<CustodyGroupId, Arc<CustodyGroup>>,
    pub(super) latest_revocation: Option<Basis>,
    pub(super) used_placements: imbl::OrdSet<CustodyPlacementId>,
}

/// A custody group as a read at one system time sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CustodyGroupAt {
    Live,
    /// Revoked by the transaction at this basis.
    Revoked(Basis),
}

pub struct CustodyInventory {
    pub group: CustodyGroupId,
    pub placements: u64,
    pub sha256: [u8; 32],
    pub revoked_at: Option<Basis>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CustodyPayload {
    pub binding: [u8; 32],
    pub envelope: Vec<u8>,
}

/// One custody group's bounded state. Its protected rows carry the group in a cell; the group holds only the
/// placements that commit to them.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct CustodyGroup {
    /// The database id that created the group, whose key seals its rows in every descendant.
    origin: [u8; 16],
    #[serde(default)]
    created: Option<Basis>,
    pub(super) revoked: Option<Basis>,
    /// The system times of `created` and `revoked`, which a read at a system time resolves the group's state by.
    /// `None` beside a set basis only for a group folded before custody changes carried their time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revoked_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) original: Option<CustodyOccurrence>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    pub(super) reservations: Map<CustodyPlacementId, ReservedPlacement>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    pub(super) releases: Map<[u8; 32], CustodyRelease>,
    #[serde(default)]
    pub(super) live_releases: usize,
}

impl CustodyGroup {
    /// The group's state at system time `time`, or `None` before it was created.
    fn at(&self, time: Timestamp) -> Option<CustodyGroupAt> {
        let by = |changed: Option<Timestamp>| changed.is_none_or(|changed| changed <= time);
        if self.created.is_some() && !by(self.created_at) { return None; }
        Some(match self.revoked.filter(|_| by(self.revoked_at)) {
            Some(revoked) => CustodyGroupAt::Revoked(revoked),
            None => CustodyGroupAt::Live,
        })
    }

    pub(super) fn occurrence(&self, group: CustodyGroupId, commitment: [u8; 32]) -> Option<&CustodyOccurrence> {
        self.occurrences().find(|occurrence| occurrence.commitment(group) == commitment)
    }

    pub(super) fn occurrences(&self) -> impl Iterator<Item = &CustodyOccurrence> {
        self.original.iter().chain(self.reservations.values().filter_map(|entry| entry.occurrence.as_ref()))
    }

    pub(super) fn inventory(&self, group: CustodyGroupId, at: Basis) -> Option<CustodyInventory> {
        self.inventory_except(group, at, None)
    }

    pub(super) fn inventory_except(&self, group: CustodyGroupId, at: Basis, except: Option<CustodyPlacementId>) -> Option<CustodyInventory> {
        if self.created.is_some_and(|created| created > at) { return None; }
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v2/custody-inventory\0");
        hash.update(at.database_id());
        hash.update(group);
        let mut placements = 0;
        if let Some(original) = self.original.as_ref().filter(|original| placed_by(original.written, at)) {
            hash.update(b"original\0");
            hash.update(original.commitment(group));
            placements += 1;
        }
        for (_, pending) in self.reservations.iter().filter(|(destination, pending)| {
            Some(**destination) != except && placed_by(pending.at, at)
        }) {
            hash.update(b"reservation\0");
            hash.update(pending.at.to_bytes());
            hash.update(pending.commitment(group));
            if let Some(occurrence) = pending.occurrence.as_ref().filter(|occurrence| placed_by(occurrence.written, at)) {
                hash.update([1]);
                hash.update(occurrence.commitment(group));
            } else {
                hash.update([0]);
            }
            placements += 1;
        }
        Some(CustodyInventory {
            group, placements, sha256: hash.finalize().into(),
            revoked_at: self.revoked.filter(|revocation| *revocation <= at),
        })
    }

    /// This group in a fork child `database id`: its creation and revocation re-expressed at the same positions, since
    /// they only order; its placements keep the bases their protected rows and commitments name.
    /// The child settles nothing of the releases still live at the fork, which the parent's carriers deliver; it holds
    /// them as drained, so its own revocation does not wait on them.
    /// [`CustodyGroup::in_child`] for a fork at the parent's cut `(position, time)` below its basis root: `None` for a
    /// group created after the cut, and a group revoked after it is live in the child.
    /// It holds exactly the placements made at or before the cut ([`CustodyGroup::placed_as_of`]); its terminal releases
    /// are kept whatever their time, since a release only withdraws.
    pub(super) fn in_child_at(&self, database_id: [u8; 16], position: u64, time: Timestamp) -> Option<Self> {
        let after = |basis: Option<Basis>, at: Option<Timestamp>| {
            basis.is_some_and(|basis| basis.position() > position) || at.is_some_and(|at| at > time)
        };
        if after(self.created, self.created_at) { return None; }
        let mut child = self.in_child(database_id).placed_as_of(position, time);
        if after(self.revoked, self.revoked_at) {
            child.revoked = None;
            child.revoked_at = None;
        }
        Some(child)
    }

    /// This group after a restore of its own database id to the cut `(position, time)`: `None` for a group created
    /// after the cut that has been neither revoked nor released, and otherwise the group with exactly the placements made
    /// at or before the cut, its revocation and releases included whatever their time.
    pub(super) fn restored_at(&self, position: u64, time: Timestamp) -> Option<Self> {
        let created_after = self.created.is_some_and(|created| created.position() > position)
            || self.created_at.is_some_and(|created| created > time);
        (!created_after || self.revoked.is_some() || !self.releases.is_empty()).then(|| self.clone().placed_as_of(position, time))
    }

    /// This group without the placements made after the cut `(position, time)`: an original or a reservation placed
    /// after it is gone, and a reservation activated after it is pending again. The placement ids stay used, so the
    /// fold that holds this group places afresh rather than reuse one.
    fn placed_as_of(mut self, position: u64, time: Timestamp) -> Self {
        let after = |basis: Basis, at: Option<Timestamp>| basis.position() > position || at.is_some_and(|at| at > time);
        self.original = self.original.filter(|original| !after(original.written, Some(original.written_at)));
        self.reservations = self.reservations.iter().filter(|(_, reserved)| !after(reserved.at, None)).map(|(id, reserved)| {
            let mut reserved = reserved.clone();
            reserved.occurrence = reserved.occurrence.filter(|occurrence| !after(occurrence.written, Some(occurrence.written_at)));
            (*id, reserved)
        }).collect();
        self
    }

    pub(super) fn in_child(&self, database_id: [u8; 16]) -> Self {
        let rebase = |basis: Basis| Basis::new(database_id, basis.position());
        let releases = self.releases.iter().filter(|(_, release)| release.phase.terminal())
            .map(|(id, release)| (*id, release.clone())).collect();
        Self { created: self.created.map(rebase), revoked: self.revoked.map(rebase), releases, live_releases: 0, ..self.clone() }
    }

    /// Each placed or reserved row, by table oid and iid.
    fn targets(&self) -> impl Iterator<Item = (u32, Iid)> + '_ {
        self.original.iter().map(|occurrence| (occurrence.target.table, occurrence.target.iid))
            .chain(self.reservations.values().map(|entry| (entry.reservation.target.table, entry.reservation.target.iid)))
    }
}

impl FoldMeta {
    pub fn has_custody_groups(&self) -> bool { !self.custody.groups.is_empty() }

    pub fn has_custody_groups_at(&self, at: Basis) -> bool {
        self.custody.groups.values().any(|group| group.created.is_none_or(|created| created <= at))
    }

    pub fn latest_custody_revocation(&self) -> Option<Basis> { self.custody.latest_revocation }

    /// The state of custody group `group` current at system time `time`; `None` if it did not exist then.
    /// An as-of read resolves the groups it reads here at its cut's system time.
    pub fn custody_group_at(&self, group: CustodyGroupId, time: Timestamp) -> Option<CustodyGroupAt> {
        self.custody.groups.get(&group)?.at(time)
    }

    pub fn has_custody_groups_at_time(&self, time: Timestamp) -> bool {
        self.custody.groups.values().any(|group| group.at(time).is_some())
    }

    pub fn require_classic_write(&self, table: &TableRef, addresses: &Addresses<'_>) -> Result<()> {
        if self.table(table).is_some_and(|definition| definition.visibility.is_some())
            || self.has_custody_relation(table, addresses)
            || (*table == store_table() && self.store.writer_fence_position().is_some())
        {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb/protected-relation", "A protected relation requires canonical writer admission"));
        }
        Ok(())
    }

    /// Whether a custody placement or reservation targets a row of `table`; a table the catalog holds no oid for has
    /// none.
    pub fn has_custody_relation(&self, table: &TableRef, addresses: &Addresses<'_>) -> bool {
        let Some(oid) = addresses.registered(table) else { return false };
        self.custody.groups.values().any(|group| group.targets().any(|(target, _)| target == oid))
    }

    pub fn has_custody_address(&self, table: &TableRef, id: &EntityId, addresses: &Addresses<'_>) -> bool {
        let Some(oid) = addresses.registered(table) else { return false };
        let iid = addresses.iid(table, id);
        self.custody.groups.values().any(|group| group.targets().any(|target| target == (oid, iid)))
    }

    pub fn custody_group_live(&self, group: CustodyGroupId) -> Result<bool> { self.custody.group_live(group) }

    pub fn has_custody_group(&self, group: CustodyGroupId) -> bool {
        self.custody.groups.contains_key(&group)
    }

    pub fn has_live_custody_group(&self, group: CustodyGroupId) -> bool {
        self.custody.groups.get(&group).is_some_and(|group| group.revoked.is_none())
    }

    pub fn custody_placements(&self, at: Basis) -> impl Iterator<Item = CustodyPlacementEntry<'_>> + '_ {
        self.custody.groups.iter().flat_map(move |(&group, record)| {
            let original = record.original.iter().filter(move |original| placed_by(original.written, at))
                .map(move |original| CustodyPlacementEntry {
                    group, placement_id: original.placement_id, enrolled: original.written, reservation: None, occurrence: Some(original),
                });
            let reserved = record.reservations.iter().filter(move |(_, entry)| placed_by(entry.at, at))
                .map(move |(&placement_id, entry)| CustodyPlacementEntry {
                    group, placement_id, enrolled: entry.at,
                    reservation: Some(entry.commitment(group)),
                    occurrence: entry.occurrence.as_ref().filter(|occurrence| placed_by(occurrence.written, at)),
                });
            original.chain(reserved)
        })
    }

    /// The database id that created `group`, under whose key its rows are sealed.
    pub fn custody_origin(&self, group: CustodyGroupId) -> Option<[u8; 16]> {
        Some(self.custody.groups.get(&group)?.origin)
    }

    /// Every custody group with its origin.
    pub fn custody_origins(&self) -> impl Iterator<Item = (CustodyGroupId, [u8; 16])> + '_ {
        self.custody.groups.iter().map(|(id, group)| (*id, group.origin))
    }

    /// The groups an ancestor created that this fold has revoked: its own copies of their rows are dropped, while the
    /// ancestor's key, which it does not own, stays.
    pub fn revoked_inherited_custody(&self) -> impl Iterator<Item = CustodyGroupId> + '_ {
        let own = self.head.cut.basis.database_id();
        self.custody.groups.iter().filter(move |(_, group)| group.revoked.is_some() && group.origin != own).map(|(id, _)| *id)
    }

    /// Each revoked custody group, whoever created it, with the revocation's position: the groups whose protected
    /// versions every read hides and every rewrite drops.
    pub fn revoked_custody_positions(&self) -> impl Iterator<Item = (CustodyGroupId, rtdb_types::kernel::Pos)> + '_ {
        self.custody.groups.iter().filter_map(|(id, group)| Some((*id, rtdb_types::kernel::Pos(group.revoked?.position()))))
    }

    pub fn custody_revocation(&self, group: CustodyGroupId) -> Option<Basis> {
        self.custody.groups.get(&group)?.revoked
    }

    /// Each group this database id created and has revoked, with the legal deadline by which its rows are unreadable
    /// everywhere: the revocation's system time plus [`super::LEGAL_ERASURE_BOUND`].
    pub fn custody_erase_by(&self) -> impl Iterator<Item = (CustodyGroupId, Timestamp)> + '_ {
        let own = self.head.cut.basis.database_id();
        let bound = i64::try_from(super::LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
        self.custody.groups.iter().filter(move |(_, group)| group.origin == own)
            .filter_map(move |(id, group)| Some((*id, Timestamp(group.revoked_at?.0.saturating_add(bound)))))
    }

    pub fn custody_revocations(&self) -> impl Iterator<Item = (CustodyGroupId, Basis)> + '_ {
        self.custody.groups.iter().filter_map(|(id, group)| group.revoked.map(|basis| (*id, basis)))
    }

    pub fn custody_inventory(&self, group: CustodyGroupId) -> Option<CustodyInventory> {
        self.custody.groups.get(&group)?.inventory(group, self.head.cut.basis)
    }

    pub fn custody_inventories(&self, at: Basis) -> impl Iterator<Item = CustodyInventory> + '_ {
        self.custody.groups.iter().filter_map(move |(&id, group)| group.inventory(id, at))
    }

}

impl Custody {
    fn group_live(&self, group: CustodyGroupId) -> Result<bool> {
        self.groups.get(&group).map(|group| group.revoked.is_none()).ok_or_else(|| {
            Anomaly::new(AnomalyCategory::NotFound, "rtdb/custody-group-unknown", "Unknown custody group")
        })
    }

    pub(super) fn live(&self, group: CustodyGroupId) -> Result<&CustodyGroup> {
        if !self.group_live(group)? {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/erased-under-view", "The custody group has been revoked"));
        }
        Ok(&self.groups[&group])
    }

    pub(super) fn create_group(&mut self, id: CustodyGroupId, head: Cut) -> Result<()> {
        if id == [0; 16] || self.groups.contains_key(&id) {
            return Err(Anomaly::fault("rtdb/custody-fold", "Invalid resolved custody group creation"));
        }
        self.groups.insert(id, Arc::new(CustodyGroup {
            origin: head.basis.database_id(), created: Some(head.basis), created_at: Some(head.system_time),
            ..CustodyGroup::default()
        }));
        Ok(())
    }

    /// Revocation destroys the group's custody: its rows' sealed payloads become unreadable without any row being
    /// rewritten here.
    pub(super) fn revoke_group(&mut self, id: CustodyGroupId, head: Cut) -> Result<()> {
        let group = Arc::make_mut(self.groups.get_mut(&id).ok_or_else(|| {
            Anomaly::fault("rtdb/custody-fold", "Resolved revocation names an unknown custody group")
        })?);
        if group.revoked.is_some() {
            return Ok(());
        }
        group.revoked = Some(head.basis);
        group.revoked_at = Some(head.system_time);
        self.latest_revocation = Some(head.basis);
        Ok(())
    }
}
