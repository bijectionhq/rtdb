//! Immutable retirement evidence and replay windows (R130).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use rtdb_blob::key::ObjectKey;
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{cell::CellMask, coord::Version, error::Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use super::bulk::DigestSet;
use super::erase_ledger::corrupt;

mod objects;
mod roster;
pub use objects::RetirementPages;
pub use roster::{PageHolder, PageRoster};

mod stale_work;
pub use stale_work::PlainFenceHorizon;

pub type PageDigest = [u8; 32];

pub(super) fn retirement_prefix(domain: &str, database: Uuid) -> Result<ObjectKey> {
    rtdb_log::terminal_register::component("domain", domain)?;
    Ok(ObjectKey::new(format!("data/{domain}/erase-ledger/retirement/{}", database.simple()))?)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosureOrigin {
    pub issuer: Uuid,
    pub partition: ShardId,
}

/// One immutable page per origin partition and published retirement round.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosurePage {
    pub units: DigestSet,
    pub origin: ClosureOrigin,
    pub previous: Option<Version>,
    pub through: Version,
    pub min_mint: Option<Version>,
    pub max_cut: Version,
    pub census: PageDigest,
}

/// A member's own durable reference to a page on its lineage path.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PageRef {
    pub page: PageDigest,
    pub origin: ClosureOrigin,
    pub ub: Version,
    pub anchors: PageAnchors,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PageAnchors {
    Unpartitioned,
    Placed(CellMask),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CensusBirth {
    pub parent: Uuid,
    pub cut: Version,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CensusMember {
    pub birth: Option<CensusBirth>,
    pub first_own: Version,
    pub head: Version,
    pub floor: Version,
    pub inherited_floor: Version,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LineageCensus {
    founder: Uuid,
    members: BTreeMap<Uuid, CensusMember>,
}

impl LineageCensus {
    pub fn new(founder: Uuid, members: BTreeMap<Uuid, CensusMember>) -> Result<Self> {
        let census = Self { founder, members };
        census.validate()?;
        Ok(census)
    }

    pub fn founder(&self) -> Uuid { self.founder }

    pub fn member(&self, database: Uuid) -> Option<&CensusMember> { self.members.get(&database) }

    pub(super) fn validate(&self) -> Result<()> {
        if self.members.get(&self.founder).is_none_or(|member| member.birth.is_some()) {
            return Err(corrupt("The retirement census does not contain its founder"));
        }
        let mut connected = BTreeSet::from([self.founder]);
        for (&database, member) in &self.members {
            if member.floor > member.head || member.inherited_floor > member.head {
                return Err(corrupt("A retirement census floor exceeds its authenticated head"));
            }
            let mut path = BTreeSet::new();
            let mut line = database;
            while !connected.contains(&line) {
                if !path.insert(line) {
                    return Err(corrupt("The retirement census contains a parent cycle"));
                }
                let Some(birth) = self.members.get(&line).and_then(|member| member.birth) else {
                    return Err(corrupt("A retirement census member is missing its birth"));
                };
                if birth.cut >= self.members[&line].first_own {
                    return Err(corrupt("A retirement census birth cut reaches the child's own line"));
                }
                line = birth.parent;
            }
            connected.extend(path);
        }
        Ok(())
    }

    fn projected_birth(&self, mut member: Uuid, line: Uuid) -> Option<Version> {
        let mut cut = None;
        while member != line {
            let birth = self.members.get(&member)?.birth?;
            cut = Some(cut.map_or(birth.cut, |upper: Version| upper.min(birth.cut)));
            member = birth.parent;
        }
        cut
    }

    /// Bounds replay on the origin's own line using only exact marks and decision-time floors.
    pub fn exact_min_mint<'a>(
        &self, origin: Uuid, entries: impl IntoIterator<Item = (Option<Version>, &'a ErasedSubjects)>,
    ) -> Option<Version> {
        let issuer = self.member(origin)?;
        let mut floors = None;
        let mut earliest = None;
        for (floor, subjects) in entries {
            let floor = floor?;
            let mark = subjects.versions.values().flat_map(BTreeMap::values).flatten()
                .map(|mark| Version(mark.version)).min()?;
            floors = Some(floors.map_or((floor, floor), |(lo, hi): (Version, Version)| (lo.min(floor), hi.max(floor))));
            earliest = Some(earliest.map_or(mark, |first: Version| first.min(mark)));
        }
        let (lowest, highest) = floors?;
        let earliest = earliest?;
        if earliest <= highest || lowest < highest || issuer.floor < highest {
            return None;
        }
        for (&database, member) in &self.members {
            let Some(cut) = self.projected_birth(database, origin) else { continue };
            if member.floor.max(member.inherited_floor) < cut && member.inherited_floor < highest {
                return None;
            }
        }
        Some(earliest)
    }

    /// Tests replay against a fixed page window using the latest authenticated family view.
    /// The caller re-enumerates the family before publishing either a hand-down or a ref retirement.
    pub fn needs(&self, census: &Self, database: Uuid, page: &ClosurePage) -> Result<bool> {
        let origin = page.origin.issuer;
        if self.founder != census.founder || census.member(origin).is_none() {
            return Err(corrupt("The retirement page is outside its lineage census"));
        }
        let member = self.member(database).ok_or_else(|| corrupt("The replaying member is absent from the live census"))?;
        let mut line = database;
        let mut upper = member.head;
        let mut floor = member.floor;
        loop {
            let source = &self.members[&line];
            let first = source.first_own;
            let (start, end) = if line == origin {
                let min_mint = page.min_mint.unwrap_or_default();
                (first.max(min_mint), page.max_cut)
            } else if let Some(cut) = census.projected_birth(origin, line) {
                (first, cut)
            } else if let Some(closed) = census.member(line).filter(|_| census.projected_birth(line, origin).is_some()) {
                (closed.first_own, closed.head)
            } else {
                // Lines born after the census have no frames carrying a page unit.
                (Version(u64::MAX), Version(0))
            };
            let end = upper.min(end);
            if floor < end && start <= end {
                return Ok(true);
            }
            let Some(birth) = source.birth else { return Ok(false) };
            upper = upper.min(birth.cut);
            floor = floor.max(member.inherited_floor);
            line = birth.parent;
        }
    }

    /// RS-P uses the whole subtree, including members registered after the fixed census.
    pub fn subtree_clear(&self, census: &Self, holder: Uuid, page: &ClosurePage) -> Result<bool> {
        if self.member(holder).is_none() {
            return Err(corrupt("The retirement page holder is absent from the live census"));
        }
        for &database in self.members.keys() {
            if (database == holder || self.projected_birth(database, holder).is_some())
                && self.needs(census, database, page)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Picks one uncovered member for the unpartitioned hand-down pass.
    /// Start below the retiring issuer or disposing holder. Pass only live refs from member
    /// ledgers, then repeat against a fresh enumeration after publishing the chosen ref.
    pub fn next_unpartitioned_holder(
        &self, census: &Self, retiring: Uuid, page: &ClosurePage, live_refs: &BTreeSet<Uuid>,
    ) -> Result<Option<Uuid>> {
        let origin = page.origin.issuer;
        if census.founder != self.founder || census.member(origin).is_none() || self.member(retiring).is_none()
            || (retiring != origin && self.projected_birth(retiring, origin).is_none())
            || page.origin.partition != ShardId::HOME
        {
            return Err(corrupt("The unpartitioned hand-down does not name a retirement subtree"));
        }
        let mut children = BTreeMap::<Uuid, Vec<Uuid>>::new();
        for (&database, member) in &self.members {
            if let Some(birth) = member.birth {
                children.entry(birth.parent).or_default().push(database);
            }
        }
        let mut pending = VecDeque::new();
        pending.extend(children.remove(&retiring).into_iter().flatten());
        while let Some(member) = pending.pop_front() {
            if live_refs.contains(&member) {
                continue;
            }
            if self.needs(census, member, page)? {
                return Ok(Some(member));
            }
            pending.extend(children.remove(&member).into_iter().flatten());
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
