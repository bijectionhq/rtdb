//! Materialized presence and opaque token support for bounded Total groups.

use std::sync::Arc;

use imbl::{OrdMap, OrdSet};
use rtdb_value::{error::{Anomaly, Result}, index_key::split_ordered_place, labels::ReaderScopeToken, timestamp::Timestamp};

use crate::{projection::VersionId, section::{SectionKey, Sign, SignedEntry}};

/// The group entry at one owner cut. Counters are grouped by expiry, never by row or posting.
#[derive(Clone, Debug, Default)]
struct Group {
    presence: Deadlines,
    support: OrdMap<[u8; 32], Deadlines>,
}

/// Presence and the requested token's support, evaluated at the same clock boundary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GroupSupport {
    pub presence: u64,
    pub support: u64,
}

impl GroupSupport {
    pub fn clears(self) -> bool { self.presence > 0 && self.support == self.presence }
}

/// A passive copy-on-write image of the Total sections at a committed cut.
#[derive(Clone, Debug, Default)]
pub struct ClearanceIndex {
    sections: OrdMap<SectionKey, ClearanceSection>,
}

impl ClearanceIndex {
    /// The sections in key order, so a walk is the same in every process.
    pub fn keys(&self) -> impl Iterator<Item = &SectionKey> { self.sections.keys() }

    pub fn section_mut(&mut self, key: SectionKey) -> &mut ClearanceSection {
        self.sections.entry(key).or_default()
    }

    pub fn section(&self, key: &SectionKey) -> Option<&ClearanceSection> { self.sections.get(key) }

    pub fn remove(&mut self, key: &SectionKey) { self.sections.remove(key); }

    pub fn install(&mut self, key: SectionKey, section: ClearanceSection) { self.sections.insert(key, section); }

    pub fn retain_sections(&mut self, mut keep: impl FnMut(&SectionKey) -> bool) {
        let removed: Vec<_> = self.sections.keys().filter(|key| !keep(key)).cloned().collect();
        for key in removed { self.sections.remove(&key); }
    }

    pub fn retain_versions(&mut self, keep: impl Fn(VersionId) -> bool) -> Result<()> {
        let keys: Vec<_> = self.sections.keys().cloned().collect();
        for key in keys { self.section_mut(key).retain_versions(&keep)?; }
        Ok(())
    }

    pub fn close_unit(&mut self, unit: &[u8; 32]) -> Result<()> {
        let keys: Vec<_> = self.sections.keys().cloned().collect();
        for key in keys { self.section_mut(key).close_unit(unit)?; }
        Ok(())
    }

    /// Removes and answers, exactly, every contribution of an entity `moved` names in a section (SHARD-v2 R85 transfer): each
    /// slice keeps its group, token, expiry instant and unit attachments, so the answer installed elsewhere by [`Self::absorb`]
    /// counts what this image counted for those entities, and this image no longer counts them. The answer holds a section, empty
    /// or not, for every section this image holds: a held section is exact, so the moved share of it is exact too, zero included.
    /// Both sides keep every section they held: an absent section is an unavailable one, never an empty one.
    pub fn split_off(&mut self, moved: impl Fn(&SectionKey, [u8; 16]) -> bool) -> Result<Self> {
        let mut taken = Self::default();
        let keys: Vec<_> = self.sections.keys().cloned().collect();
        for key in keys {
            let section = self.section_mut(key.clone());
            let slices: Vec<SliceKey> = section.slices.keys().filter(|slice| moved(&key, slice.version.iid)).cloned().collect();
            let given = taken.section_mut(key.clone());
            for slice in slices {
                if let Some(contribution) = section.slices.get(&slice).cloned() {
                    section.remove(&slice)?;
                    given.insert(slice, contribution)?;
                }
            }
        }
        Ok(taken)
    }

    /// Installs every contribution of `other` this image does not hold yet, exactly as `other` holds it: the receiving side of
    /// [`Self::split_off`]. A slice already held is kept once, so absorbing the same image twice counts it once. A section this
    /// image does not hold is unavailable here, and stays so unless `fresh` (this image held no entity before, so its own share
    /// of every section is exactly zero): absorbing into it would otherwise claim an exact sum this owner cannot vouch for.
    pub fn absorb(&mut self, other: &Self, fresh: bool) -> Result<()> {
        for (key, given) in other.sections.iter() {
            if !fresh && !self.sections.contains_key(key) { continue; }
            let section = self.section_mut(key.clone());
            for (slice, contribution) in given.slices.iter() {
                section.insert(slice.clone(), Arc::clone(contribution))?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClearanceSection {
    groups: OrdMap<Vec<u8>, Group>,
    /// Update index for cancelling a slice or finding the slices attached to a closed unit.
    slices: OrdMap<SliceKey, Arc<Contribution>>,
    by_unit: OrdMap<[u8; 32], OrdSet<SliceKey>>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SliceKey {
    version: VersionId,
    encoded: Arc<[u8]>,
}

#[derive(Debug)]
struct Contribution {
    group: Vec<u8>,
    token: Option<[u8; 32]>,
    expires: Timestamp,
    units: Box<[[u8; 32]]>,
}

impl ClearanceSection {
    /// Remove the slices of one entity hidden by an exact or whole-row version mask.
    pub fn mask_entity(&mut self, iid: [u8; 16], hides: impl Fn(VersionId) -> bool) -> Result<()> {
        let start = SliceKey {
            version: VersionId { iid, system_from: i64::MIN, version: 0, ordinal: 0 },
            encoded: Arc::from(&[][..]),
        };
        let removed: Vec<_> = self.slices.range(start..).map(|(key, _)| key)
            .take_while(|key| key.version.iid == iid)
            .filter(|key| hides(key.version)).cloned().collect();
        for key in removed { self.remove(&key)?; }
        Ok(())
    }

    /// One group lookup. Each selected counter crosses at most 64 expiry branches and opens no slice data.
    pub fn support(&self, scope: &[u8], token: ReaderScopeToken, at: Timestamp) -> GroupSupport {
        let Some(group) = self.groups.get(scope) else { return GroupSupport::default() };
        GroupSupport {
            presence: group.presence.after(at),
            support: group.support.get(&token.0).map_or(0, |support| support.after(at)),
        }
    }

    /// Fold the shared projection's ordered assertions and retractions as part of applying its commit.
    pub fn apply(&mut self, entry: &SignedEntry) -> Result<()> {
        let key = SliceKey { version: entry.version, encoded: Arc::from(entry.key.as_slice()) };
        match entry.sign {
            Sign::Minus => self.remove(&key),
            Sign::Plus if self.slices.contains_key(&key) => Ok(()),
            Sign::Plus => self.insert(key, Arc::new(Contribution::decode(entry)?)),
        }
    }

    /// Counts `contribution` once under `key`, with its unit attachments: an asserted slice, or one carried whole from another
    /// image ([`ClearanceIndex::absorb`]). A slice already held is counted once.
    fn insert(&mut self, key: SliceKey, contribution: Arc<Contribution>) -> Result<()> {
        if self.slices.contains_key(&key) { return Ok(()); }
        self.update(&contribution, Sign::Plus)?;
        for unit in contribution.units.iter() {
            self.by_unit.entry(*unit).or_default().insert(key.clone());
        }
        self.slices.insert(key, contribution);
        Ok(())
    }

    pub fn close_unit(&mut self, unit: &[u8; 32]) -> Result<()> {
        if let Some(keys) = self.by_unit.remove(unit) {
            for key in keys { self.remove(&key)?; }
        }
        Ok(())
    }

    fn retain_versions(&mut self, keep: impl Fn(VersionId) -> bool) -> Result<()> {
        let removed: Vec<_> = self.slices.keys().filter(|key| !keep(key.version)).cloned().collect();
        for key in removed { self.remove(&key)?; }
        Ok(())
    }

    fn remove(&mut self, key: &SliceKey) -> Result<()> {
        let Some(contribution) = self.slices.remove(key) else { return Ok(()) };
        self.update(&contribution, Sign::Minus)?;
        for unit in contribution.units.iter() {
            if let Some(keys) = self.by_unit.get_mut(unit) {
                keys.remove(key);
                if keys.is_empty() { self.by_unit.remove(unit); }
            }
        }
        Ok(())
    }

    fn update(&mut self, contribution: &Contribution, sign: Sign) -> Result<()> {
        let group = self.groups.entry(contribution.group.clone()).or_default();
        match contribution.token {
            None => group.presence.update(contribution.expires, sign)?,
            Some(token) => {
                let support = group.support.entry(token).or_default();
                support.update(contribution.expires, sign)?;
                if support.is_empty() { group.support.remove(&token); }
            }
        }
        if group.presence.is_empty() && group.support.is_empty() {
            self.groups.remove(&contribution.group);
        }
        Ok(())
    }
}

impl Contribution {
    fn decode(entry: &SignedEntry) -> Result<Self> {
        let (group, slot) = split_ordered_place(&entry.key).ok_or_else(corrupt)?;
        let token = match slot.split_first() {
            Some((0, _)) => None,
            Some((1, held)) => Some(*held.first_chunk::<32>().ok_or_else(corrupt)?),
            _ => return Err(corrupt()),
        };
        let (units, expiry) = entry.payload.split_last_chunk::<8>().ok_or_else(corrupt)?;
        let (units, trailing) = units.as_chunks::<32>();
        if entry.summary.rows != 1 || !trailing.is_empty() { return Err(corrupt()); }
        Ok(Self { group, token, expires: Timestamp(i64::from_be_bytes(*expiry)), units: units.into() })
    }
}

/// A compressed binary radix tree with one leaf per distinct expiry instant and a count at every branch.
#[derive(Clone, Debug, Default)]
struct Deadlines(Option<Arc<DeadlineNode>>);

#[derive(Debug)]
struct DeadlineNode {
    max: u64,
    count: u64,
    children: Option<(u32, Arc<Self>, Arc<Self>)>,
}

impl Deadlines {
    fn is_empty(&self) -> bool { self.0.is_none() }

    fn after(&self, at: Timestamp) -> u64 {
        self.0.as_ref().map_or(0, |node| node.after(Self::key(at)))
    }

    fn update(&mut self, at: Timestamp, sign: Sign) -> Result<()> {
        let key = Self::key(at);
        self.0 = match &self.0 {
            Some(node) => node.update(key, sign)?,
            None if sign == Sign::Plus => Some(DeadlineNode::leaf(key, 1)),
            None => return Err(corrupt()),
        };
        Ok(())
    }

    fn key(at: Timestamp) -> u64 { (at.0 as u64) ^ (1 << 63) }
}

impl DeadlineNode {
    fn leaf(key: u64, count: u64) -> Arc<Self> { Arc::new(Self { max: key, count, children: None }) }

    fn branch(bit: u32, left: Arc<Self>, right: Arc<Self>) -> Result<Arc<Self>> {
        let count = left.count.checked_add(right.count).ok_or_else(corrupt)?;
        Ok(Arc::new(Self { max: right.max, count, children: Some((bit, left, right)) }))
    }

    fn after(&self, at: u64) -> u64 {
        if at >= self.max { return 0; }
        match &self.children {
            None => self.count,
            Some((_, left, right)) if at < left.max => right.count + left.after(at),
            Some((_, _, right)) => right.after(at),
        }
    }

    fn update(self: &Arc<Self>, key: u64, sign: Sign) -> Result<Option<Arc<Self>>> {
        let differs = (key ^ self.max).leading_zeros();
        if differs < self.children.as_ref().map_or(u64::BITS, |(bit, ..)| *bit) {
            if sign == Sign::Minus { return Err(corrupt()); }
            let new = Self::leaf(key, 1);
            let (left, right) = if key < self.max { (new, Arc::clone(self)) } else { (Arc::clone(self), new) };
            return Self::branch(differs, left, right).map(Some);
        }
        let Some((bit, left, right)) = &self.children else {
            let count = match sign {
                Sign::Plus => self.count.checked_add(1).ok_or_else(corrupt)?,
                Sign::Minus => self.count - 1,
            };
            return Ok((count > 0).then(|| Self::leaf(key, count)));
        };
        if key & (1 << (u64::BITS - 1 - *bit)) == 0 {
            match left.update(key, sign)? {
                Some(left) => Self::branch(*bit, left, Arc::clone(right)).map(Some),
                None => Ok(Some(Arc::clone(right))),
            }
        } else {
            match right.update(key, sign)? {
                Some(right) => Self::branch(*bit, Arc::clone(left), right).map(Some),
                None => Ok(Some(Arc::clone(left))),
            }
        }
    }
}

fn corrupt() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Invalid bounded Total clearance contribution")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_counts_change_at_the_boundary_and_old_cuts_keep_their_counts() -> Result<()> {
        let mut deadlines = Deadlines::default();
        for at in [i64::MAX, 43, -1, 21, 43, i64::MIN] {
            deadlines.update(Timestamp(at), Sign::Plus)?;
        }
        let before = deadlines.clone();
        deadlines.update(Timestamp(43), Sign::Minus)?;
        deadlines.update(Timestamp(-1), Sign::Minus)?;
        assert_eq!(deadlines.after(Timestamp::MIN), 3);
        assert_eq!(deadlines.after(Timestamp(21)), 2);
        assert_eq!(deadlines.after(Timestamp(43)), 1);
        assert_eq!(deadlines.after(Timestamp(i64::MAX)), 0);
        assert_eq!(before.after(Timestamp(21)), 3);
        assert_eq!(before.after(Timestamp::MIN), 5);
        Ok(())
    }

    /// SHARD-v2 R85: a split hands the exact contributions of the moved entities, expiry and unit attachments included, and the
    /// two images then sum to the image before the split; absorbing twice counts once.
    #[test]
    fn split_off_and_absorb_transfer_exact_contributions() -> Result<()> {
        use rtdb_value::{id::TableRef, index_key::ordered_place};
        use crate::section::Summary;
        let key = SectionKey { table: TableRef::new("app", "seats"), identity: [7; 32], generation: 1 };
        let token = [9; 32];
        let entry = |iid: u8, slot: Vec<u8>, unit: [u8; 32], expires: i64| SignedEntry {
            key: [ordered_place(b"group"), slot].concat(),
            version: VersionId { iid: [iid; 16], system_from: 100, version: 5, ordinal: 0 },
            at: 5, time: 100, sign: Sign::Plus,
            payload: [unit.to_vec(), expires.to_be_bytes().to_vec()].concat(),
            summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        };
        let mut whole = ClearanceIndex::default();
        for (iid, unit, expires) in [(1, [1; 32], i64::MAX), (2, [2; 32], 50)] {
            whole.section_mut(key.clone()).apply(&entry(iid, vec![0], unit, expires))?;
            whole.section_mut(key.clone()).apply(&entry(iid, [vec![1], token.to_vec()].concat(), unit, expires))?;
        }
        let at = |index: &ClearanceIndex, time| index.section(&key).map_or(GroupSupport::default(),
            |section| section.support(b"group", ReaderScopeToken(token), Timestamp(time)));
        assert_eq!(at(&whole, 0), GroupSupport { presence: 2, support: 2 });

        let mut kept = whole.clone();
        let moved = kept.split_off(|_, iid| iid == [2; 16])?;
        assert_eq!(at(&kept, 0), GroupSupport { presence: 1, support: 1 }, "the giver no longer counts the moved entity");
        assert_eq!(at(&moved, 0), GroupSupport { presence: 1, support: 1 });
        assert_eq!(at(&moved, 60), GroupSupport::default(), "the moved contribution keeps its expiry instant");
        let mut closed = moved.clone();
        closed.close_unit(&[2; 32])?;
        assert_eq!(at(&closed, 0), GroupSupport::default(), "the moved contribution keeps its unit attachment");

        let mut unavailable = ClearanceIndex::default();
        unavailable.absorb(&moved, false)?;
        assert!(unavailable.section(&key).is_none(), "an owner that held entities never claims a section it did not hold");
        let mut everything = whole.clone();
        let nothing = everything.split_off(|_, _| false)?;
        assert!(nothing.section(&key).is_some_and(|section| section.support(b"group", ReaderScopeToken(token), Timestamp(0)) == GroupSupport::default()),
            "a held section's moved share is exact, zero included");

        let mut received = ClearanceIndex::default();
        received.absorb(&moved, true)?;
        received.absorb(&moved, false)?;
        received.absorb(&kept, false)?;
        assert_eq!(at(&received, 0), at(&whole, 0), "giver and receiver together count what the owner counted, once");
        assert_eq!(at(&received, 60), at(&whole, 60));
        Ok(())
    }
}
