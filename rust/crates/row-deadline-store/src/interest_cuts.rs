#[path = "interest_cuts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_cuts_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_cuts_w40_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_value::{coord::Version, error::Result};

use super::{KeyNamespace, RootRef, RowDeadlineIndex, TreeEdits, invalid, strictly_after};

const FORMAT: u32 = 8;

impl RowDeadlineIndex<'_> {
    /// Keeps the slot root as it stands before this write in the slot tree, under the version of a decision on interests.
    /// The pointer and the state it authenticates settle with the same keeper append.
    pub async fn record_interest_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply_slots(roots.slots, root.as_ref(), BTreeMap::from([
            (cut_key(at), Some(encode_cut(roots.slots)?)),
        ]), None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The newest decision on interests at or below the selected exact version.
    pub async fn interest_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<Option<(Version, RowDeadlineRoots)>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let inline = inline_cut(&root)?.filter(|version| interest_cuts_step::inline_visible(version.0, at.0));
        let mut stored: Option<interest_cuts_w40_step::Cut> = None;
        let end = inline.map_or_else(|| KeyNamespace::InterestCut.end(), cut_key);
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..end, self.memory, |row| {
            let at = cut_version(&row.key)?;
            stored = Some((at.0, decode_value(FORMAT, &row.value)?));
            Ok(false)
        }).await?;
        let newest = interest_cuts_w40_step::newest(inline.map(|version| (version.0, roots.slots)), stored);
        Ok(newest.map(|(version, slots)| (Version(version), RowDeadlineRoots { slots, fired: None })))
    }

    /// Keep the newest checkpoint at or below the inclusive floor, and every newer checkpoint.
    pub async fn trim_interest_cuts_below(&self, roots: RowDeadlineRoots, floor: Version) -> Result<RowDeadlineRoots> {
        const BATCH: usize = 256;
        let Some((anchor, _)) = self.interest_cut(roots, floor).await? else { return Ok(roots); };
        let expired = strictly_after(cut_key(anchor))..KeyNamespace::InterestCut.end();
        let mut slots = roots.slots;
        while let Some(root) = self.pages.root(slots).await? {
            let mut edits = TreeEdits::new();
            rtdb_cow_tree::visit(&self.pages, &root, expired.clone(), self.memory, |row| {
                cut_version(&row.key)?;
                edits.insert(row.key, None);
                Ok(interest_cuts_step::more_edits(edits.len(), BATCH))
            }).await?;
            let Some(complete) = interest_cuts_step::trim_batch(edits.len(), BATCH) else { break; };
            // Only the checkpoint directory changes. The inline checkpoint still names the same state.
            slots = self.apply(slots, Some(&root), edits, inline_cut(&root)?).await?;
            if complete { break; }
        }
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn interest_cut_roots(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<[u8; 32]>> {
        let mut checkpoints = BTreeSet::new();
        if let Some(root) = self.pages.root(roots.slots).await? {
            checkpoints.extend(interest_cuts_step::inline_root(inline_cut(&root)?.map(|at| at.0), roots.slots));
            rtdb_cow_tree::visit_prefix(&self.pages, &root, KeyNamespace::InterestCut.key(), self.memory, |row| {
                cut_version(&row.key)?;
                let slots: Option<[u8; 32]> = decode_value(FORMAT, &row.value)?;
                checkpoints.extend(slots);
                Ok(true)
            }).await?;
        }
        Ok(checkpoints)
    }

    /// Whether the index keeps checkpoints and none of them is of the restore `marker` yet.
    pub(super) async fn owes_interest_rewind(&self, roots: RowDeadlineRoots, marker: Version) -> Result<bool> {
        let latest = self.interest_cut(roots, Version(u64::MAX)).await?.map(|(at, _)| at.0);
        Ok(interest_cuts_step::rewind_due(latest, marker.0))
    }
}

pub(super) fn cut_key(at: Version) -> Vec<u8> {
    let mut key = KeyNamespace::InterestCut.key();
    key.extend_from_slice(&interest_cuts_step::directory_word(at.0).to_be_bytes());
    key
}

pub(super) fn encode_cut(root: Option<[u8; 32]>) -> Result<Vec<u8>> {
    encode_value(FORMAT, &root)
}

/// The slot root one checkpoint entry names, `None` where the slots were empty.
pub(super) fn stored_cut(value: &[u8]) -> Result<Option<[u8; 32]>> { decode_value(FORMAT, value) }

/// A rewind binds its checkpoint to the new slot root in the authenticated root descriptor.
/// The next slot mutation freezes that checkpoint as a regular cut entry.
pub(super) fn inline_cut(root: &RootRef) -> Result<Option<Version>> {
    if !interest_cuts_step::inline_present(root.summary.len()) { return Ok(None); }
    let bytes = interest_cuts_step::version_bytes(root.summary.as_slice()).ok_or_else(|| invalid("Invalid inline interest checkpoint version"))?;
    Ok(Some(Version(u64::from_be_bytes(bytes))))
}

fn cut_version(key: &[u8]) -> Result<Version> {
    if !interest_cuts_step::cut_namespace(key.first().copied(), KeyNamespace::InterestCut.byte()) {
        return Err(invalid("Invalid interest checkpoint key"));
    }
    let bytes = key.get(1..).and_then(interest_cuts_step::version_bytes)
        .ok_or_else(|| invalid("Invalid interest checkpoint version"))?;
    Ok(Version(interest_cuts_step::directory_version(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DeadlineStore, RestoredDeadlines, WrittenArmings};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::Db;
    use rtdb_typed_model::submit::interest::InterestRegistry;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    #[tokio::test]
    async fn trimming_retires_more_than_one_batch_of_checkpoints() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let mut roots = RowDeadlineRoots::default();
        for at in 1..=300 {
            roots = index.record_interest_cut(roots, Version(at)).await.unwrap();
        }
        let floor = Version(299);
        let anchor = index.interest_cut(roots, floor).await.unwrap();
        let last = index.interest_cut(roots, Version(300)).await.unwrap();
        let trimmed = index.trim_interest_cuts_below(roots, floor).await.unwrap();
        assert_eq!(index.interest_cut_roots(trimmed).await.unwrap().len(), 2);
        assert!(index.interest_cut(trimmed, Version(298)).await.unwrap().is_none());
        assert_eq!(index.interest_cut(trimmed, floor).await.unwrap(), anchor);
        assert_eq!(index.interest_cut(trimmed, Version(300)).await.unwrap(), last);
    }

    #[tokio::test]
    async fn trimming_can_keep_a_rewind_checkpoint_of_no_interest() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let ended = index.record_interest_cut(RowDeadlineRoots::default(), Version(2)).await.unwrap();
        let marker = Version(3);
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let (rewound, _) = index.stage_rewind(ended, RestoredDeadlines {
            folded: WrittenArmings::default(), interests: InterestRegistry::default(), cut, marker, witnessed_upper: Timestamp(10),
        }).await.unwrap();
        let trimmed = index.trim_interest_cuts_below(rewound, marker).await.unwrap();
        assert_eq!(index.interest_cut_roots(trimmed).await.unwrap(), BTreeSet::from([trimmed.slots.unwrap()]));
        assert_eq!(index.interest_cut(trimmed, marker).await.unwrap(), Some((marker, trimmed)));
        assert!(index.interests(trimmed).await.unwrap().is_empty());
        assert!(index.all_slots(trimmed).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn trimming_keeps_the_floor_anchor_and_the_retained_checkpoint_roots() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let mut roots = RowDeadlineRoots::default();
        let mut checkpoints = Vec::new();
        for (n, at) in [Version(2), Version(4), Version(6), Version(8)].into_iter().enumerate() {
            let mut slots = rtdb_history::row_deadline::Slots::default();
            slots.edit("due", rtdb_history::row_deadline::Edit::Set { at_micros: 5 }, || Uuid::from_u128(n as u128 + 1)).unwrap();
            roots = index.stage_rows(roots, BTreeMap::from([(crate::interests::tests::row(b"a"), slots)])).await.unwrap();
            checkpoints.push(RowDeadlineRoots { fired: None, ..roots });
            roots = index.record_interest_cut(roots, at).await.unwrap();
        }

        assert_eq!(index.trim_interest_cuts_below(roots, Version(1)).await.unwrap(), roots);
        let trimmed = index.trim_interest_cuts_below(roots, Version(5)).await.unwrap();
        assert_eq!(index.trim_interest_cuts_below(trimmed, Version(5)).await.unwrap(), trimmed);
        assert!(index.interest_cut(trimmed, Version(3)).await.unwrap().is_none());
        assert_eq!(index.interest_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        assert_eq!(index.interest_cut(trimmed, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
        assert_eq!(index.interest_cut_roots(roots).await.unwrap().len(), 4);
        let retained = [1, 2, 3].map(|i| checkpoints[i].slots.unwrap());
        assert_eq!(index.interest_cut_roots(trimmed).await.unwrap(), BTreeSet::from(retained));

        // A sweep removes what only the trimmed checkpoint reached.
        let stored = index.list_unreached(trimmed, None, None).await.unwrap();
        index.delete_unreached(stored, trimmed, None).await.unwrap();
        assert!(index.pages.root(checkpoints[0].slots).await.is_err());
        assert_eq!(index.interest_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        assert!(index.inherited(trimmed, Version(5), Version(5)).await.is_ok());
        assert_eq!(index.inherited(trimmed, Version(3), Version(5)).await.unwrap_err().code, crate::errors::CUT_RETIRED,
            "a trimmed checkpoint never reads as a database without interests");

        let latest = index.trim_interest_cuts_below(trimmed, Version(8)).await.unwrap();
        assert_eq!(index.interest_cut_roots(latest).await.unwrap(), BTreeSet::from([retained[2]]));
        assert_eq!(index.interest_cut(latest, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
    }
}
