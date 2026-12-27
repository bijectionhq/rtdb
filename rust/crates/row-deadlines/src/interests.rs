//! The declared change interests of a database, stored beside the slots of its rows.
//!
//! Each interest has one entry, under the address of its deadline, and one slot on the row of that deadline. The edit of a row's
//! slots also edits the entries, so an entry goes in the tree edit that ends its slot, and no slot of an interest stands without
//! its entry.

use rtdb_cow_tree::cow_page::RootRef;
use rtdb_history::row_deadline::{KeyNamespace, RowAddress, Slots, row_prefix};
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_typed_model::submit::{
    interest::{DeclaredInterest, InterestRegistry, MAX_DATABASE_INTERESTS}, Key, RowDeadlineAddress,
};
use rtdb_value::{coord::Version, error::Result};

use super::{RowDeadlineIndex, TreeEdits, invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interests_w40_step;
use interests_w40_step::EntryStep;

const FORMAT: u32 = 1;

/// The interests as a commit at `at` leaves them.
#[derive(Clone, Copy)]
pub struct DecidedInterests<'a> {
    pub at: Version,
    pub registry: &'a InterestRegistry,
}

impl RowDeadlineIndex<'_> {
    /// Every interest that stands at `roots`.
    pub async fn interests(&self, roots: RowDeadlineRoots) -> Result<InterestRegistry> {
        match self.pages.root(roots.slots).await? {
            Some(root) => self.registry_of(&root).await,
            None => Ok(InterestRegistry::default()),
        }
    }

    /// Every interest that stood at `at`, from the newest checkpoint at or below it.
    pub async fn interests_at(&self, roots: RowDeadlineRoots, at: Version) -> Result<InterestRegistry> {
        match self.interest_cut(roots, at).await? {
            Some((_, cut)) => self.interests(cut).await,
            None => Ok(InterestRegistry::default()),
        }
    }

    async fn registry_of(&self, root: &RootRef) -> Result<InterestRegistry> {
        let mut declared = Vec::new();
        rtdb_cow_tree::visit_prefix(&self.pages, root, KeyNamespace::Interest.key(), self.memory, |row| {
            let entry: DeclaredInterest = decode_value(FORMAT, &row.value)?;
            let deadline = &entry.interest.deadline;
            if interest_key(&deadline.row(), &deadline.role) != row.key { return Err(invalid("An interest differs from its address")); }
            declared.push(entry);
            if interests_w40_step::is_beyond(declared.len(), MAX_DATABASE_INTERESTS) { return Err(invalid("The deadline index holds too many interests")); }
            Ok(true)
        }).await?;
        InterestRegistry::new(declared)
    }
}

/// Edits the entries of the interests of `row` as its slots go from `before` to `next`, and answers whether one changed.
/// `decided` holds the entries of the interests that the commit leaves. Only a decision on interests can change one.
pub(super) fn edit_interests(
    row: &RowAddress, before: &Slots, next: &Slots, decided: Option<&InterestRegistry>, edits: &mut TreeEdits,
) -> Result<bool> {
    let mut changed = end_interests(row, before, next, edits);
    for role in next.interests() {
        changed |= edit_interest(row, role, before.keeps_interest(role), decided, edits)?;
    }
    if interests_w40_step::is_unasked(changed, decided.is_some()) { return Err(invalid("A write that decided no interest ends one")); }
    Ok(changed)
}

/// Ends the entry of each interest whose slot goes, and answers whether there was one.
fn end_interests(row: &RowAddress, before: &Slots, next: &Slots, edits: &mut TreeEdits) -> bool {
    let mut ended = false;
    for role in before.interests().filter(|role| !next.keeps_interest(role)) {
        edits.insert(interest_key(row, role), None);
        ended = true;
    }
    ended
}

/// Edits the entry of the interest that has the slot `role` after the commit, and answers whether it changed. `kept` says that
/// the slot was there before.
fn edit_interest(
    row: &RowAddress, role: &str, kept: bool, decided: Option<&InterestRegistry>, edits: &mut TreeEdits,
) -> Result<bool> {
    let address = RowDeadlineAddress {
        key: Key { table: row.table.clone(), bytes: row.row_key.clone().into() }, role: role.to_owned(),
    };
    let entry = decided.and_then(|registry| registry.get(&address));
    match (interests_w40_step::entry_step(entry.is_some(), decided.is_some(), kept), entry) {
        (EntryStep::Write, Some(entry)) => {
            edits.insert(interest_key(row, role), Some(encode_value(FORMAT, entry)?));
            Ok(true)
        }
        (EntryStep::Keep, _) => Ok(false),
        (EntryStep::Write | EntryStep::Missing, _) => Err(invalid("The slot of an interest has no entry")),
    }
}

fn interest_key(row: &RowAddress, role: &str) -> Vec<u8> {
    let mut key = KeyNamespace::Interest.retag(row_prefix(row));
    key.extend_from_slice(role.as_bytes());
    key
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::Slot;
    use rtdb_store::register::Db;
    use rtdb_typed_model::{model::TableName, submit::interest::ChangeInterest};
    use rtdb_value::{coord::{Cut, TimedCut}, id::TableRef, place::row_key, timestamp::Timestamp};
    use uuid::Uuid;

    use crate::{ChildBirth, DeadlineStore, DeadlineTransition, InheritedDeadlines, RestoredDeadlines, WrittenArmings};

    pub fn row(name: &[u8]) -> RowAddress { RowAddress { table: TableRef::new("app", "watches"), row_key: row_key(b"p", name) } }

    /// The interest on `row` in every change of one table.
    pub fn declared(row: &RowAddress) -> DeclaredInterest {
        let deadline = RowDeadlineAddress { key: Key { table: row.table.clone(), bytes: row.row_key.clone().into() }, role: "changed".into() };
        DeclaredInterest {
            principal: [1; 32], interest: ChangeInterest { deadline, table: TableName::new("app", "jobs").unwrap(), places: None },
        }
    }

    pub fn registry(rows: &[&RowAddress]) -> InterestRegistry { InterestRegistry::new(rows.iter().map(|row| declared(row))).unwrap() }

    fn kept() -> Slots {
        let mut slots = Slots::default();
        slots.declare_interest("changed").unwrap();
        slots
    }

    async fn stage(
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, rows: &[(&RowAddress, Slots)], at: u64, registry: &InterestRegistry,
    ) -> RowDeadlineRoots {
        let changes: BTreeMap<_, _> = rows.iter().map(|(row, slots)| ((*row).clone(), slots.clone())).collect();
        let decided = DecidedInterests { at: Version(at), registry };
        index.stage_slots(roots, changes, DeadlineTransition::Transaction, Some(decided)).await.unwrap().0
    }

    #[tokio::test]
    async fn an_interest_goes_with_its_slot_and_each_decision_keeps_the_interests_of_its_version() {
        let (objects, memory) = (DeadlineStore::in_memory(), MemoryBudget::new(1 << 22));
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let (one, two) = (row(b"one"), row(b"two"));
        let both = registry(&[&one, &two]);
        let roots = stage(&index, RowDeadlineRoots::default(), &[(&one, kept()), (&two, kept())], 2, &both).await;
        assert_eq!(index.interests(roots).await.unwrap(), both);
        assert!(index.stage_rows(roots, BTreeMap::from([(one.clone(), Slots::default())])).await.is_err(),
            "a write that decides no interest ends none");

        let left = registry(&[&two]);
        let ended = stage(&index, roots, &[(&one, Slots::default())], 4, &left).await;
        assert_eq!(index.interests(ended).await.unwrap(), left);
        for (at, held) in [(1, InterestRegistry::default()), (2, both.clone()), (3, both), (4, left.clone()), (9, left)] {
            assert_eq!(index.interests_at(ended, Version(at)).await.unwrap(), held, "at {at}");
        }
        assert!(index.stage_slots(ended, BTreeMap::from([(one, kept())]), DeadlineTransition::Transaction,
            Some(DecidedInterests { at: Version(5), registry: &registry(&[&two]) })).await.is_err(), "a slot needs its entry");
    }

    #[tokio::test]
    async fn an_observed_change_leaves_the_interests_and_their_checkpoints_as_they_are() {
        let (objects, memory) = (DeadlineStore::in_memory(), MemoryBudget::new(1 << 22));
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let watch = row(b"one");
        let held = registry(&[&watch]);
        let roots = stage(&index, RowDeadlineRoots::default(), &[(&watch, kept())], 2, &held).await;
        let mut slots = kept();
        slots.observe_interest("changed", || Uuid::from_u128(7)).unwrap();
        let armed = index.stage_rows(roots, BTreeMap::from([(watch, slots)])).await.unwrap();
        assert_eq!(index.interests(armed).await.unwrap(), held);
        assert_eq!(index.interest_cut(armed, Version(9)).await.unwrap().unwrap().0, Version(2));
    }

    #[tokio::test]
    async fn a_restore_arms_the_interests_of_its_cut_again_and_ends_the_later_ones() {
        let (objects, memory) = (DeadlineStore::in_memory(), MemoryBudget::new(1 << 22));
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let (withdrawn, later) = (row(b"withdrawn"), row(b"later"));
        let at_cut = registry(&[&withdrawn]);
        let roots = stage(&index, RowDeadlineRoots::default(), &[(&withdrawn, kept())], 2, &at_cut).await;
        let roots = stage(&index, roots, &[(&withdrawn, Slots::default()), (&later, kept())], 4, &registry(&[&later])).await;

        let restored = RestoredDeadlines {
            folded: WrittenArmings::default(), interests: index.interests_at(roots, Version(3)).await.unwrap(),
            cut: TimedCut { basis: Cut::new([1; 16], 3), system_time: Timestamp(5) }, marker: Version(6), witnessed_upper: Timestamp(9),
        };
        let (rewound, slots) = index.stage_rewind(roots, restored.clone()).await.unwrap();
        assert_eq!(index.interests(rewound).await.unwrap(), at_cut);
        assert_eq!(slots.keys().collect::<Vec<_>>(), [&withdrawn]);
        assert!(matches!(slots[&withdrawn].get("changed"), Some(Slot::Armed(_))), "the handler looks again at what it did after the cut");
        assert_eq!(index.stage_rewind(rewound, restored).await.unwrap().0, rewound, "a repeated restore changes nothing");
        assert_eq!(index.interests_at(rewound, Version(5)).await.unwrap(), registry(&[&later]));
        assert_eq!(index.interests_at(rewound, Version(6)).await.unwrap(), at_cut);
    }

    #[tokio::test]
    async fn a_continuing_child_arms_each_interest_of_its_cut_and_a_branch_has_none() {
        let (objects, memory) = (DeadlineStore::in_memory(), MemoryBudget::new(1 << 22));
        let parent = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(2)));
        let watch = row(b"one");
        let held = registry(&[&watch]);
        let roots = stage(&parent, RowDeadlineRoots::default(), &[(&watch, kept())], 2, &held).await;
        let roots = stage(&parent, roots, &[(&watch, Slots::default())], 6, &InterestRegistry::default()).await;
        let inherited = parent.inherited(roots, Version(4), Version(2)).await.unwrap();
        let inherited = InheritedDeadlines::decode(&inherited.encode().unwrap()).unwrap();
        let birth = ChildBirth { child: Db(Uuid::from_u128(2)), root: [7; 32], at: Version(4) };
        let born = child.stage_continued_birth(&inherited, WrittenArmings::default(), birth).await.unwrap();
        assert_eq!(child.interests(born).await.unwrap(), held);
        assert_eq!(child.interests_at(born, Version(4)).await.unwrap(), held);
        assert!(matches!(child.slots(born, &watch).await.unwrap().get("changed"), Some(Slot::Armed(_))));
        let branch = child.stage_branch_birth(Version(4)).await.unwrap();
        assert!(child.interests(branch).await.unwrap().is_empty());
    }
}
