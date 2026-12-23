//! Removes the row keys that ended deadlines leave in the stored index.
//!
//! Every page is sealed by the secret of its database, which lives as long as the database. So the seal ends the pages of a
//! disposed database and not those of one erased row: a page that names the row still opens, until this sweep deletes it.
//! Lean `RTDB.Erase.SealedCopies.an_erase_that_relies_on_the_seal_leaves_a_readable_page`.
//!
//! A deadline transition copies the pages it changes and leaves the old ones, and a reaction checkpoint keeps the whole
//! slot tree of its version. Both still name every row that had a deadline then, an erased one included.
//! The slot tree at the head never does: the append that erases a row ends its deadlines
//! ([`RowDeadlineIndex::removed`]).
//!
//! A reaction wake names its row's place, and a place can equal the row's key. The erase wakes the reaction too, so a
//! wake on an erased row's place stays until its handler consumes it or its enrollment is withdrawn ([`RowDeadlineIndex::wake_of_erased`]).
//!
//! A sweep needs no clock. It rests on three rules. No page name is used twice. The listing comes before the head moves.
//! Every publisher stages over the roots of one head version and publishes by a compare and swap of that version, in
//! every pool. So an object that was listed before the head moved, and that the moved head does not reach, was
//! staged for a version that can no longer be published (Lean `RTDB.Erase.DeadlineSweep`).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::cow_page::{PageDigest, RootRef, Row};
use rtdb_history::row_deadline::{KeyNamespace, RowAddress, RowRange, Slots};
use rtdb_keys::lineage::ErasedPlaces;
use rtdb_log::deadline::{KeptHistory, RowDeadlineRoots, UnreadHead};
use rtdb_store::value_envelope::decode_value;
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_value::{coord::Version, error::Result, id::TableRef};
use uuid::Uuid;

use super::{
    NAMED_SLOT_FORMAT, ROW_DEADLINE_SLOT_FORMAT, RowDeadlineIndex, TreeEdits, prefix_keys,
    reaction_cuts::{cut_key, encode_cut, inline_cut, stored_cut},
};

/// The stored objects of one database's index, listed before its head was moved.
pub struct StoredIndex(Vec<String>);

/// The wakes one bounded search of the head found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandingWakes {
    pub enrollments: BTreeSet<Uuid>,
    /// Whether the search read every slot it was asked for.
    pub whole: bool,
}

/// The enrollment of the slot `row`, where its wake covers no change past `erased` and names one of `places`.
fn wake_on(row: &Row, erased: Version, places: &ErasedPlaces) -> Result<Option<Uuid>> {
    let (address, slots): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
    if slots.wake_observed_through().is_some_and(|through| through <= erased.0) {
        return Ok(ReactionAddress::parts(&address.row_key)
            .filter(|(place, _)| places.names(&address.table, place)).map(|(_, enrollment)| enrollment));
    }
    Ok(None)
}

impl RowDeadlineIndex<'_> {
    /// Lists every page and root, before the caller moves the head.
    pub async fn list_stored(&self) -> Result<StoredIndex> {
        Ok(StoredIndex(self.pages.objects.list_all(&format!("{}/", self.pages.prefix)).await?))
    }

    /// Takes the application rows out of every reaction checkpoint at or below `through`. Only reaction state is read
    /// from a checkpoint, and no restore selects a version below the oldest kept root, so nothing readable is lost.
    pub async fn scrub_reaction_cuts(&self, roots: RowDeadlineRoots, through: Version) -> Result<RowDeadlineRoots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots) };
        let mut edits = TreeEdits::new();
        for (key, checkpoint) in self.cuts_through(&root, through).await? {
            let Some((base, rows)) = self.checkpoint_rows(checkpoint).await? else { continue };
            let scrubbed = self.apply(Some(checkpoint), Some(&base), rows, None).await?;
            edits.insert(key, Some(encode_cut(scrubbed)?));
        }
        if edits.is_empty() { return Ok(roots); }
        // Only the checkpoint directory changes. The inline checkpoint still names the same state.
        let slots = self.apply(roots.slots, Some(&root), edits, inline_cut(&root)?).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// Whether [`Self::scrub_reaction_cuts`] has work, for a head that can take no further change.
    pub async fn owes_scrub(&self, roots: RowDeadlineRoots, through: Version) -> Result<bool> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(false) };
        for (_, checkpoint) in self.cuts_through(&root, through).await? {
            if self.checkpoint_rows(checkpoint).await?.is_some() { return Ok(true); }
        }
        Ok(false)
    }

    /// The enrollment of a wake that still names an erased row's place, in the head's slots or in a checkpoint at or below
    /// the oldest kept root. `places` are those of the rows the erase ended, compared by their keyed digest.
    ///
    /// The erase is a change of its row's place, so a wake whose newest change lies past it covers a later one: a row the
    /// erase does not cover had the place then. A wake a newer checkpoint holds was already outstanding at the newest one
    /// at or below the oldest kept root, which reflects the erase, so the newer ones need no search.
    pub async fn wake_of_erased(&self, roots: RowDeadlineRoots, kept: KeptHistory, places: &ErasedPlaces) -> Result<Option<Uuid>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None) };
        if let Some(found) = self.wake_in(&root, kept.erased, places).await? { return Ok(Some(found)); }
        for (_, checkpoint) in self.cuts_through(&root, kept.oldest).await? {
            let base = self.pages.root_at(PageDigest(checkpoint)).await?;
            if let Some(found) = self.wake_in(&base, kept.erased, places).await? { return Ok(Some(found)); }
        }
        Ok(None)
    }

    async fn wake_in(&self, root: &RootRef, erased: Version, places: &ErasedPlaces) -> Result<Option<Uuid>> {
        let mut found = None;
        let rows = RowRange { table: None, start: &[], end: None }.fired_keys();
        rtdb_cow_tree::visit(&self.pages, root, rows, self.memory, |row| {
            found = wake_on(&row, erased, places)?;
            Ok(found.is_none())
        }).await?;
        Ok(found)
    }

    /// The enrollments whose wake stands in the slots of `roots` now, by the rule of [`Self::wake_of_erased`]. It searches only
    /// `tables`, and ends after `rows` slots or `most` enrollments. No checkpoint is searched.
    pub async fn standing_wakes(
        &self, roots: RowDeadlineRoots, erased: Version, places: &ErasedPlaces, tables: &BTreeSet<TableRef>, rows: usize, most: usize,
    ) -> Result<StandingWakes> {
        let mut found = StandingWakes { enrollments: BTreeSet::new(), whole: true };
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(found) };
        let mut left = rows;
        for table in tables {
            let slots = RowRange { table: Some(table), start: &[], end: None }.fired_keys();
            rtdb_cow_tree::visit(&self.pages, &root, slots, self.memory, |row| {
                if left == 0 || found.enrollments.len() == most {
                    found.whole = false;
                    return Ok(false);
                }
                left -= 1;
                found.enrollments.extend(wake_on(&row, erased, places)?);
                Ok(true)
            }).await?;
            if !found.whole { break; }
        }
        Ok(found)
    }

    async fn cuts_through(&self, root: &RootRef, through: Version) -> Result<Vec<(Vec<u8>, [u8; 32])>> {
        let mut cuts = Vec::new();
        rtdb_cow_tree::visit(&self.pages, root, cut_key(through)..KeyNamespace::ReactionCut.end(), self.memory, |row| {
            if let Some(slots) = stored_cut(&row.value)? { cuts.push((row.key, slots)); }
            Ok(true)
        }).await?;
        Ok(cuts)
    }

    /// The deletions of `checkpoint`'s application rows and automatic expiries, `None` where it holds none.
    async fn checkpoint_rows(&self, checkpoint: [u8; 32]) -> Result<Option<(RootRef, TreeEdits)>> {
        let base = self.pages.root_at(PageDigest(checkpoint)).await?;
        let mut edits = TreeEdits::new();
        let rows = RowRange { table: None, start: &[], end: None }.fired_keys();
        rtdb_cow_tree::visit(&self.pages, &base, rows, self.memory, |row| {
            let (address, _): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            if ReactionAddress::parts(&address.row_key).is_none() { edits.insert(row.key, None); }
            Ok(true)
        }).await?;
        rtdb_cow_tree::visit(&self.pages, &base, prefix_keys(KeyNamespace::NamedSlot.key()), self.memory, |row| {
            let (address, _): (RowAddress, String) = decode_value(NAMED_SLOT_FORMAT, &row.value)?;
            if ReactionAddress::parts(&address.row_key).is_none() { edits.insert(row.key, None); }
            Ok(true)
        }).await?;
        for namespace in [KeyNamespace::AutomaticByTime, KeyNamespace::AutomaticByRow] {
            rtdb_cow_tree::visit(&self.pages, &base, prefix_keys(namespace.key()), self.memory, |row| {
                edits.insert(row.key, None);
                Ok(true)
            }).await?;
        }
        Ok((!edits.is_empty()).then_some((base, edits)))
    }

    /// Deletes every listed object that `live` and `retained` do not reach, once the head moved after the listing.
    ///
    /// A root is kept while its page is reached: a later transition can shrink a tree back to exactly that root, and
    /// then finds it stored.
    ///
    /// Answers the keys of the unreached roots whose bytes are damaged. Nothing says which page such a root names, so it
    /// stays, and everything else goes. A root names a page and no row, so it keeps no copy of an ended deadline.
    pub async fn delete_unreached(
        &self, stored: StoredIndex, live: RowDeadlineRoots, retained: Option<[u8; 32]>,
    ) -> Result<BTreeSet<String>> {
        let mut roots = self.reaction_cut_roots(live).await?;
        roots.extend(self.reaction_cut_roots(RowDeadlineRoots { slots: retained, fired: None }).await?);
        roots.extend([live.slots, live.fired, retained].into_iter().flatten());
        let mut references = Vec::with_capacity(roots.len());
        // The secret opens what stays, so it goes only with the whole index.
        let mut kept = BTreeSet::from([self.pages.secret_key()]);
        for root in roots.into_iter().map(PageDigest) {
            references.push(self.pages.root_at(root).await?);
            kept.insert(self.pages.key(root, "roots"));
        }
        kept.extend(rtdb_cow_tree::reachable_many(&self.pages, references).await?.iter().map(|page| self.pages.page_key(page.address)));
        let pages = format!("{}/pages/", self.pages.prefix);
        let mut damaged = BTreeSet::new();
        for key in stored.0.iter().filter(|key| !kept.contains(*key)) {
            if !key.starts_with(&pages) {
                let Some((bytes, _)) = self.pages.objects.get_tagged(key).await? else { continue };
                // A secret that does not answer ends the sweep here, so what fails below is the root itself.
                let keys = self.pages.subkeys().await?;
                match keys.open(&self.pages.root_place(), bytes).and_then(|root| RootRef::decode(&root)) {
                    Ok(root) if kept.contains(&self.pages.page_key(root.address)) => continue,
                    Ok(_) => {}
                    Err(_) => {
                        damaged.insert(key.clone());
                        continue;
                    }
                }
            }
            self.pages.objects.delete(key).await?;
        }
        Ok(damaged)
    }

    /// Deletes the whole index of a database whose head can name none of it again. `_ended` is what says so.
    ///
    /// The secret goes first, so that nothing left by a stop halfway opens. A fork that is still being born reads the index of
    /// its parent, and the caller waits for it before it comes here.
    pub async fn delete_all(&self, _ended: UnreadHead) -> Result<()> {
        self.pages.objects.delete(&self.pages.secret_key()).await?;
        for key in self.list_stored().await?.0 { self.pages.objects.delete(&key).await?; }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::Edit;
    use crate::DeadlineStore;
    use rtdb_store::register::Db;

    fn row(key: &[u8]) -> RowAddress { RowAddress { table: TableRef::new("public", "holds"), row_key: key.to_vec() } }

    fn armed(event: u128) -> Slots {
        let mut slots = Slots::default();
        slots.edit("expire", Edit::Set { at_micros: 5_000 }, || Uuid::from_u128(event)).unwrap();
        slots
    }

    /// Whether an object of the index names `key` once it is opened. None of them does while it is sealed.
    async fn stores(index: &RowDeadlineIndex<'_>, key: &[u8]) -> bool {
        let keys = index.pages.subkeys().await.unwrap();
        let mut found = false;
        for name in index.list_stored().await.unwrap().0 {
            let (sealed, _) = index.pages.objects.get_tagged(&name).await.unwrap().unwrap();
            assert!(!sealed.windows(key.len()).any(|part| part == key), "a stored object names a row in plain");
            if name == index.pages.secret_key() { continue; }
            let place = if name.contains("/pages/") { name } else { index.pages.root_place() };
            found |= keys.open(&place, sealed).unwrap().windows(key.len()).any(|part| part == key);
        }
        found
    }

    /// The erased row's key leaves the store with the superseded pages and the scrubbed checkpoint, and the rows the head
    /// still names stay readable.
    #[tokio::test]
    async fn no_stored_object_names_an_ended_row_after_the_sweep() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let (gone, kept) = (row(b"erased-row-key"), row(b"kept-row-key"));
        let armed_roots = index.stage_rows(
            RowDeadlineRoots::default(), BTreeMap::from([(gone.clone(), armed(1)), (kept.clone(), armed(2))]),
        ).await.unwrap();
        let checkpointed = index.record_reaction_cut(armed_roots, Version(3)).await.unwrap();
        let ended = index.stage_rows(checkpointed, BTreeMap::from([(gone.clone(), Slots::default())])).await.unwrap();
        assert!(stores(&index, b"erased-row-key").await);

        let live = index.scrub_reaction_cuts(ended, Version(9)).await.unwrap();
        assert!(!index.owes_scrub(live, Version(9)).await.unwrap());
        let stored = index.list_stored().await.unwrap();
        assert!(index.delete_unreached(stored, live, None).await.unwrap().is_empty());

        assert!(!stores(&index, b"erased-row-key").await);
        assert_eq!(index.slots(live, &kept).await.unwrap(), armed(2));
        assert_eq!(index.reaction_cut(live, Version(9)).await.unwrap().unwrap().0, Version(3));
    }

    #[tokio::test]
    async fn a_superseded_root_that_does_not_open_is_named_and_holds_nothing_else() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let (gone, kept) = (row(b"erased-row-key"), row(b"kept-row-key"));
        let armed_roots = index.stage_rows(
            RowDeadlineRoots::default(), BTreeMap::from([(gone.clone(), armed(1)), (kept.clone(), armed(2))]),
        ).await.unwrap();
        let live = index.stage_rows(armed_roots, BTreeMap::from([(gone, Slots::default())])).await.unwrap();
        let damaged = index.pages.key(PageDigest(armed_roots.slots.unwrap()), "roots");
        index.pages.objects.delete(&damaged).await.unwrap();
        index.pages.objects.create(&damaged, bytes::Bytes::from_static(b"damaged")).await.unwrap();

        for _ in 0..2 {
            let stored = index.list_stored().await.unwrap();
            assert_eq!(index.delete_unreached(stored, live, None).await.unwrap(), BTreeSet::from([damaged.clone()]));
            assert!(index.list_stored().await.unwrap().0.contains(&damaged));
        }
        index.pages.objects.delete(&damaged).await.unwrap();
        assert!(!stores(&index, b"erased-row-key").await, "the damaged root kept no page of the erased row");
        assert_eq!(index.slots(live, &kept).await.unwrap(), armed(2));
    }

    /// An object staged after the listing belongs to a publication the moved head can still accept, so it stays.
    #[tokio::test]
    async fn a_transition_staged_after_the_listing_survives_the_sweep() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let live = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"a"), armed(1))])).await.unwrap();
        let stored = index.list_stored().await.unwrap();
        let staged = index.stage_rows(live, BTreeMap::from([(row(b"b"), armed(2))])).await.unwrap();
        index.delete_unreached(stored, live, None).await.unwrap();
        assert_eq!(index.slots(staged, &row(b"b")).await.unwrap(), armed(2));
        assert_eq!(index.slots(staged, &row(b"a")).await.unwrap(), armed(1));
    }

    /// A wake on an erased row's place holds the review until it is consumed, in the head and in the checkpoint a restore
    /// could return to. A wake for a later change does not, and neither does an older wake on any other place or table.
    #[tokio::test]
    async fn a_wake_at_or_before_the_erase_holds_the_review_until_no_kept_root_has_it() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let enrollment = Uuid::from_u128(7);
        let place = |name: &[u8]| ReactionAddress::new(TableRef::new("public", "holds"), name, enrollment).unwrap().row().clone();
        let wake = |at: u64, event: u128| {
            let mut slots = Slots::default();
            slots.observe_reaction(at, || Uuid::from_u128(event)).unwrap();
            slots
        };
        let kept = |oldest, erased| KeptHistory { oldest: Version(oldest), erased: Version(erased) };
        let keys = rtdb_keys::memory::lineage_keys();
        let ended = |table: &str, place: &[u8]| {
            let table = TableRef::new("public", table);
            let place = keys.change_place(&table, place);
            ErasedPlaces::of(keys.clone(), [(table, place)])
        };
        let erased = ended("holds", b"erased-place");
        let woken = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(place(b"erased-place"), wake(5, 1))])).await.unwrap();
        let woken = index.record_reaction_cut(woken, Version(5)).await.unwrap();
        assert_eq!(index.wake_of_erased(woken, kept(5, 5), &erased).await.unwrap(), Some(enrollment));
        assert_eq!(index.wake_of_erased(woken, kept(4, 4), &erased).await.unwrap(), None, "the change lies past that erase");
        for elsewhere in [ended("holds", b"other-place"), ended("others", b"erased-place")] {
            assert_eq!(index.wake_of_erased(woken, kept(5, 5), &elsewhere).await.unwrap(), None);
        }
        let tables = BTreeSet::from([TableRef::new("public", "holds")]);
        let standing = async |roots: RowDeadlineRoots, erased: &ErasedPlaces, rows: usize, most: usize| {
            index.standing_wakes(roots, Version(5), erased, &tables, rows, most).await.unwrap()
        };
        let named = |whole| StandingWakes { enrollments: BTreeSet::from([enrollment]), whole };
        let none = |whole| StandingWakes { enrollments: BTreeSet::new(), whole };
        assert_eq!(standing(woken, &erased, 1, 1).await, named(true));
        assert_eq!(standing(woken, &erased, 0, 1).await, none(false), "a search that ends early says so");
        assert_eq!(standing(woken, &ended("holds", b"other-place"), 1, 1).await, none(true));
        let unrecorded = ErasedPlaces::unrecorded(keys.clone());
        assert_eq!(index.wake_of_erased(woken, kept(5, 5), &unrecorded).await.unwrap(), Some(enrollment), "nothing says which rows ended");

        let consumed = index.stage_rows(woken, BTreeMap::from([
            (place(b"erased-place"), Slots::default()), (place(b"other-place"), wake(8, 2)),
        ])).await.unwrap();
        let consumed = index.record_reaction_cut(consumed, Version(8)).await.unwrap();
        assert_eq!(index.wake_of_erased(consumed, kept(6, 5), &erased).await.unwrap(), Some(enrollment), "a restore to version 6 delivers it");
        assert_eq!(standing(consumed, &erased, 2, 1).await, none(true), "only the head is searched");
        let trimmed = index.trim_reaction_cuts_below(consumed, Version(8)).await.unwrap();
        assert_eq!(index.wake_of_erased(trimmed, kept(8, 5), &erased).await.unwrap(), None);
        let stored = index.list_stored().await.unwrap();
        index.delete_unreached(stored, trimmed, None).await.unwrap();
        assert!(!stores(&index, b"erased-place").await);
    }
}
