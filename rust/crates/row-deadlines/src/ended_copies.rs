//! Removes the row keys that ended deadlines leave in the stored index.
//!
//! Every page is sealed by the secret of its database, which lives as long as the database. So the seal ends the pages of a
//! disposed database and not those of one erased row: a page that names the row still opens, until this sweep deletes it.
//! Lean `RTDB.Erase.SealedCopies.an_erase_that_relies_on_the_seal_leaves_a_readable_page`.
//!
//! A deadline transition copies the pages it changes and leaves the old ones, and a reaction checkpoint keeps the whole
//! slot tree of its version. Both still name every row that had a deadline then, an erased one included.
//! The slot tree at the head never does: the append that takes the last version of a row ends its deadlines
//! ([`RowDeadlineIndex::removed`], [`rtdb_history::row_deadline::removal::names_row`]).
//!
//! A reaction wake names its row's place, and a place can equal the row's key. The erase wakes the reaction too, so a
//! wake on an erased row's place stays until its handler consumes it or its enrollment is withdrawn ([`RowDeadlineIndex::wake_of_erased`]).
//!
//! A sweep needs no clock. It rests on three rules. No page name is used twice. The listing comes before the head moves.
//! Every publisher stages over the roots of one head version and publishes by a compare and swap of that version, in
//! every pool. So an object that was listed before the head moved, and that the moved head does not reach, was
//! staged for a version that can no longer be published (Lean `RTDB.Erase.DeadlineSweep`).

#[path = "ended_copies_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_copies_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::{StreamExt, TryStreamExt};
use rtdb_budget::memory::MemoryReservation;
use rtdb_format::cow_page::{PageDigest, RootRef, Row};
use rtdb_history::row_deadline::{KeyNamespace, RowAddress, RowRange, Slots};
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows};
use rtdb_log::deadline::{KeptHistory, RowDeadlineRoots, UnreadHead};
use rtdb_store::{register::{self, ListContinuation, ListingWalk, Tag}, value_envelope::decode_value};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_value::{coord::Version, error::Result, id::TableRef};
use uuid::Uuid;

use super::{
    EXPIRY_DEADLINE_FORMAT, ExpiryDeadline, NAMED_SLOT_FORMAT, ROW_DEADLINE_SLOT_FORMAT, RowDeadlineIndex, TreeEdits, automatic_prefix,
    removable_key, table_prefix,
    reaction_cuts::{cut_key, encode_cut, inline_cut, stored_cut},
    stored::{CONCURRENT, LISTED_BYTES, LIST_PAGE, Named, ROUND, Stored},
};

/// Stored objects of one database's index that its head did not name, listed before the head was moved.
pub struct StoredIndex {
    objects: Vec<(Stored, Tag)>,
    /// The keys below the index's name that no writer of it gives.
    unknown: BTreeSet<String>,
    next: Option<ListContinuation>,
    of: (RowDeadlineRoots, Option<[u8; 32]>),
    named: Named,
    _held: Arc<MemoryReservation>,
}

/// What one round of deletes left.
pub struct Unreached {
    /// The keys that do not open, or that no writer gives. They stay.
    pub damaged: BTreeSet<String>,
    /// Where the listing goes on. `None` once it is whole.
    pub next: Option<ListContinuation>,
}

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
    /// Lists pages and roots from `from` on, before the caller moves the head, until the listing ends or holds [`ROUND`] objects.
    /// It leaves out what `live` and `retained` name, so its size does not grow with what the head keeps.
    pub async fn list_unreached(
        &self, live: RowDeadlineRoots, retained: Option<[u8; 32]>, from: Option<&ListContinuation>,
    ) -> Result<StoredIndex> {
        let named = self.named_by(live, retained).await?;
        let (prefix, secret) = (format!("{}/", self.pages.prefix), self.pages.secret_key());
        let (mut objects, mut unknown) = (Vec::new(), BTreeSet::new());
        let mut walk = register::resume(from.cloned())?;
        while ended_copies_step::list_more(objects.len(), ROUND) && let Some(after) = walk.asks() {
            let (page, more) = self.pages.objects.scan_page(&prefix, after, LIST_PAGE).await?;
            register::advance(&mut walk, more, &prefix)?;
            for tag in page {
                self.record_tag(tag, &secret, &named, &mut objects, &mut unknown);
            }
        }
        let next = walk.asks().flatten().cloned();
        let held = self.memory.reserve(ended_copies_step::listing_bytes(objects.len(), LISTED_BYTES))?;
        Ok(StoredIndex { objects, unknown, next, of: (live, retained), named, _held: held })
    }

    fn record_tag(&self, tag: Tag, secret: &str, named: &Named, objects: &mut Vec<(Stored, Tag)>, unknown: &mut BTreeSet<String>) {
        let key = tag.key();
        match self.pages.stored(key) {
            Some(object) if named.names(object) => {}
            Some(object) => objects.push((object, tag)),
            None if key == secret => {}
            None => { unknown.insert(key.to_owned()); }
        }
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

    /// Whether a slot in `roots` is a deadline of a row that `erased` names.
    pub async fn deadline_of(&self, roots: RowDeadlineRoots, erased: &ErasedRows) -> Result<bool> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(false) };
        let mut found = false;
        for table in erased.tables() {
            let slots = RowRange { table: Some(table), start: &[], end: None }.fired_keys();
            rtdb_cow_tree::visit(&self.pages, &root, slots, self.memory, |row| {
                let (address, _): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
                let reaction = ReactionAddress::parts(&address.row_key).is_some();
                found = ended_copies_step::deadline_matches(reaction, erased.names(&address.table, &address.row_key));
                Ok(!found)
            }).await?;
            if found { return Ok(true); }
        }
        Ok(false)
    }

    /// The expiries in `roots` of the rows that `erased` names. Where nothing tells which rows were erased, one expiry answers
    /// for them all.
    pub async fn expiries_of(&self, roots: RowDeadlineRoots, erased: Option<&ErasedRows>) -> Result<BTreeSet<ExpiryDeadline>> {
        let mut found = BTreeSet::new();
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(found) };
        let prefixes: Vec<_> = match erased {
            Some(erased) => erased.tables().map(|table| automatic_prefix(table_prefix(table))).collect(),
            None => vec![KeyNamespace::AutomaticByRow.key()],
        };
        for prefix in prefixes {
            rtdb_cow_tree::visit_prefix(&self.pages, &root, prefix, self.memory, |row| {
                let deadline: ExpiryDeadline = decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)?;
                let named = erased.map(|rows| rows.names(&deadline.row.table, &deadline.row.row_key));
                if ended_copies_step::include_expiry(named) { found.insert(deadline); }
                Ok(ended_copies_step::visit_expiries(erased.is_some(), !found.is_empty()))
            }).await?;
        }
        Ok(found)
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
                let Some(remaining) = ended_copies_step::take_slot(left, found.enrollments.len(), most) else {
                    found.whole = false;
                    return Ok(false);
                };
                left = remaining;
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
            if ended_copies_step::application_row(ReactionAddress::parts(&address.row_key).is_some()) { edits.insert(row.key, None); }
            Ok(true)
        }).await?;
        rtdb_cow_tree::visit_prefix(&self.pages, &base, KeyNamespace::NamedSlot.key(), self.memory, |row| {
            let (address, _): (RowAddress, String) = decode_value(NAMED_SLOT_FORMAT, &row.value)?;
            if ended_copies_step::application_row(ReactionAddress::parts(&address.row_key).is_some()) { edits.insert(row.key, None); }
            Ok(true)
        }).await?;
        for namespace in [KeyNamespace::AutomaticByTime, KeyNamespace::AutomaticByRow] {
            rtdb_cow_tree::visit_prefix(&self.pages, &base, namespace.key(), self.memory, |row| {
                edits.insert(row.key, None);
                Ok(true)
            }).await?;
        }
        Ok((!edits.is_empty()).then_some((base, edits)))
    }

    /// Deletes every listed object that `live` and `retained` do not reach, once the head moved after the listing.
    ///
    /// Answers the unreached roots whose bytes are damaged. Nothing says which page such a root names, so it stays, and
    /// everything else goes. A root names a page and no row, so it keeps no copy of an ended deadline.
    pub async fn delete_unreached(
        &self, stored: StoredIndex, live: RowDeadlineRoots, retained: Option<[u8; 32]>,
    ) -> Result<Unreached> {
        let StoredIndex { objects, unknown, next, of, named, _held } = stored;
        let named = if ended_copies_step::reuse_listing(of.0 == live, of.1 == retained) {
            named
        } else {
            self.named_by(live, retained).await?
        };
        let mut damaged = self.delete_stored(objects, &|object| named.names(object)).await?;
        damaged.extend(unknown);
        Ok(Unreached { damaged, next })
    }

    /// Deletes the whole index of a database whose head can name none of it again. `_ended` is what says so.
    ///
    /// The secret goes first, so that nothing left by a stop halfway opens. A repeat finds only the rest. A fork that is still
    /// being born reads the index of its parent, and the caller waits for it before it comes here.
    pub async fn delete_all(&self, _ended: UnreadHead) -> Result<()> {
        self.pages.objects.delete(&removable_key(&self.pages.secret_key())?).await?;
        let prefix = format!("{}/", self.pages.prefix);
        let mut walk = ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let (page, more) = self.pages.objects.scan_page(&prefix, after, LIST_PAGE).await?;
            register::advance(&mut walk, more, &prefix)?;
            futures::stream::iter(page)
                .map(|tag| async move { self.pages.objects.delete(&removable_key(tag.key())?).await })
                .buffer_unordered(CONCURRENT).try_collect::<()>().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    async fn keys_of(index: &RowDeadlineIndex<'_>) -> Vec<String> {
        index.pages.objects.list_all(&format!("{}/", index.pages.prefix)).await.unwrap()
    }

    /// Whether an object of the index names `key` once it is opened. None of them does while it is sealed.
    async fn stores(index: &RowDeadlineIndex<'_>, key: &[u8]) -> bool {
        let keys = index.pages.subkeys().await.unwrap();
        let mut found = false;
        for name in keys_of(index).await {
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
        let stored = index.list_unreached(live, None, None).await.unwrap();
        assert!(index.delete_unreached(stored, live, None).await.unwrap().damaged.is_empty());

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
        index.pages.objects.delete(&removable_key(&damaged).unwrap()).await.unwrap();
        index.pages.objects.create(&damaged, bytes::Bytes::from_static(b"damaged")).await.unwrap();

        for _ in 0..2 {
            let stored = index.list_unreached(live, None, None).await.unwrap();
            assert_eq!(index.delete_unreached(stored, live, None).await.unwrap().damaged, BTreeSet::from([damaged.clone()]));
            assert!(keys_of(&index).await.contains(&damaged));
        }
        index.pages.objects.delete(&removable_key(&damaged).unwrap()).await.unwrap();
        assert!(!stores(&index, b"erased-row-key").await, "the damaged root kept no page of the erased row");
        assert_eq!(index.slots(live, &kept).await.unwrap(), armed(2));
    }

    /// The listing leaves out what the head keeps, and more garbage than one round holds goes in the next one, from where the
    /// last ended.
    #[tokio::test]
    async fn a_review_goes_on_where_its_last_round_ended() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let live = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"a"), armed(1))])).await.unwrap();
        let kept = keys_of(&index).await;
        assert!(index.list_unreached(live, None, None).await.unwrap().objects.is_empty());
        for sequence in 0..(ROUND + 2 * LIST_PAGE) as u64 {
            let page = rtdb_value::object::PhysicalObjectName { database_id: Uuid::from_u128(9), sequence };
            index.pages.objects.create(&index.pages.page_key(page), bytes::Bytes::from_static(b"left")).await.unwrap();
        }
        let first = index.list_unreached(live, None, None).await.unwrap();
        assert!(first.objects.len() < ROUND + LIST_PAGE);
        let first = index.delete_unreached(first, live, None).await.unwrap();
        assert!(first.next.is_some(), "the review is not done");
        let rest = index.list_unreached(live, None, first.next.as_ref()).await.unwrap();
        assert!(index.delete_unreached(rest, live, None).await.unwrap().next.is_none());
        assert_eq!(keys_of(&index).await, kept);
    }

    /// An object staged after the listing belongs to a publication the moved head can still accept, so it stays.
    #[tokio::test]
    async fn a_transition_staged_after_the_listing_survives_the_sweep() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let live = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"a"), armed(1))])).await.unwrap();
        let stored = index.list_unreached(live, None, None).await.unwrap();
        let staged = index.stage_rows(live, BTreeMap::from([(row(b"b"), armed(2))])).await.unwrap();
        index.delete_unreached(stored, live, None).await.unwrap();
        assert_eq!(index.slots(staged, &row(b"b")).await.unwrap(), armed(2));
        assert_eq!(index.slots(staged, &row(b"a")).await.unwrap(), armed(1));
    }

    #[tokio::test]
    async fn the_live_expiries_of_an_erased_row_are_found_until_they_are_given_up() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let keys = rtdb_keys::memory::lineage_keys();
        let erased = |key: &[u8]| {
            let table = row(key).table;
            let iid = keys.table(&table).of(&rtdb_value::id::EntityId::Binary(key.to_vec()));
            ErasedRows::of(keys.clone(), [(table, iid)])
        };
        let end = |key: &[u8]| ExpiryDeadline::row(row(key), 5_000);
        let live = index.stage_automatic_expiry(RowDeadlineRoots::default(), &Default::default(), BTreeMap::from([
            (end(b"a"), true), (end(b"b"), true),
        ])).await.unwrap();
        assert_eq!(index.expiries_of(live, Some(&erased(b"a"))).await.unwrap(), BTreeSet::from([end(b"a")]));
        assert!(index.expiries_of(live, Some(&erased(b"c"))).await.unwrap().is_empty());
        assert_eq!(index.expiries_of(live, None).await.unwrap().len(), 1, "nothing says which rows were erased");
        let given_up = index.stage_automatic_expiry(live, &Default::default(), BTreeMap::from([(end(b"a"), false)])).await.unwrap();
        assert!(index.expiries_of(given_up, Some(&erased(b"a"))).await.unwrap().is_empty());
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
        let stored = index.list_unreached(trimmed, None, None).await.unwrap();
        index.delete_unreached(stored, trimmed, None).await.unwrap();
        assert!(!stores(&index, b"erased-place").await);
    }
}
