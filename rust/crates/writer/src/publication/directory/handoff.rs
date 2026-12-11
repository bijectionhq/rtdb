//! The range-filtered handoff of staged parts (SHARD-v2 R37, R57 §7).
//!
//! A `Place` that moves a cell range moves every staged part whose cells lie in it, inside the range-filtered adopt and before
//! the receiver's `Adopted`. A part keeps its address, `(publication, cell span, name)`, and its digest across the move, so
//! the manifest a client holds still names it and a Publish resolves it at whichever shard owns its cells.
//!
//! - A part wholly inside the moved cells ([`Reach::Within`]) moves: the receiver adopts it by reference, the giver retires it
//!   once the receiver's `Adopted` is durable ([`Directory::retire_moved`]).
//! - A part whose span crosses the boundary ([`Reach::Straddles`]) is never split: splitting would change its digest and so the
//!   manifest the publisher authenticated. Both sides hold it, byte for byte, until settlement, and each applies only the rows
//!   of the cells it owns at the Xact grant.
//! - Nothing is taken on trust from the giver's caller. The receiver reads the leaf from the giver's sealed staging root,
//!   authenticates the body against the leaf's digest, its unit custody and its own cell span under the receiver's catalog, and
//!   only then charges and installs it.
//! - Every step is idempotent, keyed by the `Place` the caller skips once adopted: a repeat finds the same leaf at the same
//!   digest and edits nothing, and a leaf of the same address under another digest is refused, never overwritten.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    cow_tree::{self, Edit},
    history::{PlacedRange, StagingAbandonReceipt, StagingPartRef, StagingRoot, StagingRootEdit},
    snapshot::Snapshot,
};
use rtdb_format::cow_page::{RootRef, Row};
use rtdb_tx::publication::{Part, PartCell, PartKey};
use rtdb_value::{cell::CellRange, error::{Anomaly, Result}};

use super::{Directory, custody_edits, exhausted, expiry_key, invalid, moved, parse_entry, part_charge};

/// Where a staged part's cells lie against the cells a `Place` moves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reach {
    /// None of its cells moves: the giver keeps it and the receiver takes nothing.
    Outside,
    /// All of its cells move: the receiver takes it and the giver retires it.
    Within,
    /// Some of its cells move and some stay: both hold the whole part until settlement.
    Straddles,
}

impl Reach {
    /// The reach of a part staged at `cell` against the cells `moved` holds. A part at the home cell moves only with `Home`.
    pub fn of(cell: PartCell, moved: &[PlacedRange]) -> Self {
        let Some(span) = cell.cells() else {
            return if moved.contains(&PlacedRange::Home) { Self::Within } else { Self::Outside };
        };
        let runs = CellRange::coalesce(moved.iter().filter_map(PlacedRange::cells).collect());
        if runs.iter().any(|run| run.covers(&span)) {
            Self::Within
        } else if runs.iter().any(|run| run.overlaps(&span)) {
            Self::Straddles
        } else {
            Self::Outside
        }
    }
}

/// One leaf of a staging directory, read from the root that sealed it.
struct Held {
    key: Vec<u8>,
    address: PartKey,
    part: StagingPartRef,
    reach: Reach,
}

impl Held {
    fn charge(&self) -> Option<u64> {
        part_charge(&self.address, self.part.body_bytes, self.part.units.len(), self.part.extension_bytes())
    }
}

impl Directory<'_> {
    /// The staging root a receiver holds once it adopts, from `giver`'s sealed root, every part whose cells `moved` holds
    /// (SHARD-v2 R37, R57 §7 step 3), as the edit from `receiver`'s root. `None` where the receiver holds all of it already.
    ///
    /// A straddling part is adopted whole beside the giver's copy. The giver's retained abandonment receipts come with it, so a
    /// late Stage of an abandoned publication is refused at the receiver as it is at the giver. `limit` is the receiver's staging
    /// stock: a handoff the receiver cannot hold is refused [`crate::errors::STAGING_EXHAUSTED`], retryably, before its `Adopted`.
    ///
    /// Refused: a body that does not authenticate against its leaf, whose rows leave its cell span under `snapshot`, or that
    /// differs from its unit custody; a leaf of the same address under another digest at the receiver.
    pub async fn adopt_moved(
        &self, receiver: &StagingRoot, giver: &StagingRoot, moved: &[PlacedRange], snapshot: &Snapshot, limit: u64,
    ) -> Result<Option<StagingRootEdit>> {
        let mut puts = Vec::new();
        let mut custody = BTreeMap::new();
        let mut charge = receiver.charged_bytes();
        for held in self.held(giver, moved).await?.into_iter().filter(|held| held.reach != Reach::Outside) {
            match self.leaf(receiver, &held.key).await? {
                Some(have) if have.digest == held.part.digest => continue,
                Some(_) => return Err(moved_part()),
                None => {}
            }
            self.authenticate(&held, snapshot).await?;
            charge = charge.checked_add(held.charge().ok_or_else(exhausted)?).ok_or_else(exhausted)?;
            for edit in custody_edits(&held.key, &BTreeSet::new(), &held.part.units) {
                if let Edit::Put(row) = &edit {
                    custody.insert(row.key.clone(), edit);
                }
            }
            puts.push(Edit::Put(Row { key: held.key, value: held.part.encode() }));
        }
        if charge > limit {
            return Err(exhausted());
        }
        let abandoned = self.carried_abandons(receiver, giver).await?;
        if puts.is_empty() && abandoned.as_ref() == receiver.abandoned() {
            return Ok(None);
        }
        Ok(Some(self.edit(receiver, puts, custody.into_values().collect(), charge, abandoned).await?))
    }

    /// The staging root the giver holds once it retires every part wholly inside `moved`, after the receiver's `Adopted` is
    /// durable (SHARD-v2 R57 §7 step 7): their stock is released and their unit custody ends. A straddling part stays until its
    /// publication settles. `None` where the giver holds none to retire, so a repeat edits nothing.
    pub async fn retire_moved(&self, giver: &StagingRoot, moved: &[PlacedRange]) -> Result<Option<StagingRootEdit>> {
        let gone: Vec<Held> = self.held(giver, moved).await?.into_iter().filter(|held| held.reach == Reach::Within).collect();
        if gone.is_empty() {
            return Ok(None);
        }
        let (_, edit) = self.remove_leaves(giver, gone.iter().map(|held| (held.key.clone(), &held.address, &held.part))).await?;
        Ok(Some(edit))
    }

    /// Every leaf of `root`'s directory with its reach against `moved`, in key order.
    async fn held(&self, root: &StagingRoot, moved: &[PlacedRange]) -> Result<Vec<Held>> {
        let Some(directory) = root.directory() else { return Ok(Vec::new()); };
        let mut rows = Vec::new();
        cow_tree::visit_all(self.pages, directory, self.memory, |row| {
            rows.push(row);
            Ok(true)
        }).await?;
        rows.into_iter().map(|row| {
            let address = parse_entry(&row.key)?;
            let part = StagingPartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            let reach = Reach::of(address.cell, moved);
            Ok(Held { key: row.key, address, part, reach })
        }).collect()
    }

    /// The body is the one the giver's leaf commits to, its units are the leaf's custody, and every row it writes lies in the
    /// cell span its address claims, under the receiver's catalog.
    async fn authenticate(&self, held: &Held, snapshot: &Snapshot) -> Result<()> {
        let bytes = usize::try_from(held.part.body_bytes).ok().and_then(|bytes| bytes.checked_mul(4)).ok_or_else(exhausted)?;
        let _memory = self.memory.reserve(bytes)?;
        let body = held.part.open_body(self.pages, self.memory).await?;
        let part = Part::decode(&body).map_err(|_| invalid("A handed staged part body does not decode"))?;
        if part.units() != held.part.units {
            return Err(invalid("A handed staged part differs from its unit custody"));
        }
        part.validate_cell(snapshot, held.address.cell).map_err(|_| Anomaly::from_code(
            rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "A handed staged part writes outside its cell span",
        ))
    }

    /// The receiver's abandonment tree plus every retained receipt of the giver's it lacks. A receipt both hold stays the receiver's.
    async fn carried_abandons(&self, receiver: &StagingRoot, giver: &StagingRoot) -> Result<Option<RootRef>> {
        let Some(theirs) = giver.abandoned() else { return Ok(receiver.abandoned().cloned()); };
        let mut receipts = Vec::new();
        cow_tree::visit_all(self.pages, theirs, self.memory, |row| {
            if row.key.first() == Some(&0) {
                receipts.push(row);
            }
            Ok(true)
        }).await?;
        let mut edits = BTreeMap::new();
        for row in receipts {
            let key = row.key[1..].to_vec();
            if self.abandoned(receiver, &key).await?.is_some() {
                continue;
            }
            let receipt = StagingAbandonReceipt::decode(&row.value)?;
            let expiry = expiry_key(receipt.expires_at, &key);
            edits.insert(row.key.clone(), Edit::Put(row));
            edits.insert(expiry.clone(), Edit::Put(Row { key: expiry, value: Vec::new() }));
        }
        self.edit_abandons(receiver, edits.into_values().collect()).await
    }
}

fn moved_part() -> Anomaly { moved() }

#[cfg(test)]
mod tests {
    // Fixtures are guesses (unrun): two cells of one place under a `PlaceBy` table, as tx's publication tests build them.
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::cow_tree::PackedPageStore;
    use rtdb_tx::publication::PublicationId;
    use rtdb_typed::{model::TableName, submit::Mutation};
    use rtdb_value::{cell::Cell, coord::LogId, id::{KEY_PLACE_COLUMN, PlacementClass}, labels::DecisionVisibility, timestamp::Timestamp};

    use super::*;

    struct Fixture {
        pages: PackedPageStore,
        memory: Arc<MemoryBudget>,
        snapshot: Snapshot,
        table: TableName,
        /// The lower and the higher of two cells of one place, and the id of the row each holds.
        low: (Cell, &'static [u8]),
        high: (Cell, &'static [u8]),
        id: PublicationId,
    }

    fn fixture() -> Fixture {
        let memory = MemoryBudget::new(1 << 22);
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let table = TableName::new("app", "counter").unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let snapshot = head.snapshot().with_declared_placements(&[(table.table_ref(), class.clone())].into()).unwrap();
        let place = b"place";
        let cell = |id: &[u8]| {
            let keys = snapshot.lineage_keys();
            let place_at = rtdb_tx::typed::placer::place_in(keys, &class, place);
            rtdb_tx::typed::placer::cell_in(keys, &table.table_ref(), place_at, &rtdb_value::place::row_key(place, id))
        };
        let (a, b) = (cell(b"left"), cell(b"right"));
        assert_ne!(a, b);
        let (low, high) = if a.number() < b.number() { ((a, &b"left"[..]), (b, &b"right"[..])) } else { ((b, &b"right"[..]), (a, &b"left"[..])) };
        Fixture {
            pages: PackedPageStore::default(), memory, snapshot, table, low, high,
            id: PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] },
        }
    }

    impl Fixture {
        fn delete(&self, id: &[u8]) -> Mutation {
            Mutation::Delete { table: self.table.clone(), place: b"place".to_vec(), id: id.to_vec() }
        }

        fn part(&self, ids: &[&[u8]]) -> Part {
            Part::new(Vec::new(), ids.iter().map(|id| self.delete(id)).collect(), None).unwrap()
        }

        /// The cells from the higher cell up: what a `Place` of the upper half gives away.
        fn upper(&self) -> Vec<PlacedRange> { vec![PlacedRange::Cells { start: self.high.0.number().unwrap(), end: None }] }

        fn span(&self) -> PartCell {
            PartCell::range(CellRange::new(self.low.0.number().unwrap(), self.high.0.number().unwrap().checked_add(1)).unwrap()).unwrap()
        }

        async fn stage(&self, root: &StagingRoot, cell: PartCell, name: u8, part: Part) -> StagingRoot {
            let directory = Directory::new(&self.pages, &self.memory);
            let address = PartKey { cell, name: vec![name] };
            directory.stage(root, &self.id, address, None, part, 1 << 20, None).await.unwrap().1.unwrap().next
        }
    }

    #[test]
    fn a_part_reaches_the_moved_cells_whole_partly_or_not_at_all() {
        let moved = [PlacedRange::Cells { start: 10, end: Some(20) }];
        let at = |cell: u64| PartCell::at(Cell::At(cell));
        let span = |start: u64, last: u64| PartCell::range(CellRange::new(start, Some(last + 1)).unwrap()).unwrap();
        assert_eq!(Reach::of(at(10), &moved), Reach::Within);
        assert_eq!(Reach::of(at(19), &moved), Reach::Within);
        assert_eq!(Reach::of(at(20), &moved), Reach::Outside);
        assert_eq!(Reach::of(at(9), &moved), Reach::Outside);
        assert_eq!(Reach::of(span(12, 15), &moved), Reach::Within);
        assert_eq!(Reach::of(span(5, 12), &moved), Reach::Straddles);
        assert_eq!(Reach::of(span(19, 25), &moved), Reach::Straddles);
        assert_eq!(Reach::of(span(0, 5), &moved), Reach::Outside);
        assert_eq!(Reach::of(PartCell::HOME, &moved), Reach::Outside);
        assert_eq!(Reach::of(PartCell::HOME, &[PlacedRange::Home]), Reach::Within);
    }

    #[tokio::test]
    async fn a_staged_part_moves_with_its_cells_and_a_publish_resolves_it_at_the_receiver() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let low = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.low.0), 1, fixture.part(&[fixture.low.1])).await;
        let giver = fixture.stage(&low, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1])).await;
        let moved = fixture.upper();

        let adopt = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().unwrap();
        let receiver = adopt.next;
        let retire = directory.retire_moved(&giver, &moved).await.unwrap().unwrap();
        let giver_after = retire.next;

        // The cells' part is the receiver's and only the receiver's now, and the stock moved with it.
        assert_eq!(directory.entries(&receiver, &fixture.id).await.unwrap().keys().map(|key| key.cell).collect::<Vec<_>>(),
            [PartCell::at(fixture.high.0)]);
        assert_eq!(directory.entries(&giver_after, &fixture.id).await.unwrap().keys().map(|key| key.cell).collect::<Vec<_>>(),
            [PartCell::at(fixture.low.0)]);
        assert_eq!(receiver.charged_bytes() + giver_after.charged_bytes(), giver.charged_bytes());

        // A Publish naming the moved part resolves it where it lives now, under the digest the publisher authenticated.
        let held = directory.entries(&receiver, &fixture.id).await.unwrap();
        let write = directory.prepare_publish(
            &receiver, &fixture.id, manifest_of(&held), None, None, DecisionVisibility::unrestricted(), &fixture.snapshot,
        ).await.unwrap();
        assert_eq!(write.key, rtdb_tx::publication::receipt_key(&fixture.id.principal, &fixture.id.key));
        // The giver no longer names it.
        let stale = directory.entries(&giver_after, &fixture.id).await.unwrap();
        assert!(directory.prepare_publish(
            &giver_after, &fixture.id, manifest_of(&held), None, None, DecisionVisibility::unrestricted(), &fixture.snapshot,
        ).await.is_err() && stale.len() == 1);
    }

    /// SHARD-v2 R71 at N > 1: a stage lease rides the handoff with its leaf and its stock, so the receiver judges it as the giver
    /// did, and a lapsed leased part is discarded with its stock while an unleased one never lapses. (Unrun; guessed fixture: the
    /// lease is admitted by hand, as the writer's keeper witness admits it.)
    #[tokio::test]
    async fn a_stage_lease_rides_the_handoff_and_a_lapsed_part_is_discarded_with_its_stock() {
        use rtdb_tx::publication::StageLease;

        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let lease = StageLease::Admitted { until: Timestamp(500), witnessed_upper: Timestamp(100) };
        let low = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.low.0), 1, fixture.part(&[fixture.low.1])).await;
        let giver = fixture.stage(&low, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1]).with_stage_lease(Some(lease))).await;
        let moved = fixture.upper();

        let receiver = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().unwrap().next;
        let held = directory.entries(&receiver, &fixture.id).await.unwrap();
        assert_eq!(held.values().map(|part| part.lease_until).collect::<Vec<_>>(), [Some(Timestamp(500))],
            "the receiver holds the lease the giver held");
        assert_eq!(receiver.charged_bytes() + low.charged_bytes(), giver.charged_bytes(), "the lease's stock moves with the leaf");

        // Live strictly before its deadline, lapsed from it: judged at the receiver as at the giver.
        assert!(directory.discard_lapsed(&receiver, Timestamp(499)).await.unwrap().is_none());
        let (edit, discarded) = directory.discard_lapsed(&receiver, Timestamp(500)).await.unwrap().unwrap();
        assert_eq!(discarded.len(), 1);
        assert_eq!(edit.next.charged_bytes(), 0, "the lapsed part's stock is released");
        assert!(directory.discard_lapsed(&edit.next, Timestamp(i64::MAX)).await.unwrap().is_none(), "a repeat edits nothing");

        // At the giver only the leased part lapses: a part without a lease is never discarded.
        let (edit, _) = directory.discard_lapsed(&giver, Timestamp(i64::MAX)).await.unwrap().unwrap();
        assert_eq!(edit.next.charged_bytes(), low.charged_bytes());
        assert_eq!(directory.entries(&edit.next, &fixture.id).await.unwrap().keys().map(|key| key.cell).collect::<Vec<_>>(),
            [PartCell::at(fixture.low.0)]);
    }

    #[tokio::test]
    async fn a_part_across_the_boundary_stays_whole_on_both_sides_until_it_settles() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let giver = fixture.stage(&StagingRoot::EMPTY, fixture.span(), 7, fixture.part(&[fixture.low.1, fixture.high.1])).await;
        let moved = fixture.upper();

        let receiver = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().unwrap().next;
        assert!(directory.retire_moved(&giver, &moved).await.unwrap().is_none(), "the giver keeps the part it still owns cells of");
        let theirs = directory.entries(&giver, &fixture.id).await.unwrap();
        let ours = directory.entries(&receiver, &fixture.id).await.unwrap();
        assert_eq!(theirs.keys().collect::<Vec<_>>(), ours.keys().collect::<Vec<_>>());
        assert_eq!(theirs.values().map(|part| part.digest).collect::<Vec<_>>(), ours.values().map(|part| part.digest).collect::<Vec<_>>());
        assert_eq!(manifest_of(&theirs), manifest_of(&ours), "one manifest names the part on both sides");
        // Each side settles it: abandonment releases the receiver's copy and leaves the giver's.
        let (released, _) = directory.abandon(&receiver, &fixture.id, manifest_of(&ours), Timestamp(1), Timestamp(5)).await.unwrap();
        assert_eq!(released, receiver.charged_bytes());
    }

    #[tokio::test]
    async fn a_handoff_that_crashed_mid_way_is_finished_by_its_repeat_and_changes_nothing_twice() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let giver = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1])).await;
        let moved = fixture.upper();

        let receiver = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().unwrap().next;
        // Crash between the receiver's adoption and the giver's retirement: the repeat adopts nothing more...
        assert!(directory.adopt_moved(&receiver, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().is_none());
        // ...and retires once, never twice.
        let retired = directory.retire_moved(&giver, &moved).await.unwrap().unwrap().next;
        assert_eq!(retired.charged_bytes(), 0);
        assert!(directory.retire_moved(&retired, &moved).await.unwrap().is_none());
        // A receiver that holds the address under another digest is not overwritten.
        let other = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1, fixture.low.1])).await;
        let refused = directory.adopt_moved(&other, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::STAGING_ROOT_MOVED);
        // A receiver without the room refuses before its Adopted.
        let exhausted = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1).await.unwrap_err();
        assert_eq!(exhausted.code, crate::errors::STAGING_EXHAUSTED);
    }

    #[tokio::test]
    async fn a_forged_part_is_refused_by_the_receiver() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let moved = fixture.upper();

        // A body whose rows lie in the lower cell, filed under the upper cell: its own span does not hold it.
        let wrong = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.low.1])).await;
        let refused = directory.adopt_moved(&StagingRoot::EMPTY, &wrong, &moved, &fixture.snapshot, 1 << 20).await.unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);

        // A leaf whose digest the body does not carry.
        let honest = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1])).await;
        let held = directory.held(&honest, &moved).await.unwrap();
        let mut forged = held[0].part.encode();
        let at = forged.windows(32).position(|window| window == held[0].part.digest).unwrap();
        forged[at] ^= 1;
        let forged = StagingPartRef::decode(&forged).unwrap();
        let tree = cow_tree::apply(&fixture.pages, honest.directory(), vec![Edit::Put(Row { key: held[0].key.clone(), value: forged.encode() })],
            &cow_tree::NoSummary, &fixture.memory).await.unwrap();
        let sealed = StagingRoot::new(tree, honest.charged_bytes(), None, honest.unit_custody().cloned()).unwrap();
        assert!(directory.adopt_moved(&StagingRoot::EMPTY, &sealed, &moved, &fixture.snapshot, 1 << 20).await.is_err());
    }

    fn manifest_of(parts: &BTreeMap<PartKey, StagingPartRef>) -> rtdb_value::hash::Digest { super::super::manifest(parts) }
}
