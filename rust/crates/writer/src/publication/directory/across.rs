//! A staged publication whose parts several owners of a database of shards hold (SHARD-v2 R37, R57 §7).
//!
//! Each part is staged at the owner of its cells and lives in that owner's staging root; a `Place` moves it with its cells
//! ([`super::Reach`]), and a part across a handoff's boundary is held whole by both sides until it settles. A Publish therefore
//! reads the publication from every owner that holds any of it:
//!
//! - **One manifest.** The parts of every holding, one per address, form the publication; an address two owners hold names the
//!   same leaf, byte for byte, on both, and one held under two digests is refused as moved. The manifest the publisher
//!   authenticated names exactly that set, wherever each part lives now.
//! - **One decision.** The parts' bodies are read once, authenticated against their leaves, joined into one submission and
//!   checked against their cell spans, exactly as one owner's publication is ([`Directory::prepare_publish`]).
//! - **A settlement per owner.** Each holding owner releases what it holds by an edit of its own root, built here over the root
//!   it was read at, with the units of its parts. The shard runtime judges each edit at its owner's state at the granted
//!   predecessor and installs it in that owner's share of the one `Xact` ([`GuardedWrite::settle_publication_across`]).
//!
//! Abandonment is the same per owner: the caller checks the whole manifest across owners, and each holding owner releases its
//! parts under a receipt that names the whole manifest, so a retry is answered by any of them.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};

use rtdb_fold_persisted::{
    cow_tree::Edit,
    history::{StagingAbandonReceipt, StagingPartRef, StagingRoot, StagingRootEdit},
    snapshot::Snapshot,
};
use rtdb_format::{cow_page::Row, log_record::shard::ShardId};
use rtdb_tx::{
    publication::{self, Part, PartKey, PublicationId, PublicationPlacements},
    transact::{GuardedWrite, OwnerSettlement, StagedUnitFoldSet},
};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::Result, hash::Digest, labels::{DecisionVisibility, ReaderScopeToken}, timestamp::Timestamp, unit_digest::UnitDigest};

use super::{Directory, abandon_key, entry_key, exhausted, expiry_key, invalid, manifest, moved, retained};

/// What one owner holds of a publication: the parts of it its staging root `root` holds, read at that root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holding {
    pub root: StagingRoot,
    pub parts: BTreeMap<PartKey, StagingPartRef>,
}

impl Holding {
    /// Whether the owner holds no part of the publication.
    pub fn is_empty(&self) -> bool { self.parts.is_empty() }
}

impl Directory<'_> {
    /// What `root`, one owner's staging root, holds of `id`: every part of it, by address. Empty where it holds none.
    pub async fn holding(&self, root: &StagingRoot, id: &PublicationId) -> Result<Holding> {
        Ok(Holding { root: root.clone(), parts: self.entries(root, id).await? })
    }

    /// The leaf `root` holds at `address` of `id`, `None` where it holds none there.
    pub async fn held_part(&self, root: &StagingRoot, id: &PublicationId, address: &PartKey) -> Result<Option<StagingPartRef>> {
        self.leaf(root, &entry_key(id, address)).await
    }

    /// Strict append bound for a lease-bearing Stage, including renewal of an old lease.
    pub async fn stage_lease_cutoff(
        &self, root: &StagingRoot, id: &PublicationId, address: &PartKey, part: &Part,
    ) -> Result<Option<Timestamp>> {
        let Some(rtdb_tx::publication::StageLease::Admitted { until, .. }) = part.stage_lease() else {
            return Ok(None);
        };
        let previous = self.held_part(root, id, address).await?;
        Ok(Some(previous.and_then(|part| part.lease_until).map_or(until, |previous| previous.min(until))))
    }

    /// Whether `root` retains the abandonment of `id` at the keepers' witnessed lower bound `witnessed_lo`: a Stage of an
    /// abandoned publication is refused at every owner while any of them retains its receipt, as at one owner.
    pub async fn retains_abandonment(&self, root: &StagingRoot, id: &PublicationId, witnessed_lo: Option<Timestamp>) -> Result<bool> {
        let key = publication::receipt_key(&id.principal, &id.key);
        Ok(self.abandoned(root, &key).await?.is_some_and(|receipt| retained(receipt, witnessed_lo)))
    }

    /// Reads the exact authenticated parts of `id` that `holdings` hold, one per address, ready to be judged as one publication
    /// across the owners that hold them (SHARD-v2 R37, R57 §7), with each holding owner's settlement. The parts must form the
    /// manifest `expected`; `snapshot` is the catalog their cell spans are checked under.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_publish_across(
        &self, holdings: &BTreeMap<ShardId, Holding>, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, snapshot: &Snapshot,
    ) -> Result<GuardedWrite> {
        let whole = whole_publication(holdings)?;
        if whole.is_empty() || manifest(&whole) != expected { return Err(moved()); }
        let live_until = super::manifest_lease(&whole)?;
        let bytes = whole.values().try_fold(0usize, |used, part| {
            used.checked_add(usize::try_from(part.body_bytes).ok()?)
        }).ok_or_else(exhausted)?;
        let memory = self.memory.reserve(bytes.checked_mul(4).ok_or_else(exhausted)?)?;
        let mut parts = Vec::with_capacity(whole.len());
        for part in whole.values() {
            parts.push(self.read_body(part).await?);
        }
        let submit = publication::join(id.database, id.key.clone(), within, parts.iter().chain(tail))
            .map_err(|_| invalid("The publication parts do not form one submission"))?;
        let placements = PublicationPlacements::new(&submit);
        for (address, part) in whole.keys().zip(&parts) {
            part.validate_publish_cell(snapshot, address.cell, &placements).map_err(|_| moved())?;
        }
        let tokens: BTreeMap<&PartKey, Option<ReaderScopeToken>> = whole.keys().zip(&parts).map(|(address, part)| (address, part.reader_scope_token())).collect();
        let mut settlements = BTreeMap::new();
        for (shard, holding) in holdings.iter().filter(|(_, holding)| !holding.is_empty()) {
            let (_, edit) = self.remove(&holding.root, id, &holding.parts).await?;
            let units = holding.parts.values().flat_map(|part| part.units.iter().copied()).collect::<BTreeSet<_>>();
            let staged_units = holding.parts.values().filter(|part| !part.units.is_empty()).map(|part| {
                StagedUnitFoldSet { units: part.units.clone(), decision_fold_set: part.decision_fold_set.clone() }
            }).collect();
            let staged_tokens = holding.parts.keys().filter_map(|address| tokens.get(address).copied()).collect();
            settlements.insert(*shard, OwnerSettlement { edit, units, staged_units, staged_tokens });
        }
        // SHARD-v2 §5.1 K6 (R56): a Publish whose terminal part erases by unit also discards, at every owner, each other staged
        // part that carries a unit it closes, in that owner's settlement, so the closure and the removal land at the one grant.
        // An owner that holds no part of this publication settles the removal alone.
        let closed: BTreeSet<UnitDigest> = submit.erased_units().iter().map(|unit| UnitDigest::of(unit)).collect();
        if !closed.is_empty() {
            for (shard, holding) in holdings {
                let held = settlements.get(shard).map_or(&holding.root, |settlement: &OwnerSettlement| &settlement.edit.next).clone();
                let Some(removal) = self.discard_closed_units(&held, &closed).await? else { continue };
                match settlements.get_mut(shard) {
                    Some(settlement) => settlement.edit.next = removal.edit.next,
                    None => {
                        let settlement = OwnerSettlement {
                            edit: removal.edit, units: BTreeSet::new(), staged_units: Vec::new(), staged_tokens: BTreeSet::new(),
                        };
                        settlements.insert(*shard, settlement);
                    }
                }
            }
        }
        // Each part's checked Unchanged prefix, from its authenticated leaf, as one owner's publication reuses it.
        let prefixes = parts.iter().zip(whole.values()).filter_map(|(part, entry)| {
            entry.unchanged_prefix.as_ref().map(|prefix| (part, prefix))
        });
        let mut request = GuardedWrite::publication_admitted(id.principal, submit, expected, tail, visibility)
            .restrict_to_staged_reader_scope(&parts)
            .with_publication_fence_claims(parts.iter().chain(tail))?
            .reuse_staged_guards(prefixes)?
            .settle_publication_across(settlements)?
            .with_publication_lease(live_until)?;
        // SHARD-v2 R73, R37, R57 §7: the reaction edits the parts and the terminal carry are admitted as inline Submit admits them,
        // on the publisher's admitted read authority, and settle in the one `Xact` over every custody owner, each owner's append
        // projecting them into its own custody root.
        if request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits()) {
            rtdb_typed::submit::reaction::require_read_scope(request.read_scope())?;
        }
        request.request_memory = Some(memory);
        Ok(request)
    }

    /// This owner's part of abandoning `id` at the manifest `expected` across the owners that hold it: the caller compared
    /// `expected` with the whole publication. Releases every part `holding` holds under a receipt naming `expected`; a retained
    /// receipt of `expected` answers its original release, and one of another manifest is refused as moved. `None` where the
    /// owner holds no part and keeps no receipt of it, so it edits nothing.
    pub async fn abandon_held(
        &self, holding: &Holding, id: &PublicationId, expected: Digest, witnessed_lo: Timestamp, expires_at: Timestamp,
    ) -> Result<(u64, Option<StagingRootEdit>)> {
        let root = &holding.root;
        let key = publication::receipt_key(&id.principal, &id.key);
        let prior = self.abandoned(root, &key).await?;
        if let Some(prior) = prior.filter(|receipt| retained(*receipt, Some(witnessed_lo))) {
            if prior.manifest != expected { return Err(moved()); }
            return Ok((prior.released_bytes.get(), None));
        }
        if holding.is_empty() {
            return Ok((0, None));
        }
        let (released, mut edit) = self.remove(root, id, &holding.parts).await?;
        let receipt = StagingAbandonReceipt {
            manifest: expected, released_bytes: NonZeroU64::new(released).ok_or_else(|| invalid("An abandonment released no bytes"))?,
            expires_at,
        };
        let mut edits = self.expired_abandons(root, Some(witnessed_lo)).await?;
        if let Some(prior) = prior {
            let expiry = expiry_key(prior.expires_at, &key);
            edits.insert(expiry.clone(), Edit::Delete(expiry));
        }
        let primary = abandon_key(&key);
        edits.insert(primary.clone(), Edit::Put(Row { key: primary, value: receipt.encode() }));
        let expiry = expiry_key(expires_at, &key);
        edits.insert(expiry.clone(), Edit::Put(Row { key: expiry, value: Vec::new() }));
        let abandoned = self.edit_abandons(root, edits.into_values().collect()).await?;
        edit.next = edit.next.with_abandoned(abandoned);
        Ok((released, Some(edit)))
    }
}

/// The manifest of the publication `holdings` hold together, `None` where none holds any part of it (SHARD-v2 R37, R57 §7).
pub fn manifest_across(holdings: &BTreeMap<ShardId, Holding>) -> Result<Option<Digest>> {
    let whole = whole_publication(holdings)?;
    Ok((!whole.is_empty()).then(|| manifest(&whole)))
}

/// The parts of every holding, one per address. An address two owners hold (a part across a handoff's boundary) must be the
/// same leaf on both; one held under two digests is refused as moved.
fn whole_publication(holdings: &BTreeMap<ShardId, Holding>) -> Result<BTreeMap<PartKey, StagingPartRef>> {
    let mut whole: BTreeMap<PartKey, StagingPartRef> = BTreeMap::new();
    for holding in holdings.values() {
        for (address, part) in &holding.parts {
            match whole.get(address) {
                Some(held) if held != part => return Err(moved()),
                Some(_) => {}
                None => { whole.insert(address.clone(), part.clone()); }
            }
        }
    }
    Ok(whole)
}

#[cfg(test)]
mod tests {
    // Fixtures are guesses (unrun): two cells of one place under a `PlaceBy` table, as the handoff tests build them.
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::cow_tree::PackedPageStore;
    use rtdb_tx::publication::PartCell;
    use rtdb_typed::{model::TableName, submit::Mutation};
    use rtdb_value::{cell::{Cell, CellRange}, coord::LogId, id::{KEY_PLACE_COLUMN, PlacementClass}};

    use super::*;

    struct Fixture {
        pages: PackedPageStore,
        memory: Arc<MemoryBudget>,
        snapshot: Snapshot,
        table: TableName,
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
        let cell = |id: &[u8]| {
            let keys = snapshot.lineage_keys();
            let place_at = rtdb_tx::typed::placer::place_in(keys, &class, b"place");
            rtdb_tx::typed::placer::cell_in(keys, &table.table_ref(), place_at, &rtdb_value::place::row_key(b"place", id))
        };
        let (a, b) = (cell(b"left"), cell(b"right"));
        let (low, high) = if a.number() < b.number() { ((a, &b"left"[..]), (b, &b"right"[..])) } else { ((b, &b"right"[..]), (a, &b"left"[..])) };
        Fixture {
            pages: PackedPageStore::default(), memory, snapshot, table, low, high,
            id: PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] },
        }
    }

    impl Fixture {
        fn part(&self, ids: &[&[u8]]) -> Part {
            let ops = ids.iter().map(|id| Mutation::Delete { table: self.table.clone(), place: b"place".to_vec(), id: id.to_vec() });
            Part::new(Vec::new(), ops.collect(), None).unwrap()
        }

        fn span(&self) -> PartCell {
            PartCell::range(CellRange::new(self.low.0.number().unwrap(), self.high.0.number().unwrap().checked_add(1)).unwrap()).unwrap()
        }

        async fn stage(&self, root: &StagingRoot, cell: PartCell, name: u8, part: Part) -> StagingRoot {
            let directory = Directory::new(&self.pages, &self.memory);
            directory.stage(root, &self.id, PartKey { cell, name: vec![name] }, None, part, 1 << 20, None).await.unwrap().1.unwrap().next
        }

        async fn holdings(&self, roots: &[(ShardId, &StagingRoot)]) -> BTreeMap<ShardId, Holding> {
            let directory = Directory::new(&self.pages, &self.memory);
            let mut holdings = BTreeMap::new();
            for (shard, root) in roots {
                holdings.insert(*shard, directory.holding(root, &self.id).await.unwrap());
            }
            holdings
        }
    }

    #[tokio::test]
    async fn parts_staged_at_two_owners_publish_as_one_decision_with_a_settlement_each() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let home = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.low.0), 1, fixture.part(&[fixture.low.1])).await;
        let other = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1])).await;
        let holdings = fixture.holdings(&[(ShardId::HOME, &home), (ShardId(1), &other)]).await;
        let manifest = manifest_across(&holdings).unwrap().unwrap();

        let write = directory.prepare_publish_across(
            &holdings, &fixture.id, manifest, None, None, DecisionVisibility::unrestricted(), &fixture.snapshot,
        ).await.unwrap();
        assert_eq!(write.key, publication::receipt_key(&fixture.id.principal, &fixture.id.key));
        let settlements = write.owner_settlements().unwrap();
        assert_eq!(settlements.keys().copied().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)]);
        // Each owner releases exactly the stock it held, over the root it was read at.
        assert_eq!(settlements[&ShardId::HOME].edit.predecessor, home);
        assert_eq!(settlements[&ShardId(1)].edit.predecessor, other);
        assert!(settlements.values().all(|owner| owner.edit.next.charged_bytes() == 0));
        // A manifest that is not the whole publication across both owners is refused.
        let one = fixture.holdings(&[(ShardId::HOME, &home)]).await;
        let partial = manifest_across(&one).unwrap().unwrap();
        assert_eq!(directory.prepare_publish_across(
            &holdings, &fixture.id, partial, None, None, DecisionVisibility::unrestricted(), &fixture.snapshot,
        ).await.unwrap_err().code, crate::errors::STAGING_ROOT_MOVED);
    }

    #[tokio::test]
    async fn a_part_both_sides_of_a_split_hold_is_published_once_and_settled_by_both() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let giver = fixture.stage(&StagingRoot::EMPTY, fixture.span(), 7, fixture.part(&[fixture.low.1, fixture.high.1])).await;
        let moved = [rtdb_fold_persisted::history::PlacedRange::Cells { start: fixture.high.0.number().unwrap(), end: None }];
        let receiver = directory.adopt_moved(&StagingRoot::EMPTY, &giver, &moved, &fixture.snapshot, 1 << 20).await.unwrap().unwrap().next;
        let holdings = fixture.holdings(&[(ShardId::HOME, &giver), (ShardId(1), &receiver)]).await;
        let manifest = manifest_across(&holdings).unwrap().unwrap();
        // The manifest is that of the one part, as the publisher staged it.
        assert_eq!(Some(manifest), manifest_across(&fixture.holdings(&[(ShardId::HOME, &giver)]).await).unwrap());

        let write = directory.prepare_publish_across(
            &holdings, &fixture.id, manifest, None, None, DecisionVisibility::unrestricted(), &fixture.snapshot,
        ).await.unwrap();
        let settlements = write.owner_settlements().unwrap();
        assert_eq!(settlements.len(), 2, "both holders release their whole copy");

        // The same address held under two digests is refused.
        let forged = fixture.stage(&StagingRoot::EMPTY, fixture.span(), 7, fixture.part(&[fixture.high.1])).await;
        let split = fixture.holdings(&[(ShardId::HOME, &giver), (ShardId(1), &forged)]).await;
        assert_eq!(manifest_across(&split).unwrap_err().code, crate::errors::STAGING_ROOT_MOVED);
    }

    #[tokio::test]
    async fn an_abandonment_across_owners_releases_each_holding_once_under_the_whole_manifest() {
        let fixture = fixture();
        let directory = Directory::new(&fixture.pages, &fixture.memory);
        let home = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.low.0), 1, fixture.part(&[fixture.low.1])).await;
        let other = fixture.stage(&StagingRoot::EMPTY, PartCell::at(fixture.high.0), 2, fixture.part(&[fixture.high.1])).await;
        let holdings = fixture.holdings(&[(ShardId::HOME, &home), (ShardId(1), &other)]).await;
        let manifest = manifest_across(&holdings).unwrap().unwrap();

        let (released, edit) = directory.abandon_held(&holdings[&ShardId(1)], &fixture.id, manifest, Timestamp(1), Timestamp(9)).await.unwrap();
        assert_eq!(released, other.charged_bytes());
        let after = edit.unwrap().next;
        assert!(directory.retains_abandonment(&after, &fixture.id, Some(Timestamp(1))).await.unwrap());
        // The repeat (a crash before the other owner released) answers the original release and edits nothing.
        let again = directory.holding(&after, &fixture.id).await.unwrap();
        assert_eq!(directory.abandon_held(&again, &fixture.id, manifest, Timestamp(2), Timestamp(9)).await.unwrap(), (released, None));
        // A retry naming another manifest is refused at the owner that kept the receipt.
        assert!(directory.abandon_held(&again, &fixture.id, [0; 32], Timestamp(2), Timestamp(9)).await.is_err());
    }
}
