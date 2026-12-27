//! Whether a census declaration names content an erase removed.
//!
//! A group names the places it covers. A declaration is the operator's configuration and stays in the history of every kept root, so no pass edits it: the erase waits until an operator replaced
//! it. The replaced one leaves the history once the read floor passed the edit.
//!
//! A place that a live row has belongs to that row, so it does not hold the erase. A live row is one the newest root
//! shows, at a version no erase covers.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_names_w34_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_catalog::TableCatalog;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{HeadState, catalog::{PageCache, roots::FollowedSuccessors}, census::{CensusFold, predates_generation, table_id}, expiry_entries::{expiry_keys, shown_ends}, live::LiveIndex};
use rtdb_value::census::CensusRegister;
use rtdb_history::row_deadline::RowAddress;
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows, LineageKeys};
use rtdb_typed::{erase::row_ends::ShownEnd, model::TableName, seek};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{id::{EntityId, Iid, TableRef}, place::Selector};

use super::super::collection::current_roots_unbounded;
use super::{named_rows::{holds_erase, identifies_place, named_end, retains_name}, *};

/// How many index entries one step of a review holds against their rows.
const ENTRY_PAGE: usize = 256;

/// The groups of `declarations` that spell the place of an erased row, each with its table and that place.
///
/// A family that is only the first part of a place does not spell it.
fn erased_groups<'a>(
    declarations: impl IntoIterator<Item = &'a CensusRegister>, erased: &ErasedPlaces,
) -> BTreeSet<(&'a str, &'a TableRef, &'a [u8])> {
    declarations.into_iter().flat_map(|declaration| declaration.groups()).flat_map(|group| {
        let spelled: Vec<&[u8]> = match &group.selector {
            Selector::Places(places) => places.iter().map(Vec::as_slice).collect(),
            Selector::Family(family) => vec![family.as_slice()],
        };
        spelled.into_iter().filter(move |place| erased.names(&group.table, place))
            .map(move |place| (group.name.as_str(), &group.table, place))
    }).collect()
}

/// The rows of a member's newest root that no erase of its ledger chain covers.
struct LiveRows<'a> {
    census: &'a CensusFold,
    tables: &'a TableCatalog,
    masks: &'a LineageErasures,
    keys: &'a LineageKeys,
    /// The version from which on a table of the root holds rows. The census of an older root can count rows from before it.
    generation: &'a dyn Fn(&TableRef) -> u64,
}

impl LiveRows<'_> {
    /// Whether the counted version of the row `iid` is of the present table, and no erase covers it.
    fn shown(&self, table: &TableRef, iid: Iid, (time, version, ordinal): (Timestamp, u64, u64)) -> bool {
        let current = !predates_generation((self.generation)(table), Some(version));
        census_step::is_unheld(current.then(|| self.masks.erases(table, iid, time, version, ordinal)))
    }

    /// Whether a live row of `table` is at `place`, as far as the census tells.
    ///
    /// The census stores a row's group and not its place. A group of one place settles it. In a group of several, the
    /// place prefix of a placed row's iid does, unless two of the group's own places share it: the row is known to be at
    /// one of them. For any other row nothing tells, and the answer is no.
    fn at_place(&self, table: &TableRef, place: &[u8]) -> bool {
        let groups = self.census.aggregate().register().groups();
        let Some((bucket, group)) = groups.iter().enumerate().find(|(_, group)| census_step::counts_place(group.table == *table, group.selector.admits(place)))
            else { return false };
        let Selector::Places(places) = &group.selector else { return false };
        self.shows_at(table, place, bucket, places)
    }

    /// Whether a live row that the census counts in `bucket` is known to be at `place`, one of the `places` of that group.
    fn shows_at(&self, table: &TableRef, place: &[u8], bucket: usize, places: &BTreeSet<Vec<u8>>) -> bool {
        let prefix = |place: &[u8]| self.keys.place("", &EntityId::Binary(place.to_vec()));
        let own = prefix(place);
        let alone = census_step::is_one_place(places.len());
        let told = census_step::tells_place(self.tables.placement(table).placed_by_key_place().then(|| {
            places.iter().filter(|other| other.as_slice() != place).all(|other| prefix(other) != own)
        }));
        self.census.visible_rows_in(table_id(self.keys, table), bucket).any(|(iid, counted)| {
            identifies_place(alone, told, iid.0[..4] == own) && self.shown(table, iid, counted)
        })
    }
}

/// The names of the `groups` at whose place `live` shows no row.
fn without_live_row(groups: BTreeSet<(&str, &TableRef, &[u8])>, live: Option<&LiveRows<'_>>) -> BTreeSet<String> {
    groups.into_iter().filter(|(_, table, place)| retains_name(live.map(|live| live.at_place(table, place))))
        .map(|(name, _, _)| name.to_owned()).collect()
}

/// The newest root of a member, and the masks that a read of it applies. Each erase of the member's ledger chain is in them,
/// also one that the root does not show yet.
struct CurrentRoot {
    head: HeadState,
    masks: Arc<LineageErasures>,
    _charge: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
}

impl CurrentRoot {
    /// What `judge` says of its rows.
    fn judged<T>(&self, keys: &LineageKeys, judge: impl FnOnce(&LiveRows<'_>) -> T) -> T {
        let masks = self.head.meta.source_erasures(&self.masks);
        let generation = |table: &TableRef| census_step::generation_of(self.head.meta.table(table).map(|table| table.generation));
        judge(&LiveRows {
            census: self.head.meta.census_fold(), tables: self.head.catalog().table_catalog(), masks: &masks, keys, generation: &generation,
        })
    }
}

impl Collector {
    /// The root `newest` of `member`. A birth without a root of its own shows no newer row, so nothing it names is live.
    async fn current_root(&self, member: Uuid, newest: Option<&(u64, [u8; 32])>, cache: &Arc<PageCache>) -> Result<Option<CurrentRoot>> {
        let Some(&(at, digest)) = newest else { return Ok(None) };
        let catalog = self.root_catalog(member, at, digest, cache).await?;
        let Some(image) = self.storage.open_head(&catalog)? else { return Ok(None) };
        // Read after the root, so an erase it does not show yet is applied to it.
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let chain: Vec<_> = std::iter::once(member).chain(self.ancestors(member).await?).collect();
        let mark = erase_ledger::mark(store, domain, self.storage.masking_marks(), &chain).await?;
        let masks = erase_ledger::chain_erasures(store, domain, &chain, &mark).await?;
        // The review runs all the same where the node has no room, as every reader of the ledgers does.
        let _charge = self.storage.options().memory.try_reserve(census_step::masks_bytes(masks.subjects(), erase_ledger::SUBJECT_BYTES as usize));
        let (basis, masks) = (image.head(), Arc::new(masks));
        let flushed = basis.basis.version().transaction_key(basis.system_time);
        let live = LiveIndex::new(flushed, rtdb_format::trie::TrieConfig::default());
        let followed = LineageScope::new(Arc::clone(self.storage.store()), self.storage.units().clone(), member).of(&image);
        let head = HeadState::from_parts(catalog, Arc::new(image), live, self.storage.lineage_keys(member).await?)?
            .following(followed).with_lineage_erasures(Arc::clone(&masks));
        Ok(Some(CurrentRoot { head, masks, _charge }))
    }

    /// Whether an index of `member` names a row of `places` at an end that no version left of the row has ([`holds_erase`]).
    /// `live` is what the live expiry index names of them. The entries of the `expires` tables are read here, from the newest
    /// root, and so are the rows, each with every version that stands, whatever valid time it holds for.
    ///
    /// The live index is of another moment than the root, and a busy row moves its end between the two. So an end of the live
    /// index is asked only if the erase took it: the ledger then names its entry in the `expires` table. An end that a version
    /// had and that the erase did not take still has its entry in that table, which is of the same root as the rows.
    ///
    /// Where nothing tells which rows were reached, any entry in `live` holds the erase, and every entry of the `expires` tables
    /// is held against its row.
    pub(super) async fn names_ended_row(
        &self, member: Uuid, places: &ErasedPlaces, live: &BTreeSet<(RowAddress, i64)>,
    ) -> Result<bool> {
        let erased = places.rows();
        if census_step::holds_unread(erased.is_some(), live.len()) { return Ok(true); }
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let current = self.current_root(member, cut.published.last(), &crate::storage::page_cache(self.storage.options())).await?;
        let Some(current) = current else { return Ok(census_step::holds_without_root(live.len())) };
        let (head, buffers) = (&current.head, self.storage.unshared_buffers(self.storage.options().buffer_bytes));
        if self.live_index_names(member, head, Arc::clone(&buffers), erased, live).await? { return Ok(true); }
        self.expiry_tables_name(member, head, buffers, erased).await
    }

    /// Whether an entry of the live expiry index names an ended row, by the rows of `head`.
    async fn live_index_names(
        &self, member: Uuid, head: &HeadState, buffers: Arc<BufferPool>, erased: Option<&ErasedRows>, live: &BTreeSet<(RowAddress, i64)>,
    ) -> Result<bool> {
        let mut named = BTreeMap::<&TableRef, Vec<(Vec<u8>, i64)>>::new();
        for (row, at) in live { named.entry(&row.table).or_default().push((row.row_key.clone(), *at)); }
        for (table, ends) in named {
            let index = TableName::new(&table.schema, &table.table).map(|table| seek::Index::Expires.of(&table))
                .ok_or_else(|| corrupt(format!("The live expiry index names {table}, no typed table")))?;
            let took = |key: &[u8], at: i64| erased.and_then(|erased| {
                rtdb_value::place::split_key(key).map(|(place, id)| erased.names(&index, &seek::expires_key(place, at, id)))
            });
            for ends in ends.chunks(ENTRY_PAGE) {
                if self.has_ended_row(member, head, &buffers, table, ends, took).await? { return Ok(true); }
            }
        }
        Ok(false)
    }

    /// Whether an `expires` table of `head` that the erase may have reached names an ended row.
    async fn expiry_tables_name(
        &self, member: Uuid, head: &HeadState, buffers: Arc<BufferPool>, erased: Option<&ErasedRows>,
    ) -> Result<bool> {
        let indexes = head.meta.tables(head.cut().basis).filter_map(|(index, _)| Some((index, seek::expiry_table(index)?.table_ref())));
        for (index, table) in indexes.filter(|(_, table)| census_step::may_reach(erased.map(|erased| erased.tables().any(|reached| reached == table)))) {
            if self.expiry_table_names(member, head, Arc::clone(&buffers), index, table, erased).await? { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether the entries of `index`, the `expires` table of `table`, name an ended row.
    async fn expiry_table_names(
        &self, member: Uuid, head: &HeadState, buffers: Arc<BufferPool>, index: &TableRef, table: TableRef, erased: Option<&ErasedRows>,
    ) -> Result<bool> {
        let resident = head.make_resident(std::slice::from_ref(index)).await?;
        let mut from = Vec::new();
        loop {
            let memory = &self.storage.options().memory;
            let keys = expiry_keys(&resident, &buffers, memory, index, head.cut(), &from, &[], ENTRY_PAGE).await?;
            let Some((last, _)) = keys.last() else { return Ok(false) };
            from = census_step::key_after(last.clone());
            let mut ends = Vec::new();
            for (key, _) in keys.into_iter().filter(|(_, shown)| *shown) {
                let (place, at, id) = seek::split_expires_key(&key).ok_or_else(|| corrupt(format!("{index} holds a malformed key")))?;
                let row = rtdb_value::place::row_key(&place, id);
                if census_step::may_reach(erased.map(|erased| erased.names(&table, &row))) { ends.push((row, at)); }
            }
            if self.has_ended_row(member, head, &buffers, &table, &ends, |_, _| Some(true)).await? { return Ok(true); }
        }
    }

    /// Whether `head` shows, for one of `ends` that `taken` does not exclude, no version of the row of `table` with that end. A cell that
    /// cannot be read is no such version, so it leaves the erase owed. The operator is told which row holds it, by its iid.
    async fn has_ended_row(
        &self, member: Uuid, head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef, ends: &[(Vec<u8>, i64)],
        taken: impl Fn(&[u8], i64) -> Option<bool>,
    ) -> Result<bool> {
        if ends.is_empty() { return Ok(false); }
        self.shows_none_of(member, head, buffers, table, ends, taken).await
    }

    async fn shows_none_of(
        &self, member: Uuid, head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef, ends: &[(Vec<u8>, i64)],
        taken: impl Fn(&[u8], i64) -> Option<bool>,
    ) -> Result<bool> {
        // A table that is dropped or that the root does not know shows no row.
        let shown = if head.meta.tables(head.cut().basis).any(|(known, _)| known == table) {
            let resident = head.make_resident(std::slice::from_ref(table)).await?;
            let keys = ends.iter().map(|(key, _)| key.clone()).collect();
            shown_ends(&resident, buffers, &self.storage.options().memory, table, head.cut(), keys).await?
        } else {
            BTreeMap::new()
        };
        let named: Vec<_> = ends.iter().map(|(key, at)| {
            let left = shown.get(key).into_iter().flatten().filter_map(|end| match end {
                ShownEnd::At(end) => Some(*end),
                ShownEnd::Never | ShownEnd::Unread => None,
            }).collect();
            named_end(*at, left, taken(key, *at))
        }).collect();
        let Some(at) = holds_erase(&named) else { return Ok(false) };
        let (key, _) = ends.get(at).ok_or_else(|| corrupt("Missing expiry entry for the held row"))?;
        let iid = self.storage.lineage_keys(member).await?.table(table).of(&EntityId::Binary(key.clone()));
        let unread = shown.get(key).is_some_and(|ends| ends.contains(&ShownEnd::Unread));
        tracing::warn!(database = %member, %table, %iid, unread,
            "An erase waits for an expiry entry of a row that has no version with this end. If the end of a version cannot be read, \
             erase the row by its id");
        Ok(true)
    }

    /// The groups of the census declarations of `member`'s kept roots that name the place of an erased row, one of `places`,
    /// where no live row is at it. Each raises an incident that gives its name and not the place, and the answer carries the
    /// names into the late alert. A kept root that shows no image is what holds the erase then.
    pub(super) async fn census_names_erased(
        &self, member: Uuid, issuer: Uuid, position: u64, places: &ErasedPlaces,
    ) -> Result<Option<images::ImagesHeld>> {
        let keys = self.storage.lineage_keys(member).await?;
        let cache = crate::storage::page_cache(self.storage.options());
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let mut images = Vec::with_capacity(cut.live.len());
        for &(owner, at, digest) in &cut.live {
            let Some(image) = self.root_image(owner, at, digest, &cache).await? else { return Ok(Some(images::ImagesHeld::Root)) };
            images.push(image);
        }
        let groups = erased_groups(images.iter().flat_map(|image| image.census_declarations()), places);
        if census_step::names_nothing(groups.len()) { return Ok(None); }

        let named = match self.current_root(member, cut.published.last(), &cache).await? {
            Some(current) => current.judged(&keys, |live| without_live_row(groups, Some(live))),
            None => without_live_row(groups, None),
        };
        for group in &named {
            let incident = ErasureIncident::CensusKeyErased { issuer, position, database: member, group: group.clone() };
            incident.raise(self.storage.incidents());
        }
        Ok(census_names_w34_step::holds_names(named.len()).then_some(images::ImagesHeld::CensusKey { groups: named }))
    }
}

#[cfg(test)]
mod tests {
    use super::named_rows::asks_live_end;
    use rtdb_fold_core::erasure::ErasedSubjects;
    use rtdb_fold_persisted::census::{CountedChange, CountedPut, RowSize};
    use rtdb_value::census::CensusGroup;
    use rtdb_value::{id::{KEY_PLACE_COLUMN, PlacementClass}, place::row_key, time::Interval};

    use super::*;

    #[test]
    fn unknown_evidence_keeps_names_and_asks_expiry_entries() {
        assert!(retains_name(None));
        assert!(retains_name(Some(false)));
        assert!(!retains_name(Some(true)));
        assert!(asks_live_end(None));
        assert!(asks_live_end(Some(true)));
        assert!(!asks_live_end(Some(false)));
    }

    #[test]
    fn expiry_review_stops_at_the_first_asked_end_with_no_matching_version() {
        let entries = [
            named_end(1, vec![], Some(false)),
            named_end(2, vec![1, 2], Some(true)),
            named_end(3, vec![2], None),
            named_end(4, vec![], Some(true)),
        ];
        assert_eq!(holds_erase(&entries[..2]), None);
        assert_eq!(holds_erase(&entries), Some(2));
        assert_eq!(holds_erase(&[named_end(i64::MIN, vec![i64::MAX], None)]), Some(0));
        assert_eq!(holds_erase(&[named_end(i64::MIN, vec![i64::MIN], None)]), None);
        assert_eq!(census_step::key_after(vec![0xff, 0]), vec![0xff, 0, 0]);
    }

    fn table() -> TableRef { TableRef::new("app", "totals") }

    fn whole(iid: Iid, version: u64) -> ErasedSubjects {
        ErasedSubjects {
            t_e: Timestamp(version as i64), version, tables: [(table(), [(iid, 0)].into())].into(), versions: BTreeMap::new(),
        }
    }

    fn selected(places: &[&[u8]]) -> Selector { Selector::Places(places.iter().map(|place| place.to_vec()).collect()) }

    fn group(name: &str, selector: Selector) -> CensusGroup { CensusGroup { name: name.into(), table: table(), selector } }

    /// Puts the row `iid`, counted at `bucket`, at `version`.
    fn put(census: &mut CensusFold, keys: &LineageKeys, iid: Iid, bucket: usize, version: u64) {
        let size = RowSize { key_bytes: 1, value_bytes: 1, index_bytes: 0 };
        let at = Timestamp(version as i64);
        let mark = rtdb_fold_core::erasure::EraseMark { time: at, version, ordinal: 0 };
        census.apply((table_id(keys, &table()), iid), at, Interval::ALL, mark, CountedChange::Put(CountedPut::in_group(bucket, size))).unwrap();
    }

    /// A root of an earlier build counts the rows of a table that one commit dropped and defined again.
    #[test]
    fn a_counted_row_of_an_earlier_table_of_the_name_is_not_live() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let iid = keys.table(&table()).of(&EntityId::Binary(b"ada@x.org".to_vec()));
        let register = CensusRegister::new(2, vec![group("one", selected(&[b"ada"]))]).unwrap();
        let mut census = CensusFold::empty(register);
        put(&mut census, &keys, iid, 0, 10);
        for (generation, live) in [(0, true), (10, true), (11, false)] {
            let rows = LiveRows {
                census: &census, tables: &TableCatalog::default(), masks: &LineageErasures::default(), keys: &keys,
                generation: &|_| generation,
            };
            assert_eq!(rows.at_place(&table(), b"ada"), live);
        }
    }

    #[test]
    fn a_group_that_spells_an_erased_place_is_found_by_its_digest() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let register = CensusRegister::new(2, vec![
            group("one", selected(&[b"ada"])), group("many", selected(&[b"bob", b"eve"])), group("family", Selector::Family(b"team".to_vec())),
        ]).unwrap();
        let erased = |place: &[u8]| ErasedPlaces::of(keys.clone(), [(table(), keys.change_place(&table(), place))]);
        let named = |place: &[u8]| erased_groups([&register], &erased(place)).into_iter().map(|(name, _, _)| name.to_owned()).collect::<Vec<_>>();
        assert_eq!(named(b"ada"), ["one"]);
        assert_eq!(named(b"eve"), ["many"]);
        assert_eq!(named(b"team"), ["family"]);
        assert!(named(b"team\0ada").is_empty(), "a family does not spell the rest of its members' places");
        assert!(named(b"zoe").is_empty());
        let elsewhere = ErasedPlaces::of(keys.clone(), [(TableRef::new("app", "other"), keys.change_place(&TableRef::new("app", "other"), b"ada"))]);
        assert!(erased_groups([&register], &elsewhere).is_empty());
        assert_eq!(erased_groups([&register], &ErasedPlaces::unrecorded(keys.clone())).len(), 4, "nothing says which rows ended");
    }

    #[test]
    fn a_place_is_live_while_the_census_proves_a_row_no_erase_covers_there() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let register = CensusRegister::new(2, vec![group("many", selected(&[b"bob", b"eve"])), group("one", selected(&[b"ada"]))]).unwrap();
        let bucket = |place: &[u8]| register.bucket(&table(), &row_key(place, b"1"));
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let placed = TableCatalog::default().with_placement(&table(), &class).unwrap();
        let home = TableCatalog::default();
        let iid = |place: &[u8]| keys.table(&table()).placed(keys.place("", &EntityId::Binary(place.to_vec())), &EntityId::Binary(row_key(place, b"1")));
        let mut census = CensusFold::empty(register.clone());
        put(&mut census, &keys, iid(b"ada"), bucket(b"ada"), 4);
        put(&mut census, &keys, iid(b"bob"), bucket(b"bob"), 5);
        let live = |tables: &TableCatalog, masks: &LineageErasures, place: &[u8]| {
            LiveRows { census: &census, tables, masks, keys: &keys, generation: &|_| 0 }.at_place(&table(), place)
        };
        let none = LineageErasures::default();
        for tables in [&placed, &home] {
            assert!(live(tables, &none, b"ada"), "the group's one place has its one row, older than the erase and not erased");
            assert!(!live(tables, &none, b"eve") && !live(tables, &none, b"zoe"));
        }
        assert!(live(&placed, &none, b"bob"));
        assert!(!live(&home, &none, b"bob"), "an unplaced row does not tell which of the group's places it is at");
        let mut masks = LineageErasures::default();
        masks.add(&whole(iid(b"ada"), 9));
        assert!(!live(&placed, &masks, b"ada"));
    }
}
