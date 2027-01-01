//! Whether an index of expiries names a row at an end that an erase left no version of.
//!
//! A row that still stands keeps its entry, so an entry holds the erase only where the newest root shows no version of the
//! row with that end.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_names_w46_step;

use std::collections::BTreeMap;

use rtdb_fold_persisted::{HeadState, catalog::{PageCache, roots::FollowedSuccessors}, expiry_entries::{expiry_keys, shown_ends}, live::LiveIndex};
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows};
use rtdb_domain::row_ends::ShownEnd;
use rtdb_typed_index::seek;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::id::{EntityId, TableRef};

use super::super::collection::current_roots_unbounded;
use super::{named_rows::{holds_erase, named_end}, *};

/// How many index entries one step of a review holds against their rows.
const ENTRY_PAGE: usize = 256;

/// The newest root of a member, and the masks that a read of it applies. Each erase of the member's ledger chain is in them,
/// also one that the root does not show yet.
struct CurrentRoot {
    head: HeadState,
    _charge: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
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
        let _charge = self.storage.options().memory.try_reserve(expiry_step::masks_bytes(masks.subjects(), erase_ledger::SUBJECT_BYTES as usize));
        let basis = image.head();
        let flushed = rtdb_storage_encoding::position::TransactionKey::from_version(basis.basis.version(), basis.system_time);
        let live = LiveIndex::new(flushed, rtdb_format::trie::TrieConfig::default());
        let followed = LineageScope::new(Arc::clone(self.storage.store()), self.storage.units().clone(), member).of(&image);
        let head = HeadState::from_parts(catalog, Arc::new(image), live, self.storage.lineage_keys(member).await?)?
            .following(followed).with_lineage_erasures(Arc::new(masks));
        Ok(Some(CurrentRoot { head, _charge }))
    }

    pub(super) async fn names_ended_row(
        &self, member: Uuid, places: &ErasedPlaces,
    ) -> Result<bool> {
        let erased = places.rows();
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let current = self.current_root(member, cut.published.last(), &crate::storage::page_cache(self.storage.options())).await?;
        let Some(current) = current else { return Ok(false) };
        let (head, buffers) = (&current.head, self.storage.unshared_buffers(self.storage.options().buffer_bytes));
        self.expiry_tables_name(member, head, buffers, erased).await
    }

    /// Whether an `expires` table of `head` that the erase may have reached names an ended row.
    async fn expiry_tables_name(
        &self, member: Uuid, head: &HeadState, buffers: Arc<BufferPool>, erased: Option<&ErasedRows>,
    ) -> Result<bool> {
        let indexes = head.meta.tables(head.cut().basis).filter_map(|(index, _)| Some((index, seek::expiry_table(index)?.table_ref())));
        for (index, table) in indexes.filter(|(_, table)| Self::table_reached(erased, table)) {
            if self.expiry_table_names(member, head, Arc::clone(&buffers), index, table, erased).await? { return Ok(true); }
        }
        Ok(false)
    }

    fn table_reached(erased: Option<&ErasedRows>, table: &TableRef) -> bool {
        expiry_step::may_reach(erased.map(|erased| erased.tables().any(|reached| reached == table)))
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
            from = expiry_step::key_after(last.clone());
            let ends = Self::expiry_ends(keys, index, &table, erased)?;
            if self.has_ended_row(member, head, &buffers, &table, &ends, |_, _| Some(true)).await? { return Ok(true); }
        }
    }

    fn expiry_ends(
        keys: Vec<(Vec<u8>, bool)>, index: &TableRef, table: &TableRef, erased: Option<&ErasedRows>,
    ) -> Result<Vec<(Vec<u8>, i64)>> {
        let mut ends = Vec::new();
        for (key, _) in keys.into_iter().filter(|(_, shown)| *shown) {
            let (place, at, id) = seek::split_expires_key(&key).ok_or_else(|| corrupt(format!("{index} holds a malformed key")))?;
            let row = rtdb_storage_encoding::row_key::row_key(&place, id);
            if expiry_step::may_reach(erased.map(|erased| erased.names(table, &row))) { ends.push((row, at)); }
        }
        Ok(ends)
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

    async fn visible_ends(
        &self, head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef, ends: &[(Vec<u8>, i64)],
    ) -> Result<BTreeMap<Vec<u8>, Vec<ShownEnd>>> {
        // A table that is dropped or that the root does not know shows no row.
        let shown = if head.meta.tables(head.cut().basis).any(|(known, _)| known == table) {
            let resident = head.make_resident(std::slice::from_ref(table)).await?;
            let keys = ends.iter().map(|(key, _)| key.clone()).collect();
            shown_ends(&resident, buffers, &self.storage.options().memory, table, head.cut(), keys).await?
        } else {
            BTreeMap::new()
        };
        Ok(shown)
    }

    async fn shows_none_of(
        &self, member: Uuid, head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef, ends: &[(Vec<u8>, i64)],
        taken: impl Fn(&[u8], i64) -> Option<bool>,
    ) -> Result<bool> {
        let shown = self.visible_ends(head, buffers, table, ends).await?;
        let named: Vec<_> = ends.iter().map(|(key, at)| {
            let left = shown.get(key).into_iter().flatten().copied().filter_map(expiry_names_w46_step::recorded_end).collect();
            named_end(*at, left, taken(key, *at))
        }).collect();
        let Some(at) = holds_erase(&named) else { return Ok(false) };
        let (key, _) = ends.get(at).ok_or_else(|| corrupt("Missing expiry entry for the held row"))?;
        let iid = self.storage.lineage_keys(member).await?.table(table).of(&EntityId::Binary(key.clone()));
        let unread = shown.get(key).into_iter().flatten().copied().any(expiry_names_w46_step::is_unread);
        tracing::warn!(database = %member, %table, %iid, unread,
            "An erase waits for an expiry entry of a row that has no version with this end. If the end of a version cannot be read, \
             erase the row by its id");
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::named_rows::asks_live_end;
    use super::*;

    #[test]
    fn only_a_recorded_end_can_release_the_expiry_entry() {
        use expiry_names_w46_step::{is_unread, recorded_end};

        let ends = [ShownEnd::Never, ShownEnd::Unread, ShownEnd::At(i64::MIN)];
        let left = ends.into_iter().filter_map(recorded_end).collect::<Vec<_>>();
        assert_eq!(left, [i64::MIN]);
        assert_eq!(ends.map(is_unread), [false, true, false]);
        let entries = [named_end(i64::MIN, left.clone(), None), named_end(0, left, None)];
        assert_eq!(holds_erase(&entries), Some(1));
    }

    #[test]
    fn unknown_evidence_asks_expiry_entries() {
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
        assert_eq!(expiry_step::key_after(vec![0xff, 0]), vec![0xff, 0, 0]);
    }
}
