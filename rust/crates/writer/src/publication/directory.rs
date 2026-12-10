//! The passive directory of immutable part references rooted by the ordered writer.

use std::{collections::BTreeMap, num::NonZeroU64, ops::Range, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    cow_tree::{self, AllocatedPageStore, Edit, NoSummary},
    history::{StagingAbandonReceipt, StagingPartRef, StagingRoot, StagingRootEdit},
    snapshot::Snapshot,
};
use rtdb_format::cow_page::{RootRef, Row};
use rtdb_tx::{publication::{self, Part, PartCell, PartKey, PublicationId, PublicationPlacements}, transact::GuardedWrite};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, labels::DecisionVisibility, timestamp::Timestamp};

const BODY_PAGE_BYTES: usize = 64 << 10;
const ABANDON_PRUNE_PAGE: usize = 64;

pub struct Directory<'a> {
    pages: &'a dyn AllocatedPageStore,
    memory: &'a Arc<MemoryBudget>,
}

/// A durable Stage answers the commitment to the part and the exact new manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedPart {
    pub part: Digest,
    pub manifest: Digest,
}

impl<'a> Directory<'a> {
    pub fn new(pages: &'a dyn AllocatedPageStore, memory: &'a Arc<MemoryBudget>) -> Self {
        Self { pages, memory }
    }

    pub(crate) async fn stage(
        &self, root: &StagingRoot, id: &PublicationId, address: PartKey, expected: Option<Digest>, body: Part, limit: u64,
        witnessed_lo: Option<Timestamp>,
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        if address.name.is_empty() || address.name.len() > rtdb_typed::model::MAX_KEY_BYTES {
            return Err(invalid("A stage part name is outside its bounds"));
        }
        let receipt_key = publication::receipt_key(&id.principal, &id.key);
        if self.abandoned(root, &receipt_key).await?.is_some_and(|receipt| retained(receipt, witnessed_lo)) {
            return Err(moved());
        }
        let mut parts = self.entries(root, id).await?;
        let encoded = body.encode();
        let digest = publication::part_digest(&encoded);
        let previous = parts.get(&address);
        if previous.is_some_and(|part| part.digest == digest) {
            return Ok((StagedPart { part: digest, manifest: manifest(&parts) }, None));
        }
        if previous.map(|part| part.digest) != expected {
            return Err(moved());
        }
        let (body_bytes, address_bytes) = (encoded.len() as u64, address.charged_bytes());
        let old_charge = previous.map_or(0, |part| part.body_bytes.saturating_add(address_bytes));
        let remaining = root.charged_bytes().checked_sub(old_charge).ok_or_else(|| invalid("The part exceeds its staging balance"))?;
        let next_charge = remaining.checked_add(body_bytes).and_then(|bytes| bytes.checked_add(address_bytes)).ok_or_else(exhausted)?;
        if next_charge.saturating_sub(root.charged_bytes()) > limit.saturating_sub(root.charged_bytes()) {
            return Err(exhausted());
        }
        let body = self.write_body(&encoded).await?;
        let part = StagingPartRef { root: body, digest, body_bytes };
        let key = entry_key(id, &address);
        let expired = self.expired_abandons(root, witnessed_lo).await?;
        let abandoned = self.edit_abandons(root, expired.into_values().collect()).await?;
        let edit = self.edit(root, vec![Edit::Put(Row { key, value: part.encode() })], next_charge, abandoned).await?;
        parts.insert(address, part);
        Ok((StagedPart { part: digest, manifest: manifest(&parts) }, Some(edit)))
    }

    pub(crate) async fn abandon(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, witnessed_lo: Timestamp, expires_at: Timestamp,
    ) -> Result<(u64, Option<StagingRootEdit>)> {
        let key = publication::receipt_key(&id.principal, &id.key);
        let prior = self.abandoned(root, &key).await?;
        if let Some(prior) = prior.filter(|receipt| retained(*receipt, Some(witnessed_lo))) {
            if prior.manifest != expected { return Err(moved()); }
            return Ok((prior.released_bytes.get(), None));
        }
        let parts = self.require_manifest(root, id, expected).await?;
        let (released, mut edit) = self.remove(root, id, &parts).await?;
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
        edit.next = StagingRoot::new(edit.next.directory().cloned(), edit.next.charged_bytes(), abandoned)?;
        Ok((released, Some(edit)))
    }

    async fn remove(
        &self, root: &StagingRoot, id: &PublicationId, parts: &BTreeMap<PartKey, StagingPartRef>,
    ) -> Result<(u64, StagingRootEdit)> {
        let released = parts.iter().try_fold(0u64, |sum, (key, part)| {
            sum.checked_add(part.body_bytes)?.checked_add(key.charged_bytes())
        }).ok_or_else(|| invalid("The publication charge overflowed"))?;
        let remaining = root.charged_bytes().checked_sub(released).ok_or_else(|| invalid("The publication exceeds its staging balance"))?;
        let edits = parts.keys().map(|key| Edit::Delete(entry_key(id, key))).collect();
        let edit = self.edit(root, edits, remaining, root.abandoned().cloned()).await?;
        Ok((released, edit))
    }

    /// Reads the exact authenticated cell-keyed bodies, ready to be judged as one publication.
    pub async fn prepare_publish(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, snapshot: &Snapshot,
    ) -> Result<GuardedWrite> {
        let entries = self.require_manifest(root, id, expected).await?;
        let bytes = entries.values().try_fold(0usize, |used, part| {
            used.checked_add(usize::try_from(part.body_bytes).ok()?)
        }).ok_or_else(exhausted)?;
        let memory = self.memory.reserve(bytes.checked_mul(4).ok_or_else(exhausted)?)?;
        let mut parts = Vec::with_capacity(entries.len());
        for part in entries.values() {
            parts.push(self.read_body(part).await?);
        }
        let submit = publication::join(id.database, id.key.clone(), within, parts.iter().chain(tail))
            .map_err(|_| invalid("The publication parts do not form one submission"))?;
        let placements = PublicationPlacements::new(&submit);
        for (address, part) in entries.keys().zip(&parts) {
            part.validate_publish_cell(snapshot, address.cell, &placements).map_err(|_| moved())?;
        }
        let (_, settlement) = self.remove(root, id, &entries).await?;
        let mut request = GuardedWrite::publication_admitted(id.principal, submit, expected, tail, visibility)
            .settle_publication(settlement)?;
        request.request_memory = Some(memory);
        Ok(request)
    }

    async fn require_manifest(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest,
    ) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        let parts = self.entries(root, id).await?;
        if parts.is_empty() || manifest(&parts) != expected { return Err(moved()); }
        Ok(parts)
    }

    async fn entries(&self, root: &StagingRoot, id: &PublicationId) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        if !(16..=64).contains(&id.key.len()) { return Err(invalid("A publication key is outside its bounds")); }
        let Some(directory) = root.directory() else { return Ok(BTreeMap::new()); };
        let range = entry_range(id);
        let prefix = range.start.clone();
        let entries = cow_tree::scan(self.pages, directory, range, self.memory).await?;
        entries.into_iter().map(|row| {
            let key = row.key.strip_prefix(prefix.as_slice()).ok_or_else(|| invalid("A staged part key is outside its publication"))?;
            let (cell, name) = PartCell::decode_prefix(key).map_err(|_| invalid("A staged part key lacks its cell range"))?;
            if name.is_empty() || name.len() > rtdb_typed::model::MAX_KEY_BYTES {
                return Err(invalid("A staged part name is outside its bounds"));
            }
            let address = PartKey { cell, name: name.to_vec() };
            let part = StagingPartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            Ok((address, part))
        }).collect()
    }

    async fn edit(&self, root: &StagingRoot, edits: Vec<Edit>, charge: u64, abandoned: Option<RootRef>) -> Result<StagingRootEdit> {
        let directory = cow_tree::apply(self.pages, root.directory(), edits, &NoSummary, self.memory).await?;
        let next = StagingRoot::new(directory, charge, abandoned)?;
        Ok(StagingRootEdit { predecessor: root.clone(), next })
    }

    async fn abandoned(&self, root: &StagingRoot, key: &[u8]) -> Result<Option<StagingAbandonReceipt>> {
        let Some(root) = root.abandoned() else { return Ok(None); };
        let start = abandon_key(key);
        let mut end = start.clone();
        end.push(0);
        let rows = cow_tree::scan(self.pages, root, start..end, self.memory).await?;
        rows.first().map(|row| StagingAbandonReceipt::decode(&row.value)).transpose()
    }

    async fn expired_abandons(&self, root: &StagingRoot, witnessed_lo: Option<Timestamp>) -> Result<BTreeMap<Vec<u8>, Edit>> {
        let (Some(root), Some(lo)) = (root.abandoned(), witnessed_lo) else { return Ok(BTreeMap::new()); };
        let end = lo.0.checked_add(1).map_or_else(|| vec![2], |next| expiry_key(Timestamp(next), &[]));
        let mut edits = BTreeMap::new();
        cow_tree::visit(self.pages, root, vec![1]..end, &|_| true, self.memory, |row| {
            let key = row.key.get(9..).filter(|key| key.len() == 32).ok_or_else(|| invalid("Invalid abandonment expiry entry"))?;
            let primary = abandon_key(key);
            edits.insert(primary.clone(), Edit::Delete(primary));
            edits.insert(row.key.clone(), Edit::Delete(row.key));
            Ok(edits.len() < 2 * ABANDON_PRUNE_PAGE)
        }).await?;
        Ok(edits)
    }

    async fn edit_abandons(&self, root: &StagingRoot, edits: Vec<Edit>) -> Result<Option<RootRef>> {
        if edits.is_empty() { return Ok(root.abandoned().cloned()); }
        cow_tree::apply(self.pages, root.abandoned(), edits, &NoSummary, self.memory).await
    }

    async fn write_body(&self, bytes: &[u8]) -> Result<RootRef> {
        let edits = bytes.chunks(BODY_PAGE_BYTES).chain(bytes.is_empty().then_some(&[][..])).enumerate()
            .map(|(index, chunk)| Edit::Put(Row { key: (index as u64).to_be_bytes().to_vec(), value: chunk.to_vec() }))
            .collect();
        cow_tree::apply(self.pages, None, edits, &NoSummary, self.memory).await?
            .ok_or_else(|| invalid("A staged part has no body pages"))
    }

    async fn read_body(&self, part: &StagingPartRef) -> Result<Part> {
        let pages = cow_tree::scan(self.pages, &part.root, vec![0; 8]..vec![255], self.memory).await?;
        let mut body = Vec::new();
        for (index, row) in pages.into_iter().enumerate() {
            if row.key.as_slice() != (index as u64).to_be_bytes().as_slice() || row.value.len() > BODY_PAGE_BYTES {
                return Err(invalid("A staged part body has an invalid page sequence"));
            }
            body.extend(row.value);
        }
        if body.len() as u64 != part.body_bytes || publication::part_digest(&body) != part.digest {
            return Err(invalid("A staged part body differs from its manifest"));
        }
        Part::decode(&body).map_err(|_| invalid("A staged part body does not decode"))
    }
}

fn manifest(parts: &BTreeMap<PartKey, StagingPartRef>) -> Digest {
    publication::manifest_digest(parts.iter().map(|(key, part)| (key, &part.digest)))
}

fn abandon_key(key: &[u8]) -> Vec<u8> {
    let mut address = vec![0];
    address.extend_from_slice(key);
    address
}

fn expiry_key(at: Timestamp, key: &[u8]) -> Vec<u8> {
    let mut address = vec![1];
    address.extend_from_slice(&((at.0 as u64) ^ (1 << 63)).to_be_bytes());
    address.extend_from_slice(key);
    address
}

fn retained(receipt: StagingAbandonReceipt, witnessed_lo: Option<Timestamp>) -> bool {
    witnessed_lo.is_none_or(|lo| lo < receipt.expires_at)
}

fn entry_range(id: &PublicationId) -> Range<Vec<u8>> {
    let key = publication::receipt_key(&id.principal, &id.key);
    let mut start = key.clone();
    start.push(0);
    let mut end = key;
    end.push(1);
    start..end
}

fn entry_key(id: &PublicationId, address: &PartKey) -> Vec<u8> {
    let mut key = entry_range(id).start;
    key.extend_from_slice(&address.cell.encode());
    key.extend_from_slice(&address.name);
    key
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes")
}

fn moved() -> Anomaly {
    Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The published manifest or staged part moved")
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::key::ObjectKey;
    use rtdb_fold_persisted::cow_tree::PackedPageStore;
    use rtdb_value::{cell::Cell, coord::LogId};

    #[tokio::test]
    async fn publication_directory_recovers_the_manifest_and_releases_only_its_parts() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let directory = Directory::new(&pages, &memory);
        let body = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let (first, edit) = directory.stage(&StagingRoot::EMPTY, &id, PartKey { cell: PartCell::at(Cell::At(7)), name: vec![2] }, None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        assert_eq!(root.charged_bytes(), 18);
        assert_eq!(directory.stage(&root, &id, PartKey { cell: PartCell::at(Cell::At(8)), name: vec![2] }, None, body.clone(), 32, None).await.unwrap_err().code,
            crate::errors::STAGING_EXHAUSTED);
        let (second, edit) = directory.stage(&root, &id, PartKey { cell: PartCell::HOME, name: vec![2] }, None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        let other = PublicationId { key: vec![5; 16], ..id.clone() };
        let address = PartKey { cell: PartCell::HOME, name: vec![2] };
        let (unrelated, edit) = directory.stage(&root, &other, address.clone(), None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        drop(directory);
        let pages = PackedPageStore::from_bytes(pages.into_bytes());
        let recovered = Directory::new(&pages, &memory);
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let body_keys = |parts: BTreeMap<PartKey, StagingPartRef>| parts.into_values()
            .map(|part| ObjectKey::new(part.root.object_key()).unwrap()).collect::<std::collections::BTreeSet<_>>();
        let entries = recovered.entries(&root, &id).await.unwrap();
        assert_eq!(entries.keys().map(|key| key.cell).collect::<Vec<_>>(), [PartCell::HOME, PartCell::at(Cell::At(7))]);
        let abandoned_bodies = body_keys(recovered.entries(&root, &id).await.unwrap());
        let retained_bodies = body_keys(recovered.entries(&root, &other).await.unwrap());
        let reachable = root.reachable_objects(&pages).await.unwrap();
        assert!(abandoned_bodies.is_subset(&reachable));
        assert!(retained_bodies.is_subset(&reachable));
        assert!(recovered.abandon(&root, &id, first.manifest, Timestamp(1), Timestamp(5)).await.is_err());
        let write = recovered.prepare_publish(&root, &id, second.manifest, None, None, DecisionVisibility::unrestricted(), head.snapshot()).await.unwrap();
        assert_eq!(write.key, publication::receipt_key(&id.principal, &id.key));
        let (released, abandon) = recovered.abandon(&root, &id, second.manifest, Timestamp(1), Timestamp(5)).await.unwrap();
        let abandon = abandon.unwrap();
        let reachable = abandon.next.reachable_objects(&pages).await.unwrap();
        let receipt_root = ObjectKey::new(abandon.next.abandoned().unwrap().object_key()).unwrap();
        assert!(reachable.contains(&receipt_root));
        assert!(abandoned_bodies.is_disjoint(&reachable));
        assert!(retained_bodies.is_subset(&reachable));
        assert_eq!(released, 20);
        assert_eq!(abandon.next.charged_bytes(), 2);
        assert!(recovered.prepare_publish(&abandon.next, &other, unrelated.manifest, None, None, DecisionVisibility::unrestricted(), head.snapshot()).await.is_ok());
        assert_eq!(recovered.abandon(&abandon.next, &id, second.manifest, Timestamp(4), Timestamp(8)).await.unwrap(), (20, None));
        assert!(recovered.abandon(&abandon.next, &id, first.manifest, Timestamp(4), Timestamp(8)).await.is_err());
        assert!(recovered.stage(&abandon.next, &id, address.clone(), None, body.clone(), 32, Some(Timestamp(4))).await.is_err());
        let (_, edit) = recovered.stage(&abandon.next, &id, address, None, body, 32, Some(Timestamp(5))).await.unwrap();
        let next = edit.unwrap().next;
        assert!(next.abandoned().is_none());
        assert_eq!(next.charged_bytes(), 4);
    }
}
