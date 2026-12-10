//! The passive directory of immutable part references rooted by the ordered writer.

use std::{collections::BTreeMap, num::NonZeroU64, ops::Range, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    cow_tree::{self, AllocatedPageStore, Edit, NoSummary},
    history::{StagingRoot, StagingRootEdit},
};
use rtdb_format::{cow_page::{RootRef, Row}, log_record::shard::ShardId};
use rtdb_tx::{publication::{self, Part, PartKey, PartRef, PublicationId}, transact::GuardedWrite};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, labels::DecisionVisibility};

const BODY_PAGE_BYTES: usize = 64 << 10;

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
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        if address.name.is_empty() || address.name.len() > rtdb_typed::model::MAX_KEY_BYTES {
            return Err(invalid("A stage part name is outside its bounds"));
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
        let (body_bytes, name_bytes) = (encoded.len() as u64, address.name.len() as u64);
        let old_charge = previous.map_or(0, |part| part.body_bytes.saturating_add(name_bytes));
        let remaining = root.charged_bytes().checked_sub(old_charge).ok_or_else(|| invalid("The part exceeds its staging balance"))?;
        let next_charge = remaining.checked_add(body_bytes).and_then(|bytes| bytes.checked_add(name_bytes)).ok_or_else(exhausted)?;
        if next_charge.saturating_sub(root.charged_bytes()) > limit.saturating_sub(root.charged_bytes()) {
            return Err(exhausted());
        }
        let body = self.write_body(&encoded).await?;
        let part = PartRef { root: body, digest, body_bytes };
        let key = entry_key(id, &address);
        let edit = self.edit(root, vec![Edit::Put(Row { key, value: part.encode() })], next_charge).await?;
        parts.insert(address, part);
        Ok((StagedPart { part: digest, manifest: manifest(&parts) }, Some(edit)))
    }

    pub(crate) async fn abandon(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest,
    ) -> Result<(u64, StagingRootEdit)> {
        let parts = self.require_manifest(root, id, expected).await?;
        self.remove(root, id, &parts).await
    }

    async fn remove(
        &self, root: &StagingRoot, id: &PublicationId, parts: &BTreeMap<PartKey, PartRef>,
    ) -> Result<(u64, StagingRootEdit)> {
        let released = parts.iter().try_fold(0u64, |sum, (key, part)| {
            sum.checked_add(part.body_bytes)?.checked_add(key.name.len() as u64)
        }).ok_or_else(|| invalid("The publication charge overflowed"))?;
        let remaining = root.charged_bytes().checked_sub(released).ok_or_else(|| invalid("The publication exceeds its staging balance"))?;
        let edits = parts.keys().map(|key| Edit::Delete(entry_key(id, key))).collect();
        let edit = self.edit(root, edits, remaining).await?;
        Ok((released, edit))
    }

    /// Reads the exact authenticated participant bodies, ready to be judged as one publication.
    pub async fn prepare_publish(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility,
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
        let (_, settlement) = self.remove(root, id, &entries).await?;
        let mut request = GuardedWrite::publication_admitted(id.principal, submit, expected, tail, visibility)
            .settle_publication(settlement)?;
        request.request_memory = Some(memory);
        Ok(request)
    }

    async fn require_manifest(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest,
    ) -> Result<BTreeMap<PartKey, PartRef>> {
        let parts = self.entries(root, id).await?;
        if parts.is_empty() || manifest(&parts) != expected { return Err(moved()); }
        Ok(parts)
    }

    async fn entries(&self, root: &StagingRoot, id: &PublicationId) -> Result<BTreeMap<PartKey, PartRef>> {
        if !(16..=64).contains(&id.key.len()) { return Err(invalid("A publication key is outside its bounds")); }
        let StagingRoot::Held { directory, .. } = root else { return Ok(BTreeMap::new()); };
        let range = entry_range(id);
        let prefix = range.start.clone();
        let entries = cow_tree::scan(self.pages, directory, range, self.memory).await?;
        entries.into_iter().map(|row| {
            let (participant, name) = row.key.strip_prefix(prefix.as_slice()).and_then(|key| key.split_first_chunk::<4>())
                .ok_or_else(|| invalid("A staged part key lacks its participant"))?;
            if name.is_empty() || name.len() > rtdb_typed::model::MAX_KEY_BYTES {
                return Err(invalid("A staged part name is outside its bounds"));
            }
            let address = PartKey { participant: ShardId(u32::from_be_bytes(*participant)), name: name.to_vec() };
            let part = PartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            Ok((address, part))
        }).collect()
    }

    async fn edit(&self, root: &StagingRoot, edits: Vec<Edit>, charge: u64) -> Result<StagingRootEdit> {
        let base = match root {
            StagingRoot::Empty => None,
            StagingRoot::Held { directory, .. } => Some(directory),
        };
        let directory = cow_tree::apply(self.pages, base, edits, &NoSummary, self.memory).await?;
        let next = match (directory, NonZeroU64::new(charge)) {
            (None, None) => StagingRoot::Empty,
            (Some(directory), Some(charged_bytes)) => StagingRoot::Held { directory, charged_bytes },
            _ => return Err(invalid("The staging balance and directory disagree")),
        };
        Ok(StagingRootEdit { predecessor: root.clone(), next })
    }

    async fn write_body(&self, bytes: &[u8]) -> Result<RootRef> {
        let edits = bytes.chunks(BODY_PAGE_BYTES).chain(bytes.is_empty().then_some(&[][..])).enumerate()
            .map(|(index, chunk)| Edit::Put(Row { key: (index as u64).to_be_bytes().to_vec(), value: chunk.to_vec() }))
            .collect();
        cow_tree::apply(self.pages, None, edits, &NoSummary, self.memory).await?
            .ok_or_else(|| invalid("A staged part has no body pages"))
    }

    async fn read_body(&self, part: &PartRef) -> Result<Part> {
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

fn manifest(parts: &BTreeMap<PartKey, PartRef>) -> Digest {
    publication::manifest_digest(parts.iter().map(|(key, part)| (key, &part.digest)))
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
    key.extend_from_slice(&address.participant.0.to_be_bytes());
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
    use rtdb_fold_persisted::cow_tree::PackedPageStore;
    use rtdb_value::coord::LogId;

    #[tokio::test]
    async fn publication_directory_recovers_the_manifest_and_releases_only_its_parts() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let directory = Directory::new(&pages, &memory);
        let body = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let (first, edit) = directory.stage(&StagingRoot::Empty, &id, PartKey { participant: ShardId(1), name: vec![3] }, None, body.clone(), 32).await.unwrap();
        let root = edit.unwrap().next;
        let (second, edit) = directory.stage(&root, &id, PartKey { participant: ShardId::HOME, name: vec![2] }, None, body.clone(), 32).await.unwrap();
        let root = edit.unwrap().next;
        let other = PublicationId { key: vec![5; 16], ..id.clone() };
        let (unrelated, edit) = directory.stage(&root, &other, PartKey { participant: ShardId::HOME, name: vec![2] }, None, body, 32).await.unwrap();
        let root = edit.unwrap().next;
        drop(directory);
        let pages = PackedPageStore::from_bytes(pages.into_bytes());
        let recovered = Directory::new(&pages, &memory);
        assert!(recovered.abandon(&root, &id, first.manifest).await.is_err());
        let write = recovered.prepare_publish(&root, &id, second.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert_eq!(write.key, publication::receipt_key(&id.principal, &id.key));
        let (released, abandon) = recovered.abandon(&root, &id, second.manifest).await.unwrap();
        assert_eq!(released, 2);
        assert_eq!(abandon.next.charged_bytes(), 1);
        assert!(recovered.prepare_publish(&abandon.next, &other, unrelated.manifest, None, None, DecisionVisibility::unrestricted()).await.is_ok());
    }
}
