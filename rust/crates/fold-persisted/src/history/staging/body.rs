#[path = "body_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod body_step;
#[path = "body_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod body_w50_step;

use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use bytes::Bytes;
use rtdb_cow_tree::cow_page::{self, PageDescriptor, RootRef, Row};
use rtdb_storage_encoding::{hash::Digest, key_id::{ProtectedUnits, KeyId}};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest as _, Sha256};

use rtdb_cow_tree::{Edit, PageReader, StagedPageStore};

use super::{PartBody, StagingPartRef, pages::{BODY_PAGE_BYTES, begin}};

impl StagingPartRef {
    /// The commitment to a body under the salt of its leaf. Once an erase or a release has removed the leaf, no guess of
    /// the body can be tested against what is left.
    pub fn commit_body(salt: &[u8; 32], bytes: &[u8]) -> Digest {
        Sha256::new_with_prefix(b"rtdb.tx/staged-publication/part/v3\0").chain_update(salt).chain_update(bytes).finalize().into()
    }

    /// Whether this leaf commits to `body`, so that a retried Stage of the same bytes finds the part it staged.
    pub fn commits(&self, body: &[u8]) -> bool { Self::commit_body(&self.salt, body) == self.digest }

    /// Writes one canonical body and commits to it under `salt`.
    pub async fn store_body(
        pages: &dyn StagedPageStore, memory: &Arc<MemoryBudget>, bytes: &[u8], salt: [u8; 32], units: BTreeSet<KeyId>,
    ) -> Result<Self> {
        let digest = Self::commit_body(&salt, bytes);
        let body_bytes = body_step::manifest_size(bytes.len());
        if let Some(protected) = ProtectedUnits::new(units) {
            let mut chunks = Vec::new();
            for chunk in bytes.chunks(BODY_PAGE_BYTES) {
                let descriptor = PageDescriptor::of(chunk, 0)?;
                let address = pages.put_staged_payload(descriptor, Bytes::copy_from_slice(chunk), &protected).await?;
                chunks.push(RootRef::at(address, descriptor)?);
            }
            validate_protected_pages(body_bytes, &chunks)?;
            return Ok(Self { body: PartBody::Protected { chunks, units: protected }, digest, salt, body_bytes,
                unchanged_prefix: None, decision_fold_set: None, lease_until: None });
        }
        let edits = tree_edits(bytes);
        let root = rtdb_cow_tree::apply(pages, None, edits, memory).await?
            .ok_or_else(|| invalid("A staged part has no body pages"))?;
        Ok(Self { body: PartBody::Tree(root), digest, salt, body_bytes,
            unchanged_prefix: None, decision_fold_set: None, lease_until: None })
    }

    /// Reassembles the authenticated body in an already admitted buffer of up to `body_bytes`.
    /// The visitor accounts each source page under the page memory budget.
    pub async fn open_body(&self, pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        if !body_w50_step::addressable(self.body_bytes, isize::MAX as u64) {
            return Err(invalid("A part body exceeds the address space"));
        }
        let body = match &self.body {
            PartBody::Tree(root) => self.open_tree(root, pages, memory).await?,
            PartBody::Protected { chunks, .. } => Self::open_protected(chunks, pages, memory).await?,
        };
        if !body_w50_step::length_matches(body.len() as u64, self.body_bytes) || !self.commits(&body) {
            return Err(invalid("A staged part body differs from its manifest"));
        }
        Ok(body)
    }

    async fn open_protected(chunks: &[RootRef], pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        for page in chunks {
            let _page_memory = memory.reserve(page.length as usize)?;
            let bytes = pages.get_page(page).await?;
            if !body_w50_step::length_matches(bytes.len() as u64, page.length) || cow_page::digest(&bytes) != page.digest {
                return Err(invalid("A protected staged page differs from its reference"));
            }
            body.extend_from_slice(&bytes);
        }
        Ok(body)
    }

    async fn open_tree(&self, root: &RootRef, pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        let mut sequence = begin(self.body_bytes);
        let mut body = Vec::new();
        rtdb_cow_tree::visit_all(pages, root, memory, |row| {
            if !sequence.tree_row(&row.key, row.value.len()) {
                return Err(invalid("A staged part body has an invalid page sequence"));
            }
            body.extend(row.value);
            Ok(true)
        }).await?;
        if !sequence.complete() {
            return Err(invalid("A staged part body has an invalid page sequence"));
        }
        Ok(body)
    }
}

fn tree_edits(mut rest: &[u8]) -> Vec<Edit> {
    let mut edits = Vec::new();
    while body_step::has_row(rest.len(), edits.len()) {
        let (chunk, tail) = body_step::take_page(rest, BODY_PAGE_BYTES);
        let ordinal = body_step::tree_index(edits.len()).to_be_bytes();
        let (key, value) = body_step::tree_fields(&ordinal, chunk);
        edits.push(Edit::Put(Row { key, value }));
        rest = tail;
    }
    edits
}

pub(super) fn validate_protected_pages(size: u64, pages: &[RootRef]) -> Result<()> {
    let mut allocations = BTreeSet::new();
    let mut sequence = begin(size);
    if pages.is_empty() {
        return Err(invalid("A protected stage must name its body pages"));
    }
    for page in pages {
        if !sequence.protected(page.length, page.height, &page.summary) || !allocations.insert(page.address)
        {
            return Err(invalid("A protected stage has an invalid body page sequence"));
        }
    }
    if !sequence.complete() {
        return Err(invalid("A protected stage is missing body pages"));
    }
    Ok(())
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cow_tree::PackedPageStore;

    #[tokio::test]
    async fn staged_body_authenticates_the_complete_bounded_page_sequence() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(4 << 20);
        for bytes in [vec![], vec![0x65; 2 * BODY_PAGE_BYTES + 1]] {
            let reference = StagingPartRef::store_body(&pages, &memory, &bytes, [6; 32], BTreeSet::new()).await.unwrap();
            assert_eq!(reference.open_body(&pages, &memory).await.unwrap(), bytes);
            let changed = StagingPartRef { digest: [0; 32], ..reference.clone() };
            assert!(changed.open_body(&pages, &memory).await.is_err());
            let changed = StagingPartRef { salt: [0; 32], ..reference.clone() };
            assert!(changed.open_body(&pages, &memory).await.is_err());
            let changed = StagingPartRef { body_bytes: reference.body_bytes + 1, ..reference.clone() };
            assert!(changed.open_body(&pages, &memory).await.is_err());
            let PartBody::Tree(root) = &reference.body else { panic!("clear staged body") };
            let trailing = rtdb_cow_tree::apply(&pages, Some(root), vec![Edit::Put(Row {
                key: vec![255; 8], value: Vec::new(),
            })], &memory).await.unwrap().unwrap();
            let changed = StagingPartRef { body: PartBody::Tree(trailing), ..reference };
            assert!(changed.open_body(&pages, &memory).await.is_err());
        }
    }

    #[tokio::test]
    async fn protected_staged_body_binds_every_page_and_lists_allocations_without_a_key() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(4 << 20);
        let mut bytes = vec![0x65; 2 * BODY_PAGE_BYTES + 1];
        bytes[0] = 0xff;
        let units = [KeyId::of(b"subject")].into();
        let held = StagingPartRef::store_body(&pages, &memory, &bytes, [6; 32], units).await.unwrap();
        let decoded = StagingPartRef::decode(&held.encode()).unwrap();
        assert_eq!(decoded.units(), &BTreeSet::from([KeyId::of(b"subject")]));
        assert_eq!(decoded.open_body(&pages, &memory).await.unwrap(), bytes);
        let changed = StagingPartRef { body_bytes: decoded.body_bytes - 1, ..decoded.clone() };
        assert!(changed.open_body(&pages, &memory).await.is_err());

        let unavailable = PackedPageStore::default();
        assert!(decoded.open_body(&unavailable, &memory).await.is_err());
        assert_eq!(decoded.reachable_pages(&unavailable).await.unwrap().len(), 3);

        let mut reordered = decoded.clone();
        let PartBody::Protected { chunks, .. } = &mut reordered.body else { panic!("protected staged body") };
        chunks.swap(0, 1);
        assert!(StagingPartRef::decode(&reordered.encode()).unwrap().open_body(&pages, &memory).await.is_err());
        let PartBody::Protected { chunks, .. } = &mut reordered.body else { unreachable!() };
        chunks.pop();
        assert!(StagingPartRef::decode(&reordered.encode()).is_err());
    }
}
